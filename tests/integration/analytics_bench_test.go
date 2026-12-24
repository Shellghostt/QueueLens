package integration

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"net/url"
	"os"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/shellghostt/queuelens/internal/analytics"
	"github.com/shellghostt/queuelens/internal/api"
	"github.com/shellghostt/queuelens/internal/lifecycle"
	"github.com/shellghostt/queuelens/internal/store"
	"github.com/shellghostt/queuelens/pkg/protocol"
)

// The opt-in gate measures complete authenticated HTTP responses, not just SQL.
// It seeds thirty days for 100 queues and keeps the bounded background workers
// running during reads. Every response must contain all 720 observed hours.
func TestAnalyticsThirtyDayQueryBudget(t *testing.T) {
	if os.Getenv("QUEUELENS_RUN_M5_BENCH") != "1" {
		t.Skip("opt-in 30-day rollup workload: make m5-bench")
	}
	f := newLifecycleFixture(t, true)
	end := f.now.Truncate(time.Hour)
	start := end.Add(-30 * 24 * time.Hour)
	var histogram analytics.Histogram
	_ = histogram.Add(analytics.Bin(10), 95)
	_ = histogram.Add(analytics.Bin(1000), 5)
	mustSQL(t, f, `INSERT INTO metrics_hourly
		(queue,bucket,enqueued,completed,failed,conflicting,missing_duration,histogram,duration_count,p50_ms,p95_ms,p99_ms,updated_at)
		SELECT 'bench-'||lpad(q::text,3,'0'),$1::timestamptz+h*interval '1 hour',102,100,2,0,0,$2::bigint[],100,10,10,$3,$1
		FROM generate_series(0,99) q CROSS JOIN generate_series(0,719) h`, start, histogram[:], analytics.Upper(analytics.Bin(1000)))
	mustSQL(t, f, "ANALYZE metrics_hourly")
	if sqlCount(t, f, "SELECT count(*) FROM metrics_hourly") != 72000 {
		t.Fatal("invalid benchmark corpus")
	}
	var plan strings.Builder
	rows, err := f.conn.Query(lifecycleContext(t), `EXPLAIN SELECT bucket,p99_ms FROM metrics_hourly
		WHERE queue='bench-000' AND bucket >=$1 AND bucket<$2 ORDER BY bucket LIMIT 745`, start, end)
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var line string
		if err = rows.Scan(&line); err != nil {
			t.Fatal(err)
		}
		plan.WriteString(line)
	}
	rows.Close()
	if rows.Err() != nil || !strings.Contains(plan.String(), "metrics_hourly_pkey") || strings.Contains(plan.String(), "queue_events") {
		t.Fatalf("unexpected rollup query plan: %s, %v", plan.String(), rows.Err())
	}
	r := store.NewAnalyticsReader(f.db, nil, 5*time.Second)
	h := api.New(api.Options{Token: lifecycleToken, Analytics: r, Now: func() time.Time { return f.now }})
	ctx, cancel := context.WithCancel(context.Background())
	var workers sync.WaitGroup
	var writes atomic.Int64
	workerErrors := make(chan error, 1)
	workers.Add(1)
	go func() {
		defer workers.Done()
		ticker := time.NewTicker(20 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				n := writes.Load()
				e := lifecycleEvent(f.now, fmt.Sprintf("background-%d", n), fmt.Sprintf("background-%d", n), 1, protocol.StateCompleted)
				d := 10
				e.DurationMS = &d
				e.Queue = "background"
				_, err := f.db.WriteBatch(ctx, []protocol.Event{e})
				if err == nil {
					_, err = f.db.ProjectBatch(ctx, f.now, lifecycle.DefaultPolicy())
				}
				if err == nil {
					_, err = f.db.RollupBatch(ctx, f.now)
				}
				if err == nil {
					_, err = f.db.MaintainBatch(ctx, f.now, lifecycle.DefaultPolicy())
				}
				if err != nil {
					if ctx.Err() == nil {
						workerErrors <- err
					}
					return
				}
				writes.Add(1)
			}
		}
	}()
	defer func() { cancel(); workers.Wait() }()
	path := "/v1/metrics/timeseries?queue=bench-000&from=" + url.QueryEscape(start.Format(time.RFC3339)) + "&to=" + url.QueryEscape(end.Format(time.RFC3339)) + "&step=1h"
	request := func() time.Duration {
		t.Helper()
		req := httptest.NewRequest("GET", path, nil)
		req.Header.Set("Authorization", "Bearer "+lifecycleToken)
		rec := httptest.NewRecorder()
		began := time.Now()
		h.ServeHTTP(rec, req)
		elapsed := time.Since(began)
		var series analytics.Series
		if rec.Code != 200 || json.Unmarshal(rec.Body.Bytes(), &series) != nil || !series.Available || len(series.Points) != 720 {
			t.Fatalf("invalid measured response: status=%d bytes=%d", rec.Code, rec.Body.Len())
		}
		for _, p := range series.Points {
			if !p.Available || p.Completed == nil || *p.Completed != 100 || p.P99 == nil || *p.P99 != analytics.Upper(analytics.Bin(1000)) {
				t.Fatal("measurement hid missing or incorrect observations")
			}
		}
		return elapsed
	}
	for range 5 {
		request()
	}
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	baselineG := runtime.NumGoroutine()
	values := make([]float64, 100)
	for i := range values {
		values[i] = float64(request()) / float64(time.Millisecond)
	}
	cancel()
	workers.Wait()
	select {
	case err := <-workerErrors:
		t.Fatal("concurrent writer failed", err)
	default:
	}
	if writes.Load() == 0 {
		t.Fatal("no concurrent write/projection/rollup/maintenance cycle completed")
	}
	runtime.GC()
	runtime.ReadMemStats(&after)
	p95 := nearestRank(values, .95)
	t.Logf("M5 rollups=72000 queues=100 hours=720 requests=100 p50_ms=%.3f p95_ms=%.3f max_ms=%.3f heap_before=%d heap_after=%d goroutines_before=%d goroutines_after=%d plan=%s", nearestRank(values, .5), p95, nearestRank(values, 1), before.HeapAlloc, after.HeapAlloc, baselineG, runtime.NumGoroutine(), plan.String())
	t.Logf("concurrent persisted/projected/rolled-up/maintained cycles=%d", writes.Load())
	if p95 >= 300 {
		t.Fatalf("unchanged 300ms p95 budget exceeded: %s", fmt.Sprint(p95))
	}
	if after.HeapAlloc > before.HeapAlloc+8*1024*1024 || runtime.NumGoroutine() > baselineG+2 {
		t.Fatal("retained resources grew beyond the bounded workload allowance")
	}
}
