package store

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/shellghostt/queuelens/internal/analytics"
)

type AnalyticsReader struct {
	store            *Store
	broker           func(string) *analytics.BrokerSample
	pollEvery        time.Duration
	historyRetention time.Duration
}

func NewAnalyticsReader(s *Store, broker func(string) *analytics.BrokerSample, pollEvery time.Duration, history ...time.Duration) *AnalyticsReader {
	if pollEvery <= 0 {
		pollEvery = 5 * time.Second
	}
	retention := 30 * 24 * time.Hour
	if len(history) > 0 && history[0] > 0 {
		retention = history[0]
	}
	return &AnalyticsReader{store: s, broker: broker, pollEvery: pollEvery, historyRetention: retention}
}

func (r *AnalyticsReader) Timeseries(ctx context.Context, q analytics.Query, now time.Time) (analytics.Series, error) {
	q, err := q.Normalize(now, r.store.analyticsPolicy().Retention)
	if err != nil {
		return analytics.Series{}, err
	}
	result := analytics.Series{Queue: q.Queue, From: q.From, Until: q.Until, Step: q.Step, Metric: q.Metric,
		Source: "retained_selected_attempt_rollups", QuantileMethod: "nearest_rank_histogram_upper_bound_864_bins_lt_3.125_percent",
		Points: []analytics.Point{}, Limitations: []string{
			"Observed retained attempts, not complete production jobs or broker deltas; superseded retry failures are excluded.",
			"Unobserved hours are gaps. Late facts, pruning/reuse and best-effort telemetry limit coverage.",
			"Duration percentiles merge supplied nonconflicting completion samples; 0-63ms exact, larger values less than 3.125% high.",
		}}
	ctx, cancel, tx, err := r.store.begin(ctx, analytics.QueryTimeout, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return result, analytics.ErrUnavailable
	}
	defer cancel()
	defer rollback(tx)
	if _, err = tx.Exec(ctx, "SELECT set_config('statement_timeout','250ms',true)"); err != nil {
		return result, analytics.ErrUnavailable
	}
	var pending bool
	if err = tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM job_attempts WHERE analytics_pending AND queue=$1 LIMIT 1)`, q.Queue).Scan(&pending); err != nil {
		return result, analytics.ErrUnavailable
	}
	if pending {
		result.Reason = "analytics_backlog"
		return result, nil
	}
	step, _ := time.ParseDuration(q.Step)
	for at := q.From; at.Before(q.Until); at = at.Add(step) {
		until := at.Add(step)
		if until.After(q.Until) {
			until = q.Until
		}
		result.Points = append(result.Points, analytics.Point{At: at, HoursExpected: int(until.Sub(at) / time.Hour)})
	}
	columns := "enqueued,completed,failed,conflicting,missing_duration,duration_count,p50_ms,p95_ms,p99_ms"
	if step != time.Hour {
		columns += ",histogram"
	}
	rows, err := tx.Query(ctx, `SELECT bucket,`+columns+` FROM metrics_hourly WHERE queue=$1 AND bucket >=$2 AND bucket<$3 ORDER BY bucket LIMIT 745`, q.Queue, q.From, q.Until)
	if err != nil {
		return result, analytics.ErrUnavailable
	}
	groups := map[int]*analytics.Bucket{}
	seen := 0
	for rows.Next() {
		seen++
		if seen > 744 {
			err = analytics.ErrUnavailable
			break
		}
		var b analytics.Bucket
		var histogram []int64
		dest := []any{&b.At, &b.Enqueued, &b.Completed, &b.Failed, &b.Conflicting, &b.MissingDuration, &b.DurationCount, &b.P50, &b.P95, &b.P99}
		if step != time.Hour {
			dest = append(dest, &histogram)
		}
		if err = rows.Scan(dest...); err != nil {
			break
		}
		index := int(b.At.Sub(q.From) / step)
		if index < 0 || index >= len(result.Points) {
			err = analytics.ErrUnavailable
			break
		}
		if step == time.Hour {
			p := pointFromBucket(&b, q.Metric)
			p.HoursObserved, p.HoursExpected = 1, 1
			result.Points[index] = p
			continue
		}
		if len(histogram) != analytics.Bins {
			err = analytics.ErrUnavailable
			break
		}
		group := groups[index]
		if group == nil {
			group = &analytics.Bucket{At: result.Points[index].At}
			groups[index] = group
		}
		if err = group.Add(b.Counts, 1); err != nil {
			break
		}
		for i, count := range histogram {
			if err = group.Histogram.Add(i, count); err != nil {
				break
			}
		}
		if err != nil {
			break
		}
		result.Points[index].HoursObserved++
	}
	readErr := rows.Err()
	rows.Close()
	if err != nil || readErr != nil {
		return result, analytics.ErrUnavailable
	}
	for index, bucket := range groups {
		if err = bucket.Summarize(); err != nil {
			return result, analytics.ErrUnavailable
		}
		observed, expected := result.Points[index].HoursObserved, result.Points[index].HoursExpected
		result.Points[index] = pointFromBucket(bucket, q.Metric)
		result.Points[index].HoursObserved, result.Points[index].HoursExpected = observed, expected
	}
	if err = tx.Commit(ctx); err != nil {
		return result, analytics.ErrUnavailable
	}
	result.Available = true
	return result, nil
}

func pointFromBucket(b *analytics.Bucket, metric string) analytics.Point {
	ptr := func(v int64) *int64 { return &v }
	p := analytics.Point{At: b.At.UTC(), Available: true, Enqueued: ptr(b.Enqueued), Completed: ptr(b.Completed), Failed: ptr(b.Failed),
		Conflicting: ptr(b.Conflicting), MissingDuration: ptr(b.MissingDuration), DurationCount: ptr(b.DurationCount), P50: b.P50, P95: b.P95, P99: b.P99}
	if n := b.Completed + b.Failed; n > 0 {
		v := float64(b.Failed) / float64(n)
		p.FailureFraction = &v
	}
	var v float64
	switch metric {
	case "enqueued":
		v = float64(b.Enqueued)
	case "completed":
		v = float64(b.Completed)
	case "failed":
		v = float64(b.Failed)
	case "failure_rate":
		p.Value = p.FailureFraction
		return p
	case "p50_latency":
		if p.P50 != nil {
			v = float64(*p.P50)
		} else {
			return p
		}
	case "p95_latency":
		if p.P95 != nil {
			v = float64(*p.P95)
		} else {
			return p
		}
	case "p99_latency":
		if p.P99 != nil {
			v = float64(*p.P99)
		} else {
			return p
		}
	default:
		return p
	}
	p.Value = &v
	return p
}

func (r *AnalyticsReader) sample(ctx context.Context, rule analytics.Rule, at time.Time) analytics.Sample {
	unknown := analytics.Sample{}
	switch rule.Kind {
	case "queue_depth":
		if r.broker == nil {
			return unknown
		}
		b := r.broker(rule.Queue)
		if !freshBroker(b, at, r.pollEvery) {
			return unknown
		}
		return analytics.Sample{Known: true, Value: float64(b.Depth)}
	case "worker_down", "stalled_jobs":
		ctx, cancel := context.WithTimeout(ctx, analytics.QueryTimeout)
		defer cancel()
		if rule.Kind == "worker_down" {
			var last time.Time
			if err := r.store.pool.QueryRow(ctx, "SELECT last_seen FROM workers WHERE worker_id=$1", rule.WorkerID).Scan(&last); err != nil || last.After(at) {
				return unknown
			}
			return analytics.Sample{Known: true, Value: at.Sub(last).Seconds()}
		}
		var count int
		var pruning bool
		var activeAt, prunedAt *time.Time
		if err := r.store.pool.QueryRow(ctx, `SELECT count(*),
			EXISTS(SELECT 1 FROM job_runs WHERE queue=$1 AND state='stalled' AND pruning_at IS NOT NULL LIMIT 1),
			(SELECT a.fired_at FROM alert_state s JOIN alerts_fired a ON a.id=s.active_id WHERE s.rule_id=$2),
			(SELECT last_stalled_prune_at FROM analytics_queue_state WHERE queue=$1)
			FROM (SELECT 1 FROM job_runs WHERE queue=$1 AND state='stalled' AND pruning_at IS NULL LIMIT 100001) s`, rule.Queue, rule.ID).Scan(&count, &pruning, &activeAt, &prunedAt); err != nil || count > 100000 {
			return unknown
		}
		coverage := r.historyRetention
		if retained := r.store.analyticsPolicy().Retention; retained < coverage {
			coverage = retained
		}
		if float64(count) <= rule.Threshold && (pruning || (activeAt != nil && ((prunedAt != nil && !prunedAt.Before(*activeAt)) || activeAt.Before(at.Add(-coverage))))) {
			return unknown
		}
		return analytics.Sample{Known: true, Value: float64(count)}
	case "failure_rate", "p99_latency":
		until := at.UTC().Truncate(time.Hour)
		series, err := r.Timeseries(ctx, analytics.Query{Queue: rule.Queue, Step: "24h", From: until.Add(-time.Duration(rule.WindowSeconds) * time.Second), Until: until}, at)
		if err != nil || !series.Available || len(series.Points) != 1 {
			return unknown
		}
		p := series.Points[0]
		if !p.Available || p.HoursObserved != p.HoursExpected || p.Conflicting == nil || *p.Conflicting != 0 {
			return unknown
		}
		if rule.Kind == "failure_rate" {
			if p.Completed == nil || p.Failed == nil || *p.Completed+*p.Failed < 2 || p.FailureFraction == nil {
				return unknown
			}
			return analytics.Sample{Known: true, Value: *p.FailureFraction}
		}
		if p.DurationCount == nil || *p.DurationCount < 2 || p.MissingDuration == nil || *p.MissingDuration != 0 || p.P99 == nil {
			return unknown
		}
		return analytics.Sample{Known: true, Value: float64(*p.P99)}
	}
	return unknown
}

// Only latest closed-hour aggregate rows are considered. Cardinality/work are
// capped independently; raw lag is the existing bounded operational sampler.
func (r *AnalyticsReader) Prometheus(ctx context.Context, names []string, at time.Time) (string, error) {
	if len(names) > 201 {
		return "", analytics.ErrInvalid
	}
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	rows, err := r.store.pool.Query(ctx, `SELECT queue,completed,failed,conflicting FROM metrics_hourly WHERE bucket=$1 ORDER BY queue LIMIT 201`, at.UTC().Truncate(time.Hour).Add(-time.Hour))
	if err != nil {
		return "", analytics.ErrUnavailable
	}
	type rates struct{ completed, failed, conflicting int64 }
	values := map[string]rates{}
	for rows.Next() {
		var name string
		var v rates
		if err = rows.Scan(&name, &v.completed, &v.failed, &v.conflicting); err != nil {
			break
		}
		values[name] = v
	}
	readErr := rows.Err()
	rows.Close()
	if err != nil || readErr != nil {
		return "", analytics.ErrUnavailable
	}
	set := map[string]bool{}
	for _, name := range names {
		set[name] = true
	}
	for name := range values {
		set[name] = true
	}
	ordered := make([]string, 0, len(set))
	for name := range set {
		ordered = append(ordered, name)
	}
	sort.Strings(ordered)
	truncated := len(ordered) > 200
	if truncated {
		ordered = ordered[:200]
	}
	pending := map[string]bool{}
	data, err := r.store.pool.Query(ctx, `SELECT q FROM unnest($1::text[]) q WHERE EXISTS(SELECT 1 FROM job_attempts a WHERE a.queue=q AND a.analytics_pending LIMIT 1)`, ordered)
	if err != nil {
		return "", analytics.ErrUnavailable
	}
	for data.Next() {
		var q string
		if err = data.Scan(&q); err != nil {
			break
		}
		pending[q] = true
	}
	readErr = data.Err()
	data.Close()
	if err != nil || readErr != nil {
		return "", analytics.ErrUnavailable
	}
	var text strings.Builder
	text.WriteString("# TYPE queuelens_queue_depth gauge\n# TYPE queuelens_queue_failure_fraction gauge\n# TYPE queuelens_queue_depth_available gauge\n# TYPE queuelens_queue_failure_fraction_available gauge\n# TYPE queuelens_collector_lag_seconds gauge\n# TYPE queuelens_collector_lag_available gauge\n# TYPE queuelens_queue_metrics_truncated gauge\n")
	for _, name := range ordered {
		label := strings.NewReplacer("\\", "\\\\", "\n", "\\n", "\"", "\\\"").Replace(name)
		known := 0
		if r.broker != nil {
			if b := r.broker(name); freshBroker(b, at, r.pollEvery) {
				known = 1
				fmt.Fprintf(&text, "queuelens_queue_depth{queue=\"%s\"} %d\n", label, b.Depth)
			}
		}
		fmt.Fprintf(&text, "queuelens_queue_depth_available{queue=\"%s\"} %d\n", label, known)
		known = 0
		if v, ok := values[name]; ok && !pending[name] && v.conflicting == 0 && v.completed+v.failed > 0 {
			known = 1
			fmt.Fprintf(&text, "queuelens_queue_failure_fraction{queue=\"%s\"} %g\n", label, float64(v.failed)/float64(v.completed+v.failed))
		}
		fmt.Fprintf(&text, "queuelens_queue_failure_fraction_available{queue=\"%s\"} %d\n", label, known)
	}
	lag := r.store.ProjectionLag(ctx, at)
	known := 0
	if lag.Known && lag.LagSeconds != nil {
		known = 1
		fmt.Fprintf(&text, "queuelens_collector_lag_seconds %g\n", *lag.LagSeconds)
	}
	fmt.Fprintf(&text, "queuelens_collector_lag_available %d\n", known)
	if truncated {
		text.WriteString("queuelens_queue_metrics_truncated 1\n")
	} else {
		text.WriteString("queuelens_queue_metrics_truncated 0\n")
	}
	return text.String(), nil
}
