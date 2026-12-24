package integration

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/shellghostt/queuelens/internal/analytics"
	"github.com/shellghostt/queuelens/internal/lifecycle"
	"github.com/shellghostt/queuelens/internal/store"
	"github.com/shellghostt/queuelens/pkg/protocol"
)

func TestAnalyticsMetricRulesUnknownsWindowDedupAndNoRawDependency(t *testing.T) {
	f := newLifecycleFixture(t, true)
	at := f.now.UTC().Truncate(time.Hour)
	r := store.NewAnalyticsReader(f.db, nil, time.Second)
	ctx := lifecycleContext(t)
	for _, kind := range []string{"failure_rate", "p99_latency", "worker_down"} {
		rule := analytics.Rule{Name: kind, Kind: kind, Queue: "m3", Threshold: .1, WindowSeconds: 3600, Enabled: true}
		if kind == "p99_latency" {
			rule.Threshold = 20
		}
		if kind == "worker_down" {
			rule.Queue = ""
			rule.WorkerID = "never-observed"
			rule.Threshold = 60
			rule.WindowSeconds = 10
		}
		if _, err := r.SaveRule(ctx, rule, true, at); err != nil {
			t.Fatal(err)
		}
	}
	check := func(tick time.Time, episodes, open int) {
		t.Helper()
		if _, err := r.EvaluateAlerts(ctx, tick); err != nil {
			t.Fatal(err)
		}
		if got := sqlCount(t, f, "SELECT count(*) FROM alerts_fired"); got != episodes {
			t.Fatalf("episodes=%d want=%d", got, episodes)
		}
		if got := sqlCount(t, f, "SELECT count(*) FROM alerts_fired WHERE resolved_at IS NULL"); got != open {
			t.Fatalf("open=%d want=%d", got, open)
		}
	}
	check(at, 0, 0)
	check(at.Add(5*time.Second), 0, 0)
	d := 40
	completed := lifecycleEvent(at.Add(-time.Minute), "complete", "c", 1, protocol.StateCompleted)
	completed.DurationMS = &d
	failed := lifecycleEvent(at.Add(-time.Minute), "failed", "f", 1, protocol.StateFailed)
	mustWrite(t, f, completed, failed)
	drainProjection(t, f, f.now, lifecycle.DefaultPolicy())
	drainRollups(t, f, at)
	check(at.Add(10*time.Second), 0, 0)
	check(at.Add(15*time.Second), 1, 1) // p99 has only one sample.
	second := lifecycleEvent(at.Add(-time.Minute), "complete2", "c2", 1, protocol.StateCompleted)
	second.DurationMS = &d
	mustWrite(t, f, second)
	drainProjection(t, f, f.now, lifecycle.DefaultPolicy())
	drainRollups(t, f, at)
	check(at.Add(20*time.Second), 1, 1)
	check(at.Add(25*time.Second), 2, 2)
	// A known late correction clears failure rate, then a rebreach in the same
	// aligned hour cannot produce a second episode. No raw table is needed.
	mustSQL(t, f, "UPDATE metrics_hourly SET failed=0 WHERE queue='m3'")
	check(at.Add(30*time.Second), 2, 1)
	mustSQL(t, f, "UPDATE metrics_hourly SET failed=1 WHERE queue='m3'")
	check(at.Add(35*time.Second), 2, 1)
	check(at.Add(40*time.Second), 2, 1)
	mustSQL(t, f, "DROP TABLE queue_events")
	series, err := r.Timeseries(ctx, analytics.Query{Queue: "m3", From: at.Add(-time.Hour), Until: at, Step: "1h"}, at)
	if err != nil || !series.Available || len(series.Points) != 1 {
		t.Fatal("analytics depended on raw event storage", series, err)
	}
	// A new empty closed hour is unknown, so neither open episode clears.
	check(at.Add(time.Hour), 2, 1)
}

func TestAlertWebhookDurableOutboxToOwnedTLSReceiver(t *testing.T) {
	f := newLifecycleFixture(t, true)
	_, _, at := firingRule(t, f)
	var received analytics.Notification
	var key string
	receiver := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "POST" || r.Header.Get("Authorization") != "Bearer synthetic-notification-only" {
			t.Error("invalid request")
		}
		key = r.Header.Get("Idempotency-Key")
		if err := json.NewDecoder(r.Body).Decode(&received); err != nil {
			t.Error(err)
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer receiver.Close()
	sender, err := analytics.NewWebhook(receiver.URL, "synthetic-notification-only", receiver.Client())
	if err != nil {
		t.Fatal(err)
	}
	defer sender.Close()
	if more, e := f.db.NotifyOnce(lifecycleContext(t), sender, at); e != nil || !more {
		t.Fatal(more, e)
	}
	if received.ID < 1 || received.AlertID < 1 || received.Transition != "fired" || key == "" {
		t.Fatal("missing durable identity", received, key)
	}
	if sqlCount(t, f, "SELECT count(*) FROM alert_notifications WHERE status='delivered' AND attempts=1") != 1 {
		t.Fatal("delivery acknowledgement not persisted")
	}
}
