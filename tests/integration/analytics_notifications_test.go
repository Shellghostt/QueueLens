package integration

import (
	"testing"
	"time"

	"github.com/shellghostt/queuelens/internal/analytics"
	"github.com/shellghostt/queuelens/internal/store"
)

func firingRule(t *testing.T, f lifecycleFixture) (*store.AnalyticsReader, analytics.Rule, time.Time) {
	t.Helper()
	at := f.now.UTC().Truncate(analytics.Tick)
	r := store.NewAnalyticsReader(f.db, func(_ string) *analytics.BrokerSample { return &analytics.BrokerSample{Depth: 10, At: at} }, time.Hour)
	rule, err := r.SaveRule(lifecycleContext(t), analytics.Rule{Name: "notify", Kind: "queue_depth", Queue: "m3", Threshold: 5, WindowSeconds: 10, Enabled: true}, true, at)
	if err != nil {
		t.Fatal(err)
	}
	for n := range 3 {
		if _, err = r.EvaluateAlerts(lifecycleContext(t), at.Add(time.Duration(n)*analytics.Tick)); err != nil {
			t.Fatal(err)
		}
	}
	return r, rule, at.Add(2 * analytics.Tick)
}

func TestAlertNotificationLeaseFencingRetryAndPerAlertOrdering(t *testing.T) {
	f := newLifecycleFixture(t, true)
	r, rule, at := firingRule(t, f)
	ctx := lifecycleContext(t)
	first, err := f.db.ClaimNotification(ctx, at)
	if err != nil || first.ID == 0 {
		t.Fatal(first, err)
	}
	if another, e := f.db.ClaimNotification(ctx, at); e != nil || another.ID != 0 {
		t.Fatal("leased notification claimed twice", another, e)
	}
	rule.Enabled = false
	if _, err = r.SaveRule(ctx, rule, false, at.Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	if another, e := f.db.ClaimNotification(ctx, at.Add(2*time.Second)); e != nil || another.ID != 0 {
		t.Fatal("resolution overtook pending firing", another, e)
	}
	reclaimed, err := f.db.ClaimNotification(ctx, at.Add(31*time.Second))
	if err != nil || reclaimed.ID != first.ID || reclaimed.Attempts != 2 || reclaimed.Token == first.Token {
		t.Fatal("crashed lease was not reclaimed", reclaimed, err)
	}
	if ack, e := f.db.FinishNotification(ctx, first, at.Add(32*time.Second), true); e != nil || ack {
		t.Fatal("stale lease acknowledged", ack, e)
	}
	if ack, e := f.db.FinishNotification(ctx, reclaimed, at.Add(32*time.Second), true); e != nil || !ack {
		t.Fatal("current lease failed", ack, e)
	}
	resolved, err := f.db.ClaimNotification(ctx, at.Add(33*time.Second))
	if err != nil || resolved.ID == 0 || resolved.Event.Transition != "resolved" {
		t.Fatal("resolution not delivered in order", resolved, err)
	}
	clock := at.Add(34 * time.Second)
	for attempt := 1; attempt <= 5; attempt++ {
		lease := resolved
		if attempt > 1 {
			var e error
			lease, e = f.db.ClaimNotification(ctx, clock)
			if e != nil || lease.ID != resolved.ID {
				t.Fatal(lease, e)
			}
		}
		if lease.Attempts != attempt {
			t.Fatal("retry count", lease.Attempts, attempt)
		}
		if ack, e := f.db.FinishNotification(ctx, lease, clock.Add(time.Second), false); e != nil || !ack {
			t.Fatal(ack, e)
		}
		clock = clock.Add(11 * time.Minute)
	}
	if next, e := f.db.ClaimNotification(ctx, clock); e != nil || next.ID != 0 {
		t.Fatal("exhausted delivery retried", next, e)
	}
	if sqlCount(t, f, "SELECT count(*) FROM alert_notifications WHERE status='failed' AND attempts=5") != 1 {
		t.Fatal("delivery failure not persisted")
	}
}

func TestAlertNotificationDisabledIsExplicit(t *testing.T) {
	f := newLifecycleFixture(t, true)
	r, _, at := firingRule(t, f)
	if more, err := f.db.NotifyOnce(lifecycleContext(t), nil, at); err != nil || !more {
		t.Fatal(more, err)
	}
	page, err := r.History(lifecycleContext(t), analytics.HistoryQuery{})
	if err != nil || len(page.Items) != 1 || page.Items[0].Delivery != "disabled" {
		t.Fatal(page, err)
	}
}
