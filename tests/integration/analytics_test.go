package integration

import (
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/shellghostt/queuelens/internal/analytics"
	"github.com/shellghostt/queuelens/internal/lifecycle"
	"github.com/shellghostt/queuelens/internal/store"
	"github.com/shellghostt/queuelens/migrations"
	"github.com/shellghostt/queuelens/pkg/protocol"
)

func drainRollups(t *testing.T, f lifecycleFixture, at time.Time) int {
	t.Helper()
	total := 0
	for range 1000 {
		n, err := f.db.RollupBatch(lifecycleContext(t), at)
		if err != nil {
			t.Fatal(err)
		}
		if n > analytics.BatchSize {
			t.Fatal("unbounded rollup batch")
		}
		total += n
		if n == 0 {
			return total
		}
	}
	t.Fatal("rollups did not drain")
	return total
}

func TestAnalyticsCorrectionsPruningAndWeightedPercentiles(t *testing.T) {
	f := newLifecycleFixture(t, true)
	at := f.now.Truncate(time.Hour).Add(-2 * time.Hour)
	policy := lifecycle.DefaultPolicy()
	for n := range 101 {
		e := lifecycleEvent(at.Add(time.Minute), fmt.Sprintf("duration-%d", n), fmt.Sprintf("job-%d", n), 1, protocol.StateCompleted)
		duration := 10
		if n == 100 {
			duration = 10000
			e.TS = at.Add(time.Hour + time.Minute)
		}
		e.DurationMS = &duration
		mustWrite(t, f, e)
	}
	drainProjection(t, f, f.now, policy)
	r := store.NewAnalyticsReader(f.db, nil, 5*time.Second)
	q := analytics.Query{Queue: "m3", From: at, Until: at.Add(2 * time.Hour), Step: "6h"}
	before, err := r.Timeseries(lifecycleContext(t), q, f.now)
	if err != nil || before.Available || before.Reason != "analytics_backlog" {
		t.Fatal(before, err)
	}
	if drainRollups(t, f, f.now) != 101 {
		t.Fatal("lost dirty attempts")
	}
	s, err := r.Timeseries(lifecycleContext(t), q, f.now)
	if err != nil || !s.Available || len(s.Points) != 1 {
		t.Fatal(s, err)
	}
	p := s.Points[0]
	if p.Completed == nil || *p.Completed != 101 || p.DurationCount == nil || *p.DurationCount != 101 || p.P99 == nil || *p.P99 != 10 {
		t.Fatalf("weighted real-duration percentile: %+v", p)
	}
	// Identical retained producer identity creates no new contribution.
	e := lifecycleEvent(at.Add(time.Minute), "duration-0", "job-0", 1, protocol.StateCompleted)
	d := 10
	e.DurationMS = &d
	if mustWrite(t, f, e) != 0 {
		t.Fatal("duplicate identity persisted")
	}
	if drainRollups(t, f, f.now) != 0 {
		t.Fatal("duplicate dirtied rollup")
	}
	// A later selected completion moves the bucket and replaces its duration.
	e = lifecycleEvent(at.Add(time.Hour+2*time.Minute), "corrected", "job-0", 1, protocol.StateCompleted)
	d = 40
	e.DurationMS = &d
	mustWrite(t, f, e)
	drainProjection(t, f, f.now, policy)
	drainRollups(t, f, f.now)
	if sqlCount(t, f, "SELECT completed::integer FROM metrics_hourly WHERE queue='m3' AND bucket=$1", at) != 99 {
		t.Fatal("old bucket was not corrected")
	}
	if sqlCount(t, f, "SELECT completed::integer FROM metrics_hourly WHERE queue='m3' AND bucket=$1", at.Add(time.Hour)) != 2 {
		t.Fatal("new bucket was not corrected")
	}
	// Cleanup rolls up pending history before removing compact attempts.
	e = lifecycleEvent(at.Add(time.Minute), "pending-before-prune", "prune-job", 1, protocol.StateCompleted)
	e.DurationMS = &d
	mustWrite(t, f, e)
	drainProjection(t, f, f.now, policy)
	old := f.now.Add(-31 * 24 * time.Hour)
	mustSQL(t, f, "UPDATE job_runs SET first_received_at=$1,last_received_at=$1", old)
	if _, err = f.db.MaintainBatch(lifecycleContext(t), f.now, policy); err != nil {
		t.Fatal(err)
	}
	if sqlCount(t, f, "SELECT count(*) FROM job_attempts") != 0 {
		t.Fatal("processed attempts not pruned")
	}
	if sqlCount(t, f, "SELECT sum(completed)::integer FROM metrics_hourly") != 102 {
		t.Fatal("rollups did not survive history pruning")
	}
}

func TestAnalyticsUpgradeIsBoundedAndPreservesM4Summaries(t *testing.T) {
	f := newLifecycleFixture(t, false)
	for _, name := range []string{"0001_queue_events.sql", "0002_workers.sql", "0003_lifecycle.sql", "0004_dashboard.sql"} {
		body, err := migrations.FS.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		mustSQL(t, f, string(body))
	}
	mustSQL(t, f, `CREATE TABLE schema_migrations(name text PRIMARY KEY,applied_at timestamptz NOT NULL DEFAULT now())`)
	for _, name := range []string{"0001_queue_events.sql", "0002_workers.sql", "0003_lifecycle.sql", "0004_dashboard.sql"} {
		mustSQL(t, f, "INSERT INTO schema_migrations(name) VALUES($1)", name)
	}
	duration := 42
	a, _ := lifecycle.FromFact(lifecycle.Fact{Queue: "upgrade", JobID: "j", Attempt: 1, State: protocol.StateCompleted, TS: f.now.Add(-time.Hour), ReceivedAt: f.now, DurationMS: &duration})
	body, err := json.Marshal(a)
	if err != nil {
		t.Fatal(err)
	}
	for n := range 130 {
		mustSQL(t, f, `INSERT INTO job_attempts(queue,job_id,attempt,summary) VALUES('upgrade',$1,1,$2)`, fmt.Sprintf("job-%d", n), body)
	}
	if err = f.db.Migrate(lifecycleContext(t)); err != nil {
		t.Fatal(err)
	}
	if err = f.db.Migrate(lifecycleContext(t)); err != nil {
		t.Fatal(err)
	}
	if sqlCount(t, f, "SELECT count(*) FROM job_attempts WHERE summary=$1::jsonb", body) != 130 {
		t.Fatal("upgrade changed summary")
	}
	if n, e := f.db.RollupBatch(lifecycleContext(t), f.now); e != nil || n != 128 {
		t.Fatal("backfill bound", n, e)
	}
	if drainRollups(t, f, f.now) != 2 {
		t.Fatal("backfill checkpoint lost")
	}
	if sqlCount(t, f, "SELECT sum(completed)::integer FROM metrics_hourly") != 130 {
		t.Fatal("backfill changed count")
	}
}

func TestAnalyticsAtomicCheckpointRollbackAndRestart(t *testing.T) {
	f := newLifecycleFixture(t, true)
	e := lifecycleEvent(f.now.Add(-time.Hour), "atomic", "atomic", 1, protocol.StateCompleted)
	d := 64
	e.DurationMS = &d
	mustWrite(t, f, e)
	drainProjection(t, f, f.now, lifecycle.DefaultPolicy())
	mustSQL(t, f, `CREATE FUNCTION refuse_analytics() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'synthetic checkpoint failure'; END $$;
		CREATE TRIGGER refuse_checkpoint BEFORE UPDATE ON analytics_state FOR EACH ROW EXECUTE FUNCTION refuse_analytics()`)
	if _, err := f.db.RollupBatch(lifecycleContext(t), f.now); err == nil {
		t.Fatal("injected checkpoint failure ignored")
	}
	if sqlCount(t, f, "SELECT count(*) FROM metrics_hourly") != 0 || sqlCount(t, f, "SELECT count(*) FROM job_attempts WHERE analytics_pending") != 1 {
		t.Fatal("partial rollup committed")
	}
	mustSQL(t, f, "DROP TRIGGER refuse_checkpoint ON analytics_state; DROP FUNCTION refuse_analytics()")
	restarted, err := store.New(lifecycleContext(t), f.dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer restarted.Close()
	if n, e := restarted.RollupBatch(lifecycleContext(t), f.now); e != nil || n != 1 {
		t.Fatal(n, e)
	}
	if n, e := restarted.RollupBatch(lifecycleContext(t), f.now); e != nil || n != 0 {
		t.Fatal(n, e)
	}
}

func TestAlertDedupUnknownResolutionAndPersistedState(t *testing.T) {
	f := newLifecycleFixture(t, true)
	at := f.now.Truncate(analytics.Tick)
	depth := int64(10)
	known := true
	r := store.NewAnalyticsReader(f.db, func(_ string) *analytics.BrokerSample {
		if !known {
			return nil
		}
		return &analytics.BrokerSample{Depth: depth, At: at}
	}, time.Hour)
	rule, err := r.SaveRule(lifecycleContext(t), analytics.Rule{Name: "depth", Kind: "queue_depth", Queue: "m3", Threshold: 5, WindowSeconds: 10, Enabled: true}, true, at)
	if err != nil {
		t.Fatal(err)
	}
	for n := range 3 {
		if _, err = r.EvaluateAlerts(lifecycleContext(t), at.Add(time.Duration(n)*analytics.Tick)); err != nil {
			t.Fatal(err)
		}
	}
	if sqlCount(t, f, "SELECT count(*) FROM alerts_fired") != 1 || sqlCount(t, f, "SELECT count(*) FROM alert_notifications") != 1 {
		t.Fatal("expected one firing")
	}
	for range 3 {
		if _, err = r.EvaluateAlerts(lifecycleContext(t), at.Add(2*analytics.Tick)); err != nil {
			t.Fatal(err)
		}
	}
	known = false
	if _, err = r.EvaluateAlerts(lifecycleContext(t), at.Add(3*analytics.Tick)); err != nil {
		t.Fatal(err)
	}
	if sqlCount(t, f, "SELECT count(*) FROM alerts_fired WHERE resolved_at IS NULL") != 1 {
		t.Fatal("unknown resolved")
	}
	known = true
	depth = 0
	if _, err = r.EvaluateAlerts(lifecycleContext(t), at.Add(4*analytics.Tick)); err != nil {
		t.Fatal(err)
	}
	if sqlCount(t, f, "SELECT count(*) FROM alerts_fired WHERE resolved_at IS NOT NULL") != 1 || sqlCount(t, f, "SELECT count(*) FROM alert_notifications") != 2 {
		t.Fatal("clear did not resolve")
	}
	// Editing is versioned and cannot retroactively alter the firing definition.
	rule.Name = "edited"
	edited, err := r.SaveRule(lifecycleContext(t), rule, false, at.Add(time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	if edited.Version != 2 {
		t.Fatal("version not advanced")
	}
	if _, err = r.SaveRule(lifecycleContext(t), rule, false, at.Add(time.Minute)); err != analytics.ErrConflict {
		t.Fatal("stale mutation accepted", err)
	}
	history, err := r.History(lifecycleContext(t), analytics.HistoryQuery{})
	if err != nil || len(history.Items) != 1 || history.Items[0].Rule.Name != "depth" {
		t.Fatal("immutable history", history, err)
	}
}

// Compile-time proof that the store exposes the full bounded API contract.
var _ analytics.Reader = (*store.AnalyticsReader)(nil)
