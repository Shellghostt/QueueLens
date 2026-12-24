package integration

import (
	"bytes"
	"encoding/json"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/shellghostt/queuelens/internal/analytics"
	"github.com/shellghostt/queuelens/internal/api"
	"github.com/shellghostt/queuelens/internal/lifecycle"
	"github.com/shellghostt/queuelens/internal/store"
	"github.com/shellghostt/queuelens/pkg/protocol"
)

func TestAnalyticsAPIAuthValidationRuleVersionAndUnknowns(t *testing.T) {
	f := newLifecycleFixture(t, true)
	at := f.now.Truncate(time.Hour).Add(-time.Hour)
	e := lifecycleEvent(at.Add(time.Minute), "api-event", "api-job", 1, protocol.StateCompleted)
	d := 40
	e.DurationMS = &d
	mustWrite(t, f, e)
	drainProjection(t, f, f.now, lifecycle.DefaultPolicy())
	drainRollups(t, f, f.now)
	r := store.NewAnalyticsReader(f.db, nil, 5*time.Second)
	h := api.New(api.Options{Token: lifecycleToken, Analytics: r, Now: func() time.Time { return f.now }})
	request := func(method, path, body string, authorized bool) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		if authorized {
			req.Header.Set("Authorization", "Bearer "+lifecycleToken)
		}
		recorder := httptest.NewRecorder()
		h.ServeHTTP(recorder, req)
		return recorder
	}
	if response := request("GET", "/v1/metrics/timeseries?queue=m3", "", false); response.Code != 401 {
		t.Fatal(response.Code)
	}
	path := "/v1/metrics/timeseries?queue=m3&from=" + url.QueryEscape(at.Format(time.RFC3339)) + "&to=" + url.QueryEscape(at.Add(time.Hour).Format(time.RFC3339))
	response := request("GET", path, "", true)
	var series analytics.Series
	if response.Code != 200 || json.Unmarshal(response.Body.Bytes(), &series) != nil || !series.Available || len(series.Points) != 1 || series.Points[0].P99 == nil || *series.Points[0].P99 != 40 {
		t.Fatal(response.Code, response.Body.String())
	}
	for _, query := range []string{"?queue=m3&queue=m3", "?queue=m3&step=5m", "?queue=m3&from=", "?queue=m3&unknown=x", "?queue="} {
		if response = request("GET", "/v1/metrics/timeseries"+query, "", true); response.Code != 400 {
			t.Fatal(query, response.Code)
		}
	}
	body := `{"name":"depth","kind":"queue_depth","queue":"m3","threshold":5,"window_s":10}`
	response = request("POST", "/v1/alert-rules", body, true)
	var rule analytics.Rule
	if response.Code != 201 || json.Unmarshal(response.Body.Bytes(), &rule) != nil || !rule.Enabled || rule.Version != 1 {
		t.Fatal(response.Code, response.Body.String())
	}
	patch := `{"enabled":false,"version":1}`
	if response = request("PATCH", "/v1/alert-rules?id="+rule.ID, patch, true); response.Code != 200 {
		t.Fatal(response.Code, response.Body.String())
	}
	if response = request("PATCH", "/v1/alert-rules?id="+rule.ID, patch, true); response.Code != 409 {
		t.Fatal("stale version accepted", response.Code)
	}
	for _, invalid := range []string{`{"kind":"invalid"}`, body + ` {}`, `{"name":"x","kind":"queue_depth","queue":"m3","threshold":1e999}`, `{"webhook":"https://bad.invalid"}`} {
		if response = request("POST", "/v1/alert-rules", invalid, true); response.Code != 400 {
			t.Fatal("invalid rule accepted", response.Code)
		}
	}
	response = request("GET", "/metrics", "", false)
	if response.Code != 200 || bytes.Contains(response.Body.Bytes(), []byte("queue=")) {
		t.Fatal("public metrics exposed queue labels")
	}
	response = request("GET", "/metrics", "", true)
	if !strings.Contains(response.Body.String(), "queuelens_queue_failure_fraction_available") || !strings.Contains(response.Body.String(), "queuelens_collector_lag_available") {
		t.Fatal("private metrics absent", response.Body.String())
	}
	if response = request("GET", "/v1/alerts?limit=201", "", true); response.Code != 400 {
		t.Fatal(response.Code)
	}
}

func TestStallRetentionCannotFalselyResolveAnOpenEpisode(t *testing.T) {
	f := newLifecycleFixture(t, true)
	at := f.now.UTC().Truncate(analytics.Tick)
	mustWrite(t, f, lifecycleEvent(at, "retained-stall", "old-stall", 1, protocol.StateStalled))
	drainProjection(t, f, f.now, lifecycle.DefaultPolicy())
	r := store.NewAnalyticsReader(f.db, nil, time.Second)
	if _, err := r.SaveRule(lifecycleContext(t), analytics.Rule{Name: "stall", Kind: "stalled_jobs", Queue: "m3", Threshold: 0, WindowSeconds: 10, Enabled: true}, true, at); err != nil {
		t.Fatal(err)
	}
	for n := range 3 {
		if _, err := r.EvaluateAlerts(lifecycleContext(t), at.Add(time.Duration(n)*analytics.Tick)); err != nil {
			t.Fatal(err)
		}
	}
	if sqlCount(t, f, "SELECT count(*) FROM alerts_fired WHERE resolved_at IS NULL") != 1 {
		t.Fatal("stall did not fire")
	}
	mustSQL(t, f, "UPDATE job_runs SET first_received_at=$1", f.now.Add(-31*24*time.Hour))
	if _, err := f.db.MaintainBatch(lifecycleContext(t), at.Add(2*analytics.Tick), lifecycle.DefaultPolicy()); err != nil {
		t.Fatal(err)
	}
	if _, err := r.EvaluateAlerts(lifecycleContext(t), at.Add(3*analytics.Tick)); err != nil {
		t.Fatal(err)
	}
	if sqlCount(t, f, "SELECT count(*) FROM alerts_fired WHERE resolved_at IS NULL") != 1 {
		t.Fatal("retention manufactured a clear condition")
	}
}
