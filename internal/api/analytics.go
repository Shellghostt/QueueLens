package api

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"time"

	"github.com/shellghostt/queuelens/internal/analytics"
)

func (s *Server) analyticsError(w http.ResponseWriter, err error) {
	code, message := http.StatusServiceUnavailable, "analytics unavailable"
	switch {
	case errors.Is(err, analytics.ErrInvalid):
		code, message = 400, "invalid analytics input"
	case errors.Is(err, analytics.ErrConflict):
		code, message = 409, "alert rule version conflict"
	case errors.Is(err, analytics.ErrNotFound):
		code, message = 404, "alert rule not found"
	}
	writeJSON(w, code, map[string]string{"error": message})
}

func (s *Server) handleAnalytics(w http.ResponseWriter, r *http.Request) {
	values, err := strictQuery(r, "queue", "metric", "from", "to", "step")
	if err != nil {
		s.analyticsError(w, analytics.ErrInvalid)
		return
	}
	q := analytics.Query{Queue: values.Get("queue"), Metric: values.Get("metric"), Step: values.Get("step")}
	for key, destination := range map[string]*time.Time{"from": &q.From, "to": &q.Until} {
		if input, ok := values[key]; ok {
			parsed, e := time.Parse(time.RFC3339Nano, input[0])
			if e != nil {
				s.analyticsError(w, analytics.ErrInvalid)
				return
			}
			*destination = parsed
		}
	}
	for _, key := range []string{"metric", "step"} {
		if input, ok := values[key]; ok && input[0] == "" {
			s.analyticsError(w, analytics.ErrInvalid)
			return
		}
	}
	now := s.now()
	q, err = q.Normalize(now, 4000*24*time.Hour)
	if err != nil {
		s.analyticsError(w, err)
		return
	}
	if s.analytics == nil {
		s.analyticsError(w, analytics.ErrUnavailable)
		return
	}
	series, err := s.analytics.Timeseries(r.Context(), q, now)
	if err != nil {
		s.analyticsError(w, err)
		return
	}
	writeDashboardJSON(w, series)
}

func (s *Server) handleAlertRules(w http.ResponseWriter, r *http.Request) {
	if _, err := strictQuery(r); err != nil {
		s.analyticsError(w, analytics.ErrInvalid)
		return
	}
	if s.analytics == nil {
		s.analyticsError(w, analytics.ErrUnavailable)
		return
	}
	rules, err := s.analytics.Rules(r.Context())
	if err != nil {
		s.analyticsError(w, err)
		return
	}
	writeDashboardJSON(w, struct {
		Items    []analytics.Rule `json:"items"`
		MaxRules int              `json:"max_rules"`
	}{rules, 100})
}

func (s *Server) handleAlertHistory(w http.ResponseWriter, r *http.Request) {
	v, err := strictQuery(r, "queue", "status", "before", "limit")
	if err != nil {
		s.analyticsError(w, analytics.ErrInvalid)
		return
	}
	q := analytics.HistoryQuery{Queue: v.Get("queue"), Status: v.Get("status")}
	if input, ok := v["limit"]; ok {
		q.Limit, err = strconv.Atoi(input[0])
		if err != nil || q.Limit < 1 {
			s.analyticsError(w, analytics.ErrInvalid)
			return
		}
	}
	if input, ok := v["before"]; ok {
		q.Before, err = strconv.ParseInt(input[0], 10, 64)
		if err != nil {
			s.analyticsError(w, analytics.ErrInvalid)
			return
		}
	}
	q, err = q.Normalize()
	if err != nil {
		s.analyticsError(w, err)
		return
	}
	if s.analytics == nil {
		s.analyticsError(w, analytics.ErrUnavailable)
		return
	}
	page, err := s.analytics.History(r.Context(), q)
	if err != nil {
		s.analyticsError(w, err)
		return
	}
	writeDashboardJSON(w, page)
}

type ruleInput struct {
	Name          *string  `json:"name"`
	Kind          *string  `json:"kind"`
	Queue         *string  `json:"queue"`
	WorkerID      *string  `json:"worker_id"`
	Threshold     *float64 `json:"threshold"`
	WindowSeconds *int     `json:"window_s"`
	Enabled       *bool    `json:"enabled"`
	Version       *int64   `json:"version"`
}

func (i ruleInput) apply(rule analytics.Rule) analytics.Rule {
	for _, field := range []struct {
		value *string
		to    *string
	}{{i.Name, &rule.Name}, {i.Kind, &rule.Kind}, {i.Queue, &rule.Queue}, {i.WorkerID, &rule.WorkerID}} {
		if field.value != nil {
			*field.to = *field.value
		}
	}
	if i.Threshold != nil {
		rule.Threshold = *i.Threshold
	}
	if i.WindowSeconds != nil {
		rule.WindowSeconds = *i.WindowSeconds
	}
	if i.Enabled != nil {
		rule.Enabled = *i.Enabled
	}
	if i.Version != nil {
		rule.Version = *i.Version
	}
	return rule
}

func (s *Server) handleSaveAlertRule(w http.ResponseWriter, r *http.Request) {
	create := r.Method == http.MethodPost
	allowed := []string{}
	if !create {
		allowed = append(allowed, "id")
	}
	v, err := strictQuery(r, allowed...)
	if err != nil {
		s.analyticsError(w, analytics.ErrInvalid)
		return
	}
	if !create && !analytics.ValidRuleID(v.Get("id")) {
		s.analyticsError(w, analytics.ErrInvalid)
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, 8192)
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	var input ruleInput
	if decoder.Decode(&input) != nil {
		s.analyticsError(w, analytics.ErrInvalid)
		return
	}
	var extra any
	if decoder.Decode(&extra) != io.EOF {
		s.analyticsError(w, analytics.ErrInvalid)
		return
	}
	base := analytics.Rule{Enabled: true, WindowSeconds: 300}
	if create {
		if input.Name == nil || input.Kind == nil || input.Threshold == nil || input.Version != nil {
			s.analyticsError(w, analytics.ErrInvalid)
			return
		}
		if *input.Kind == "failure_rate" || *input.Kind == "p99_latency" {
			base.WindowSeconds = 3600
		}
	} else {
		if input.Version == nil || *input.Version < 1 || *input.Version >= analytics.MaxSafe {
			s.analyticsError(w, analytics.ErrInvalid)
			return
		}
		if s.analytics == nil {
			s.analyticsError(w, analytics.ErrUnavailable)
			return
		}
		rules, e := s.analytics.Rules(r.Context())
		if e != nil {
			s.analyticsError(w, e)
			return
		}
		found := false
		for _, rule := range rules {
			if rule.ID == v.Get("id") {
				base = rule
				found = true
				break
			}
		}
		if !found {
			s.analyticsError(w, analytics.ErrNotFound)
			return
		}
	}
	base = input.apply(base)
	if err = base.Validate(); err != nil {
		s.analyticsError(w, err)
		return
	}
	if s.analytics == nil {
		s.analyticsError(w, analytics.ErrUnavailable)
		return
	}
	result, err := s.analytics.SaveRule(r.Context(), base, create, s.now())
	if err != nil {
		s.analyticsError(w, err)
		return
	}
	code := http.StatusOK
	if create {
		code = http.StatusCreated
	}
	writeJSON(w, code, result)
}
