package analytics

import (
	"math"
	"regexp"
	"time"
)

var ruleIDPattern = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)

func ValidRuleID(value string) bool { return ruleIDPattern.MatchString(value) }

type Rule struct {
	ID            string    `json:"id"`
	Name          string    `json:"name"`
	Kind          string    `json:"kind"`
	Queue         string    `json:"queue"`
	WorkerID      string    `json:"worker_id"`
	Threshold     float64   `json:"threshold"`
	WindowSeconds int       `json:"window_s"`
	Enabled       bool      `json:"enabled"`
	Version       int64     `json:"version"`
	UpdatedAt     time.Time `json:"updated_at"`
}

func (r Rule) Validate() error {
	if !Identity(r.Name, 128) || math.IsNaN(r.Threshold) || math.IsInf(r.Threshold, 0) || r.Threshold < 0 ||
		r.WindowSeconds < 10 || r.WindowSeconds > 86400 {
		return ErrInvalid
	}
	switch r.Kind {
	case "queue_depth", "stalled_jobs":
		if r.Threshold > 1e9 || r.Threshold != math.Trunc(r.Threshold) {
			return ErrInvalid
		}
	case "worker_down":
		if !Identity(r.WorkerID, 128) || r.Queue != "" || r.Threshold < 60 || r.Threshold > 86400 {
			return ErrInvalid
		}
		return nil
	case "failure_rate", "p99_latency":
		if r.WindowSeconds < 3600 || r.WindowSeconds%3600 != 0 || (r.Kind == "failure_rate" && r.Threshold > 1) ||
			(r.Kind == "p99_latency" && r.Threshold > math.MaxInt32) {
			return ErrInvalid
		}
	default:
		return ErrInvalid
	}
	if !Identity(r.Queue, 256) || r.WorkerID != "" {
		return ErrInvalid
	}
	return nil
}

type Sample struct {
	Known bool
	Value float64
}
type AlertState struct {
	LastTick, PendingSince *time.Time
	ActiveID               *int64
}
type Decision struct {
	State         AlertState
	Fire, Resolve bool
	Known         bool
}

// Evaluate never treats missing data as a known clear condition.
func Evaluate(rule Rule, old AlertState, sample Sample, now time.Time) Decision {
	d := Decision{State: old, Known: sample.Known}
	tick := now.UTC().Truncate(Tick)
	if old.LastTick != nil && !tick.After(*old.LastTick) {
		return d
	}
	d.State.LastTick = &tick
	if !rule.Enabled {
		d.Known = true
		d.Resolve = old.ActiveID != nil
		d.State.ActiveID = nil
		d.State.PendingSince = nil
		return d
	}
	if !sample.Known || math.IsNaN(sample.Value) || math.IsInf(sample.Value, 0) {
		d.Known = false
		d.State.PendingSince = nil
		return d
	}
	if !rule.Enabled || sample.Value <= rule.Threshold {
		d.Resolve = old.ActiveID != nil
		d.State.ActiveID = nil
		d.State.PendingSince = nil
		return d
	}
	if old.ActiveID != nil {
		return d
	}
	if old.LastTick == nil || tick.Sub(*old.LastTick) > 2*Tick {
		d.State.PendingSince = nil
	}
	if d.State.PendingSince == nil {
		d.State.PendingSince = &tick
		return d
	}
	hold := time.Duration(rule.WindowSeconds) * time.Second
	if rule.Kind == "failure_rate" || rule.Kind == "p99_latency" {
		hold = Tick
	}
	d.Fire = tick.Sub(*d.State.PendingSince) >= hold
	return d
}

type Alert struct {
	ID          int64      `json:"id"`
	RuleID      string     `json:"rule_id"`
	WindowStart time.Time  `json:"window_start"`
	FiredAt     time.Time  `json:"fired_at"`
	ResolvedAt  *time.Time `json:"resolved_at"`
	Value       float64    `json:"value"`
	Rule        Rule       `json:"rule"`
	Delivery    string     `json:"delivery"`
}

type HistoryQuery struct {
	Queue, Status string
	Before        int64
	Limit         int
}

func (q HistoryQuery) Normalize() (HistoryQuery, error) {
	if q.Limit == 0 {
		q.Limit = 100
	}
	if q.Status == "" {
		q.Status = "all"
	}
	if q.Limit < 1 || q.Limit > 200 || q.Before < 0 || q.Before > MaxSafe || (q.Queue != "" && !Identity(q.Queue, 256)) ||
		(q.Status != "all" && q.Status != "active" && q.Status != "resolved") {
		return q, ErrInvalid
	}
	return q, nil
}

type HistoryPage struct {
	Items       []Alert `json:"items"`
	NextBefore  *int64  `json:"next_before"`
	Consistency string  `json:"consistency"`
}

type Notification struct {
	ID            int64     `json:"id"`
	AlertID       int64     `json:"alert_id"`
	Transition    string    `json:"transition"`
	At            time.Time `json:"at"`
	Alert         Alert     `json:"alert"`
	Reason        string    `json:"reason"`
	ObservedValue *float64  `json:"observed_value"`
}
