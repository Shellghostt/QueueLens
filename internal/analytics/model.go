// Package analytics defines bounded observed-attempt metrics and alert policy.
package analytics

import (
	"context"
	"errors"
	"math"
	"math/bits"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/shellghostt/queuelens/internal/lifecycle"
	"github.com/shellghostt/queuelens/pkg/protocol"
)

const Bins = 864
const MaxSafe int64 = 9007199254740991
const BatchSize = 128
const Tick = 5 * time.Second
const QueryTimeout = 250 * time.Millisecond

var ErrInvalid = errors.New("invalid analytics input")
var ErrUnavailable = errors.New("analytics unavailable")
var ErrConflict = errors.New("alert rule version conflict")
var ErrNotFound = errors.New("alert rule not found")

type Policy struct {
	Retention time.Duration
}

func DefaultPolicy() Policy { return Policy{Retention: 400 * 24 * time.Hour} }
func (p Policy) Validate() error {
	if p.Retention < 24*time.Hour || p.Retention > 4000*24*time.Hour || p.Retention%(24*time.Hour) != 0 {
		return ErrInvalid
	}
	return nil
}

// Histogram counts supplied integer durations, never averages of percentiles.
type Histogram [Bins]int64

func Bin(ms int) int {
	if ms < 0 || ms > math.MaxInt32 {
		return -1
	}
	if ms < 64 {
		return ms
	}
	e := bits.Len32(uint32(ms)) - 1
	return 64 + (e-6)*32 + (ms >> (e - 5)) - 32
}

func Upper(bin int) int {
	if bin < 0 || bin >= Bins {
		return -1
	}
	if bin < 64 {
		return bin
	}
	x := bin - 64
	return ((33 + x%32) << (x/32 + 1)) - 1
}

func (h *Histogram) Add(bin int, delta int64) error {
	if bin < 0 || bin >= Bins || h[bin] < 0 || h[bin] > MaxSafe || delta > MaxSafe || delta < -MaxSafe ||
		h[bin]+delta < 0 || h[bin]+delta > MaxSafe {
		return ErrInvalid
	}
	h[bin] += delta
	return nil
}

func (h Histogram) Count() (int64, error) {
	var n int64
	for _, count := range h {
		if count < 0 || count > MaxSafe-n {
			return 0, ErrInvalid
		}
		n += count
	}
	return n, nil
}

func (h Histogram) Percentile(percent int) *int {
	n, err := h.Count()
	if err != nil || n == 0 || percent < 1 || percent > 100 {
		return nil
	}
	target := (n*int64(percent) + 99) / 100
	var seen int64
	for index, count := range h {
		seen += count
		if seen >= target {
			value := Upper(index)
			return &value
		}
	}
	return nil
}

type Counts struct {
	Enqueued        int64 `json:"enqueued"`
	Completed       int64 `json:"completed"`
	Failed          int64 `json:"failed"`
	Conflicting     int64 `json:"conflicting"`
	MissingDuration int64 `json:"missing_duration"`
}

func (c *Counts) Add(other Counts, sign int64) error {
	if sign != 1 && sign != -1 {
		return ErrInvalid
	}
	to := []*int64{&c.Enqueued, &c.Completed, &c.Failed, &c.Conflicting, &c.MissingDuration}
	from := []int64{other.Enqueued, other.Completed, other.Failed, other.Conflicting, other.MissingDuration}
	for i, v := range from {
		if v < 0 || v > MaxSafe || *to[i] < 0 || *to[i] > MaxSafe || *to[i]+sign*v < 0 || *to[i]+sign*v > MaxSafe {
			return ErrInvalid
		}
	}
	for i, v := range from {
		*to[i] += sign * v
	}
	return nil
}

type Contribution struct {
	Bucket time.Time `json:"bucket"`
	Counts
	Bin     int  `json:"bin"`
	Counted bool `json:"counted"`
}

func Contributions(a lifecycle.Attempt, cutoff time.Time) []Contribution {
	result := make([]Contribution, 0, 2)
	if a.Evidence.EnqueuedAt != nil {
		at := a.Evidence.EnqueuedAt.UTC().Truncate(time.Hour)
		result = append(result, Contribution{Bucket: at, Counts: Counts{Enqueued: 1}, Bin: -1, Counted: !at.Before(cutoff)})
	}
	if a.Selected.State != protocol.StateCompleted && a.Selected.State != protocol.StateFailed {
		return result
	}
	c := Contribution{Bucket: a.Selected.TS.UTC().Truncate(time.Hour), Bin: -1}
	c.Counted = !c.Bucket.Before(cutoff)
	if a.Evidence.TerminalConflict {
		c.Conflicting = 1
	}
	if a.Selected.State == protocol.StateFailed {
		c.Failed = 1
	} else {
		c.Completed = 1
		if a.Selected.DurationMS != nil && !a.Evidence.TerminalConflict && !a.Evidence.PossibleReuse {
			c.Bin = Bin(*a.Selected.DurationMS)
		}
		if c.Bin < 0 {
			c.MissingDuration = 1
		}
	}
	return append(result, c)
}

type Bucket struct {
	Queue string    `json:"queue"`
	At    time.Time `json:"bucket"`
	Counts
	Histogram     Histogram `json:"histogram"`
	DurationCount int64     `json:"duration_count"`
	P50           *int      `json:"p50_ms"`
	P95           *int      `json:"p95_ms"`
	P99           *int      `json:"p99_ms"`
}

func (b *Bucket) Summarize() error {
	var valid Counts
	if err := valid.Add(b.Counts, 1); err != nil {
		return err
	}
	n, err := b.Histogram.Count()
	if err != nil || n+b.MissingDuration != b.Completed {
		return ErrInvalid
	}
	b.DurationCount = n
	b.P50, b.P95, b.P99 = b.Histogram.Percentile(50), b.Histogram.Percentile(95), b.Histogram.Percentile(99)
	return nil
}

type Query struct {
	Queue, Metric, Step string
	From, Until         time.Time
}

func (q Query) Normalize(now time.Time, retention time.Duration) (Query, error) {
	if !Identity(q.Queue, 256) {
		return q, ErrInvalid
	}
	if q.Step == "" {
		q.Step = "1h"
	}
	if q.Step != "1h" && q.Step != "6h" && q.Step != "24h" {
		return q, ErrInvalid
	}
	if q.Metric == "" {
		q.Metric = "all"
	}
	switch q.Metric {
	case "all", "enqueued", "completed", "failed", "failure_rate", "p50_latency", "p95_latency", "p99_latency":
	default:
		return q, ErrInvalid
	}
	if q.Until.IsZero() {
		q.Until = now.UTC().Truncate(time.Hour)
	}
	if q.From.IsZero() {
		q.From = q.Until.Add(-24 * time.Hour)
	}
	q.From, q.Until = q.From.UTC(), q.Until.UTC()
	if !q.From.Equal(q.From.Truncate(time.Hour)) || !q.Until.Equal(q.Until.Truncate(time.Hour)) ||
		!q.From.Before(q.Until) || q.Until.Sub(q.From) > 30*24*time.Hour ||
		q.Until.After(now.UTC().Truncate(time.Hour)) || q.From.Before(now.Add(-retention).UTC().Truncate(time.Hour)) {
		return q, ErrInvalid
	}
	return q, nil
}

type Point struct {
	At              time.Time `json:"at"`
	Available       bool      `json:"available"`
	HoursObserved   int       `json:"hours_observed"`
	HoursExpected   int       `json:"hours_expected"`
	Enqueued        *int64    `json:"enqueued"`
	Completed       *int64    `json:"completed"`
	Failed          *int64    `json:"failed"`
	Conflicting     *int64    `json:"conflicting"`
	MissingDuration *int64    `json:"missing_duration"`
	DurationCount   *int64    `json:"duration_count"`
	P50             *int      `json:"p50_ms"`
	P95             *int      `json:"p95_ms"`
	P99             *int      `json:"p99_ms"`
	FailureFraction *float64  `json:"failure_fraction"`
	Value           *float64  `json:"value"`
}

type Series struct {
	Queue          string    `json:"queue"`
	From           time.Time `json:"from"`
	Until          time.Time `json:"until"`
	Step           string    `json:"step"`
	Metric         string    `json:"metric"`
	Available      bool      `json:"available"`
	Reason         string    `json:"reason,omitempty"`
	Source         string    `json:"source"`
	QuantileMethod string    `json:"quantile_method"`
	Points         []Point   `json:"points"`
	Limitations    []string  `json:"limitations"`
}

func Identity(value string, max int) bool {
	if len(value) == 0 || len(value) > max || strings.TrimSpace(value) == "" || !utf8.ValidString(value) {
		return false
	}
	for _, c := range value {
		if c < 32 || c == 127 {
			return false
		}
	}
	return true
}

type BrokerSample struct {
	Depth int64
	At    time.Time
	Stale bool
}

type Reader interface {
	Timeseries(context.Context, Query, time.Time) (Series, error)
	Rules(context.Context) ([]Rule, error)
	SaveRule(context.Context, Rule, bool, time.Time) (Rule, error)
	History(context.Context, HistoryQuery) (HistoryPage, error)
	Prometheus(context.Context, []string, time.Time) (string, error)
}
