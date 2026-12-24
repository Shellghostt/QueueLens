package analytics

import (
	"math"
	"testing"
	"time"

	"github.com/shellghostt/queuelens/internal/lifecycle"
	"github.com/shellghostt/queuelens/pkg/protocol"
)

func TestHistogramCoversActualDurationsWithoutAveragingQuantiles(t *testing.T) {
	for _, duration := range []int{0, 1, 31, 63, 64, 65, 66, 100, 1000, 32768, math.MaxInt32} {
		index := Bin(duration)
		upper := Upper(index)
		if index < 0 || index >= Bins || upper < duration {
			t.Fatalf("bad bin %d: %d %d", duration, index, upper)
		}
		if duration < 64 && duration != upper {
			t.Fatal("small durations must remain exact")
		}
		if duration >= 64 && float64(upper-duration)/float64(duration) >= 0.03125 {
			t.Fatal("histogram error budget")
		}
	}
	if Bin(-1) != -1 || Bin(math.MaxInt32+1) != -1 {
		t.Fatal("invalid duration admitted")
	}
	var combined Histogram
	if err := combined.Add(Bin(10), 100); err != nil {
		t.Fatal(err)
	}
	if err := combined.Add(Bin(10000), 1); err != nil {
		t.Fatal(err)
	}
	if p := combined.Percentile(99); p == nil || *p != 10 {
		t.Fatal("must merge real sample weights, not hourly percentiles", p)
	}
	if err := combined.Add(Bin(10000), -1); err != nil {
		t.Fatal(err)
	}
	if err := combined.Add(Bin(10000), -1); err == nil {
		t.Fatal("negative duration counts admitted")
	}
	var empty Histogram
	if empty.Percentile(50) != nil {
		t.Fatal("empty is unknown")
	}
}

func TestContributionsPreserveUnknownConflictAndSourceHours(t *testing.T) {
	at := time.Date(2026, 12, 25, 0, 0, 0, 0, time.UTC)
	duration := 0
	a := lifecycle.Attempt{Selected: lifecycle.Observation{State: protocol.StateCompleted, TS: at.Add(time.Hour), DurationMS: &duration},
		Evidence: lifecycle.Evidence{EnqueuedAt: &at}}
	c := Contributions(a, at.Add(-time.Hour))
	if len(c) != 2 || c[0].Enqueued != 1 || c[1].Completed != 1 || c[1].Bin != 0 {
		t.Fatal(c)
	}
	a.Evidence.TerminalConflict = true
	c = Contributions(a, at)
	if c[1].Bin != -1 || c[1].MissingDuration != 1 || c[1].Conflicting != 1 {
		t.Fatal("conflict became duration evidence")
	}
	c = Contributions(a, at.Add(2*time.Hour))
	if c[0].Counted || c[1].Counted {
		t.Fatal("expired contribution counted")
	}
}

func TestAlertDistinctTicksWindowsUnknownAndResolution(t *testing.T) {
	rule := Rule{Name: "depth", Kind: "queue_depth", Queue: "q", Threshold: 5, WindowSeconds: 10, Enabled: true}
	if err := rule.Validate(); err != nil {
		t.Fatal(err)
	}
	at := time.Date(2026, 12, 25, 0, 0, 0, 0, time.UTC)
	sample := Sample{Known: true, Value: 10}
	one := Evaluate(rule, AlertState{}, sample, at)
	if one.Fire {
		t.Fatal("single sample fired")
	}
	if Evaluate(rule, one.State, sample, at).Fire {
		t.Fatal("same tick fired")
	}
	two := Evaluate(rule, one.State, sample, at.Add(Tick))
	if two.Fire {
		t.Fatal("hold not satisfied")
	}
	three := Evaluate(rule, two.State, sample, at.Add(2*Tick))
	if !three.Fire {
		t.Fatal("held breach did not fire")
	}
	id := int64(1)
	three.State.ActiveID = &id
	unknown := Evaluate(rule, three.State, Sample{}, at.Add(3*Tick))
	if unknown.Resolve || unknown.State.ActiveID == nil {
		t.Fatal("unknown falsely resolved")
	}
	clear := Evaluate(rule, unknown.State, Sample{Known: true, Value: 1}, at.Add(4*Tick))
	if !clear.Resolve || clear.State.ActiveID != nil {
		t.Fatal("known clear did not resolve")
	}
	gap := Evaluate(rule, one.State, sample, at.Add(time.Minute))
	if gap.Fire {
		t.Fatal("unobserved gap counted as continuous breach")
	}
	rule.Threshold = math.NaN()
	if rule.Validate() == nil {
		t.Fatal("NaN threshold admitted")
	}
}
