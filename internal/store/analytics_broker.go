package store

import (
	"github.com/shellghostt/queuelens/internal/analytics"
	"time"
)

// A concurrent server-side poll can finish just after the evaluation's clock
// snapshot. Allow that bounded scheduling race, not a far-future clock value.
func freshBroker(sample *analytics.BrokerSample, at time.Time, pollEvery time.Duration) bool {
	return sample != nil && !sample.Stale && sample.Depth >= 0 && at.Sub(sample.At) >= -analytics.Tick && at.Sub(sample.At) <= 2*pollEvery
}
