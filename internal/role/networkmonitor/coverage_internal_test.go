package networkmonitor

import (
	"testing"
	"time"

	"zobik.org/zobik/internal/contention"
)

// A stretch never covered that grows over a lease that disappears counts at
// once, from that lease's expiry, which is never later than the read that saw
// it gone (implementation §1.2.8).
func TestCoverageReadMerges(t *testing.T) {
	ttl := 30 * time.Second
	t0 := time.Now()
	for _, c := range []struct {
		name    string
		written time.Time
		want    time.Time
	}{
		{"a lease that lived its lifetime", t0.Add(-ttl), t0},
		{"a lease gone before its lifetime", t0, t0.Add(ttl / 2)},
	} {
		lease := contention.Lease{Key: "coverage.4000000000000000", Range: contention.Range{From: "4000000000000000", To: "ffffffffffffffff"}, Written: c.written}
		var cov coverage
		if lost, gaps := cov.read([]contention.Lease{lease}, t0, ttl); len(lost) != 0 || len(gaps) != 1 {
			t.Fatalf("%s: a stretch never covered counted at once: %v %v", c.name, lost, gaps)
		}
		lost, _ := cov.read(nil, t0.Add(ttl/2), ttl)
		if len(lost) != 1 || lost[0].From != "0000000000000000" || !lost[0].expiry.Equal(c.want) {
			t.Errorf("%s: the merged stretch %+v", c.name, lost)
		}
	}
}
