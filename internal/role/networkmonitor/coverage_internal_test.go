package networkmonitor

import (
	"testing"
	"time"

	"zobik.org/zobik/internal/contention"
)

// A stretch never covered that grows over a lease that disappears counts at
// once, from that lease's expiry (implementation §1.2.8).
func TestCoverageReadMerges(t *testing.T) {
	ttl := 30 * time.Second
	t0 := time.Now()
	lease := contention.Lease{Key: "coverage.4000000000000000", Range: contention.Range{From: "4000000000000000", To: "ffffffffffffffff"}, Written: t0}
	var c coverage
	if lost, gaps := c.read([]contention.Lease{lease}, t0, ttl); len(lost) != 0 || len(gaps) != 1 {
		t.Fatalf("a stretch never covered counted at once: %v %v", lost, gaps)
	}
	now := t0.Add(ttl)
	lost, _ := c.read(nil, now.Add(-ttl/2), ttl)
	if len(lost) != 1 || lost[0].From != "0000000000000000" || !lost[0].expiry.Equal(t0.Add(ttl)) {
		t.Fatalf("the merged stretch %+v", lost)
	}
}
