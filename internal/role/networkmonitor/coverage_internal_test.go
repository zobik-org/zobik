package networkmonitor

import (
	"testing"
	"time"

	"zobik.org/zobik/internal/contention"
)

// What a lease that disappears held counts at once, from that lease's expiry,
// which is never later than the read that saw it gone; the part of the same
// stretch never covered counts after the lifetime, from its first sighting
// (implementation §1.2.8).
func TestCoverageReadParts(t *testing.T) {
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
		if len(lost) != 1 || lost[0].Range != lease.Range || !lost[0].expiry.Equal(c.want) {
			t.Errorf("%s: what the lease held %+v", c.name, lost)
		}
		lost, _ = cov.read(nil, t0.Add(ttl), ttl)
		if len(lost) != 2 || lost[0].From != "0000000000000000" || !lost[0].expiry.Equal(t0) || !lost[1].expiry.Equal(c.want) {
			t.Errorf("%s: the part never covered %+v", c.name, lost)
		}
	}
}

// A lease rewritten over a smaller range gave up the rest, which counts at once
// (implementation §1.2.8).
func TestCoverageReadShrunk(t *testing.T) {
	ttl := 30 * time.Second
	t0 := time.Now()
	whole := contention.Lease{Key: "coverage.0000000000000000", Range: contention.Range{From: "0000000000000000", To: "ffffffffffffffff"}, Written: t0}
	half := whole
	half.Range.To, half.Written = "7fffffffffffffff", t0.Add(time.Second)
	var cov coverage
	cov.read([]contention.Lease{whole}, t0, ttl)
	lost, _ := cov.read([]contention.Lease{half}, t0.Add(time.Second), ttl)
	if len(lost) != 1 || lost[0].From != "8000000000000000" || !lost[0].expiry.Equal(t0.Add(time.Second)) {
		t.Errorf("what the lease gave up %+v", lost)
	}
}
