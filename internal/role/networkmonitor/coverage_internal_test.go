package networkmonitor

import (
	"testing"
	"time"

	"zobik.org/zobik/internal/contention"
)

// A lease the role saw disappear makes the coverage count as lost at once,
// from that lease's expiry, which is never later than the read that saw it
// gone; a ring never seen covered counts after the lifetime, from the first
// read (implementation §1.2.8).
func TestCoverageRead(t *testing.T) {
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
		lease := contention.Lease{Key: "coverage.0000000000000000", Range: contention.WholeRing, Written: c.written}
		var cov coverage
		if gaps := cov.read([]contention.Lease{lease}, t0, ttl); len(gaps) != 0 || !cov.expiry.IsZero() {
			t.Fatalf("%s: covered ring read %v %v", c.name, gaps, cov.expiry)
		}
		gaps := cov.read(nil, t0.Add(ttl/2), ttl)
		if len(gaps) != 1 || gaps[0] != contention.WholeRing || !cov.expiry.Equal(c.want) {
			t.Errorf("%s: %v %v", c.name, gaps, cov.expiry)
		}
		// Covered again, it forgets the loss.
		cov.read([]contention.Lease{lease}, t0.Add(ttl), ttl)
		if !cov.expiry.IsZero() || !cov.first.IsZero() {
			t.Errorf("%s: the loss outlived the coverage", c.name)
		}
	}

	var cov coverage
	cov.read(nil, t0, ttl)
	if !cov.expiry.IsZero() {
		t.Fatal("a ring never covered counted at once")
	}
	cov.read(nil, t0.Add(ttl), ttl)
	if !cov.expiry.Equal(t0) {
		t.Errorf("a ring never covered: expiry %v", cov.expiry)
	}
}
