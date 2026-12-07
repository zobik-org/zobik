package spawner

import "testing"

func ptr(v float64) *float64 { return &v }

// sig is a vector with the own and subtree cost per task and per resolution
// and the median duration; a negative value is undefined.
func sig(own, subtree, duration float64) signals {
	v := signals{NObservations: 10, Margin: ptr(0.1)}
	if own >= 0 {
		v.CostOwnP50, v.CostPerResolutionOwn = ptr(own), ptr(own)
	}
	if subtree >= 0 {
		v.CostSubtreeP50, v.CostPerResolutionSubtree = ptr(subtree), ptr(subtree)
	}
	if duration >= 0 {
		v.DurationP50 = ptr(duration)
	}
	return v
}

// The comparison under tie-break: dominance without weights over the
// objective of the pair, with relative margins (implementation §4.1, §4.2).
func TestBeats(t *testing.T) {
	p := strategy{minObservations: 6, promotionMargin: 0.1}
	for _, c := range []struct {
		name            string
		m, n            signals
		win, comparable bool
	}{
		{"cheaper beyond the margin", sig(0.5, 0, 100), sig(1, 0, 100), true, true},
		{"cheaper within the margin", sig(0.95, 0, 100), sig(1, 0, 100), false, true},
		{"cheaper within the margin, faster beyond it", sig(0.95, 0, 50), sig(1, 0, 100), true, true},
		{"cost shifted to the subtree", sig(0.5, 0.6, 100), sig(1, 0.1, 100), false, true},
		{"cheaper on both", sig(0.5, 0.05, 100), sig(1, 0.1, 100), true, true},
		{"cheaper own, subtree within the margin", sig(0.5, 0.105, 100), sig(1, 0.1, 100), true, true},
		{"paid and faster against a free node", sig(0.02, 0, 50), sig(0, 0, 100), false, true},
		{"free against a paid node", sig(0, 0, 200), sig(0.02, 0, 100), true, true},
		{"both free, faster", sig(0, 0, 50), sig(0, 0, 100), true, true},
		{"both free, within the margin", sig(0, 0, 95), sig(0, 0, 100), false, true},
		{"undefined cost per resolution", sig(-1, 0, 100), sig(1, 0, 100), false, false},
		{"undefined duration, both free", sig(0, 0, -1), sig(0, 0, 100), false, false},
	} {
		win, comparable := p.beats(c.m, c.n)
		if win != c.win || comparable != c.comparable {
			t.Errorf("%s: win %v comparable %v, want %v %v", c.name, win, comparable, c.win, c.comparable)
		}
	}
}

// The vacancy's order: evaluable entries by rounds of the one no other beats,
// and among those no comparison separates, the one that runs, then the one with
// more observations, then the closest (implementation §4.3).
func TestOrder(t *testing.T) {
	p := strategy{minObservations: 6, promotionMargin: 0.1}
	entry := func(ref string, sim float64, running, evaluable bool, v signals) candidate {
		c := candidate{similarity: sim, running: running, evaluable: evaluable, evidence: v}
		c.entry.ArtifactRef = ref
		return c
	}
	more := sig(1, 0, 100)
	more.NObservations = 20
	got := p.order([]candidate{
		entry("unmeasured-close", 0.9, false, false, signals{}),
		entry("dear-close", 0.9, false, true, sig(1, 0, 100)),
		entry("cheap-far", 0.6, false, true, sig(0.5, 0, 100)),
		entry("dear-running", 0.5, true, true, sig(1, 0, 100)),
		entry("dear-more", 0.5, false, true, more),
		entry("unmeasured-running", 0.5, true, false, signals{}),
	})
	want := []string{"cheap-far", "dear-running", "dear-more", "dear-close", "unmeasured-running", "unmeasured-close"}
	for i, c := range got {
		if c.entry.ArtifactRef != want[i] {
			t.Fatalf("position %d: %s, want %v", i, c.entry.ArtifactRef, want)
		}
	}
}
