package contention

import (
	"crypto/sha256"
	"encoding/hex"
	"testing"
)

func TestPosition(t *testing.T) {
	id := "4bf92f3577b34da6a3ce929d0e0e4736"
	sum := sha256.Sum256([]byte(id))
	if got, want := Position(id), hex.EncodeToString(sum[:8]); hexOf(got) != want {
		t.Errorf("Position = %s, want %s", hexOf(got), want)
	}
}

func hexOf(p uint64) string {
	b := make([]byte, 8)
	for i := range 8 {
		b[i] = byte(p >> (56 - 8*i))
	}
	return hex.EncodeToString(b)
}

func TestCovers(t *testing.T) {
	id := "4bf92f3577b34da6a3ce929d0e0e4736"
	p := hexOf(Position(id))
	cases := []struct {
		name string
		r    Range
		want bool
	}{
		{"the whole ring", WholeRing, true},
		{"a range that starts at it", Range{p, "ffffffffffffffff"}, true},
		{"a range that ends at it", Range{"0000000000000000", p}, true},
		{"a range past it", Range{hexOf(Position(id) + 1), "ffffffffffffffff"}, false},
		{"a range that wraps around it", Range{hexOf(Position(id) + 1), p}, true},
		{"a range that wraps past it", Range{hexOf(Position(id) + 1), hexOf(Position(id) - 1)}, false},
		{"a malformed range", Range{"0", "f"}, false},
	}
	for _, c := range cases {
		if got := c.r.Covers(id); got != c.want {
			t.Errorf("%s: Covers = %v, want %v", c.name, got, c.want)
		}
	}
}

func TestUncovered(t *testing.T) {
	const (
		q1 = "4000000000000000"
		q2 = "8000000000000000"
		q3 = "c000000000000000"
	)
	cases := []struct {
		name   string
		ranges []Range
		want   []Range
	}{
		{"no lease", nil, []Range{WholeRing}},
		{"the whole ring", []Range{WholeRing}, []Range{}},
		{"a hole in the middle", []Range{{"0000000000000000", "3fffffffffffffff"}, {q2, "ffffffffffffffff"}},
			[]Range{{q1, "7fffffffffffffff"}}},
		{"a hole across the end", []Range{{q1, "bfffffffffffffff"}},
			[]Range{{q3, "3fffffffffffffff"}}},
		{"a lease that wraps", []Range{{q3, "3fffffffffffffff"}},
			[]Range{{q1, "bfffffffffffffff"}}},
		{"two holes", []Range{{q1, "7fffffffffffffff"}, {q3, "ffffffffffffffff"}},
			[]Range{{"0000000000000000", "3fffffffffffffff"}, {q2, "bfffffffffffffff"}}},
		{"overlapping leases", []Range{{"0000000000000000", q2}, {q1, "ffffffffffffffff"}}, []Range{}},
		{"a malformed lease", []Range{{"0", "f"}}, []Range{WholeRing}},
	}
	for _, c := range cases {
		got := Uncovered(c.ranges)
		if len(got) != len(c.want) {
			t.Errorf("%s: Uncovered = %v, want %v", c.name, got, c.want)
			continue
		}
		for i := range got {
			if got[i] != c.want[i] {
				t.Errorf("%s: Uncovered = %v, want %v", c.name, got, c.want)
			}
		}
	}
}

func TestMinusAndOverlaps(t *testing.T) {
	const (
		q1 = "4000000000000000"
		q2 = "8000000000000000"
		q3 = "c000000000000000"
	)
	grown := Range{q1, "ffffffffffffffff"}
	got := grown.Minus([]Range{{q1, "7fffffffffffffff"}})
	if len(got) != 1 || got[0] != (Range{q2, "ffffffffffffffff"}) {
		t.Errorf("Minus = %v", got)
	}
	if got := grown.Minus([]Range{{q1, "ffffffffffffffff"}}); len(got) != 0 {
		t.Errorf("Minus of a range held whole = %v", got)
	}
	wrap := Range{q3, "3fffffffffffffff"}
	got = wrap.Minus([]Range{{"0000000000000000", "3fffffffffffffff"}})
	if len(got) != 1 || got[0] != (Range{q3, "ffffffffffffffff"}) {
		t.Errorf("Minus of a range that wraps = %v", got)
	}
	got = WholeRing.Minus([]Range{{q1, "7fffffffffffffff"}})
	if len(got) != 1 || got[0] != (Range{q2, "3fffffffffffffff"}) {
		t.Errorf("Minus leaving a stretch across the end = %v", got)
	}
	if !wrap.Overlaps(Range{"0000000000000000", "0000000000000001"}) || wrap.Overlaps(Range{q1, "bfffffffffffffff"}) ||
		!(Range{"0000000000000000", "3fffffffffffffff"}).Overlaps(Range{"3fffffffffffffff", q2}) {
		t.Error("Overlaps")
	}
}
