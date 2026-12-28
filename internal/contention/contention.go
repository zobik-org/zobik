// Package contention is the Contention Registry's contract: its keys, the value
// of each, and a trace's place on the Tracing Collector's ring (architecture
// §3.15.2, §3.15.7, implementation §1.2.10). The Tracing Collector writes it;
// the Task Broker, the Network Monitor and the Integration Sidecar read it.
package contention

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

// The keys, with the specification's colons as dots (implementation §1.2.10).
func BudgetKey(traceID string) string      { return "budget." + traceID }
func BudgetLimitKey(traceID string) string { return "budget_limit." + traceID }
func FreezeKey(traceID string) string      { return FreezePrefix + traceID }
func CoverageKey(r Range) string           { return coveragePrefix + r.From }

const coveragePrefix = "coverage."

// Budget is the value of budget:<TraceID>: what a trace has accumulated
// (architecture §3.15.1). It never decreases.
type Budget struct {
	Cost    float64 `json:"cost"`
	Reopens int64   `json:"reopens"`
}

// Max is the larger of b and o in each dimension.
func (b Budget) Max(o Budget) Budget {
	return Budget{Cost: max(b.Cost, o.Cost), Reopens: max(b.Reopens, o.Reopens)}
}

// Add is b plus o in each dimension.
func (b Budget) Add(o Budget) Budget {
	return Budget{Cost: b.Cost + o.Cost, Reopens: b.Reopens + o.Reopens}
}

// ReadBudget reads a trace's budget and the revision it was read at; a trace
// without one returns nil and revision 0.
func ReadBudget(ctx context.Context, kv jetstream.KeyValue, traceID string) (*Budget, uint64, error) {
	e, err := kv.Get(ctx, BudgetKey(traceID))
	if errors.Is(err, jetstream.ErrKeyNotFound) {
		return nil, 0, nil
	}
	if err != nil {
		return nil, 0, err
	}
	var b Budget
	if err := json.Unmarshal(e.Value(), &b); err != nil {
		return nil, 0, fmt.Errorf("contention: %s: %w", e.Key(), err)
	}
	return &b, e.Revision(), nil
}

// Position is a trace's place on the Tracing Collector's ring: the first 8
// bytes of the SHA-256 of its TraceID, big-endian (implementation §1.2.10).
func Position(traceID string) uint64 {
	sum := sha256.Sum256([]byte(traceID))
	return binary.BigEndian.Uint64(sum[:8])
}

// Range is the value of coverage:<p>: the positions a partition covers, both
// ends included, each as 16 lowercase hexadecimal characters. A range whose
// From is greater than its To wraps around the end of the ring.
type Range struct {
	From string `json:"from"`
	To   string `json:"to"`
}

// WholeRing is the range of the single instance that owns the ring
// (implementation thesis 3).
var WholeRing = Range{From: "0000000000000000", To: "ffffffffffffffff"}

// Covers says whether the range covers the TraceID; a malformed range covers none.
func (r Range) Covers(traceID string) bool { return r.Contains(Position(traceID)) }

// Contains says whether the range holds the position; a malformed range holds none.
func (r Range) Contains(p uint64) bool {
	from, err1 := parse(r.From)
	to, err2 := parse(r.To)
	if err1 != nil || err2 != nil {
		return false
	}
	if from <= to {
		return from <= p && p <= to
	}
	return p >= from || p <= to
}

// span is a stretch of the ring that does not wrap, both ends included.
type span struct{ from, to uint64 }

// spansOf are the stretches the ranges hold, sorted by where they start; a
// range that wraps holds two, and a malformed one none.
func spansOf(ranges []Range) []span {
	var out []span
	for _, r := range ranges {
		from, err1 := parse(r.From)
		to, err2 := parse(r.To)
		switch {
		case err1 != nil || err2 != nil:
		case from <= to:
			out = append(out, span{from, to})
		default:
			out = append(out, span{from, math.MaxUint64}, span{0, to})
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].from < out[j].from })
	return out
}

// complement are the stretches of the ring outside the sorted spans, sorted.
func complement(spans []span) []span {
	var gaps []span
	next := uint64(0)
	for _, s := range spans {
		if s.from > next {
			gaps = append(gaps, span{next, s.from - 1})
		}
		if s.to == math.MaxUint64 {
			return gaps
		}
		if s.to+1 > next {
			next = s.to + 1
		}
	}
	return append(gaps, span{next, math.MaxUint64})
}

// intersect is what two sorted lists of disjoint spans share, sorted.
func intersect(a, b []span) []span {
	var out []span
	for i, j := 0, 0; i < len(a) && j < len(b); {
		from, to := max(a[i].from, b[j].from), min(a[i].to, b[j].to)
		if from <= to {
			out = append(out, span{from, to})
		}
		if a[i].to < b[j].to {
			i++
		} else {
			j++
		}
	}
	return out
}

// merged are the spans as ranges, sorted by where they start: a span that ends
// at the end of the ring and one that starts at its beginning are one range
// that wraps.
func merged(spans []span) []Range {
	if n := len(spans); n > 1 && spans[0].from == 0 && spans[n-1].to == math.MaxUint64 {
		spans = append([]span{}, spans...)
		spans[0].from = spans[n-1].from
		spans = spans[:n-1]
		sort.Slice(spans, func(i, j int) bool { return spans[i].from < spans[j].from })
	}
	out := make([]Range, 0, len(spans))
	for _, s := range spans {
		out = append(out, Range{From: hex16(s.from), To: hex16(s.to)})
	}
	return out
}

// Uncovered are the stretches of the ring outside every range, each from where
// it starts, and one that crosses the end of the ring wrapped around it
// (implementation §1.2.8). A malformed range covers nothing.
func Uncovered(ranges []Range) []Range { return merged(complement(spansOf(ranges))) }

// Minus are the stretches of r outside every range of by.
func (r Range) Minus(by []Range) []Range {
	return merged(intersect(normalized(spansOf([]Range{r})), complement(spansOf(by))))
}

// Within are the stretches of r inside o.
func (r Range) Within(o Range) []Range {
	return merged(intersect(normalized(spansOf([]Range{r})), normalized(spansOf([]Range{o}))))
}

// Merge joins the ranges into the stretches they cover together.
func Merge(ranges []Range) []Range { return merged(normalized(spansOf(ranges))) }

// Overlaps says whether the two ranges share a position.
func (r Range) Overlaps(o Range) bool {
	return len(intersect(normalized(spansOf([]Range{r})), normalized(spansOf([]Range{o})))) > 0
}

// normalized merges overlapping sorted spans into disjoint ones.
func normalized(spans []span) []span { return complement(complement(spans)) }

func hex16(p uint64) string { return fmt.Sprintf("%016x", p) }

// FreezePrefix is the prefix of every freeze:trace:<TraceID> key.
const FreezePrefix = "freeze.trace."

// TraceOfFreeze is the TraceID a freeze key names, or "" if it is not one.
func TraceOfFreeze(key string) string {
	if !strings.HasPrefix(key, FreezePrefix) {
		return ""
	}
	return strings.TrimPrefix(key, FreezePrefix)
}

// Freeze is the value of freeze:trace:<TraceID>: the open question that holds
// the trace frozen (architecture §3.15.2). TaskID is its last attempt's, the
// only one whose answer is applied; Attempts, PreviousAttempt and FinalRound
// are that attempt's place in its lineage (architecture §3.5.2). Announced records that the
// attempt's announcement went out: a write that is not announced yet is
// announced again by whoever finds it.
type Freeze struct {
	TaskID           string    `json:"task_id"`
	ThresholdCrossed string    `json:"threshold_crossed"`
	Since            time.Time `json:"since"`
	Attempts         int       `json:"attempts"`
	PreviousAttempt  string    `json:"previous_attempt,omitempty"`
	FinalRound       bool      `json:"final_round,omitempty"`
	Announced        bool      `json:"announced,omitempty"`
}

// ReadFreeze reads a trace's freeze and the revision it was read at; a trace
// without one returns nil and revision 0.
func ReadFreeze(ctx context.Context, kv jetstream.KeyValue, traceID string) (*Freeze, uint64, error) {
	e, err := kv.Get(ctx, FreezeKey(traceID))
	if errors.Is(err, jetstream.ErrKeyNotFound) {
		return nil, 0, nil
	}
	if err != nil {
		return nil, 0, err
	}
	var f Freeze
	if err := json.Unmarshal(e.Value(), &f); err != nil {
		return nil, 0, fmt.Errorf("contention: %s: %w", e.Key(), err)
	}
	return &f, e.Revision(), nil
}

// Limit is the value of budget_limit:<TraceID>: the trace's effective limit
// once a human decision raised it, and the extensions it received
// (architecture §3.15.2, §3.15.6). Decided is the TaskID of the query whose
// continue wrote it, so the same answer applied again does not extend twice.
type Limit struct {
	Cost              float64 `json:"cost"`
	Reopens           int64   `json:"reopens"`
	ExtensionsGranted int     `json:"extensions_granted"`
	Decided           string  `json:"decided,omitempty"`
}

// ReadLimit reads a trace's extended limit and the revision it was read at; a
// trace without one returns nil and revision 0.
func ReadLimit(ctx context.Context, kv jetstream.KeyValue, traceID string) (*Limit, uint64, error) {
	e, err := kv.Get(ctx, BudgetLimitKey(traceID))
	if errors.Is(err, jetstream.ErrKeyNotFound) {
		return nil, 0, nil
	}
	if err != nil {
		return nil, 0, err
	}
	var l Limit
	if err := json.Unmarshal(e.Value(), &l); err != nil {
		return nil, 0, fmt.Errorf("contention: %s: %w", e.Key(), err)
	}
	return &l, e.Revision(), nil
}

// Frozen says whether the trace carries the freeze mark; the Task Broker and
// the channel that holds the trace's delivery read its presence only
// (architecture §3.15.2, §3.15.3).
func Frozen(ctx context.Context, kv jetstream.KeyValue, traceID string) (bool, error) {
	_, err := kv.Get(ctx, FreezeKey(traceID))
	if errors.Is(err, jetstream.ErrKeyNotFound) {
		return false, nil
	}
	return err == nil, err
}

// Lease is a live coverage lease: its key, its range and when it was last written.
type Lease struct {
	Key     string
	Range   Range
	Written time.Time
}

// ListLeases reads the live coverage leases (architecture §3.15.7): the
// bucket's lifetime removes a lease that is not renewed. A value that does not
// decode covers nothing, so it is left out.
func ListLeases(ctx context.Context, kv jetstream.KeyValue) ([]Lease, error) {
	w, err := kv.WatchFiltered(ctx, []string{coveragePrefix + "*"}, jetstream.IgnoreDeletes())
	if err != nil {
		return nil, err
	}
	defer func() { _ = w.Stop() }()
	var leases []Lease
	for {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case e, ok := <-w.Updates():
			// The watch delivers the current values and then a nil entry.
			if !ok || e == nil {
				return leases, nil
			}
			var r Range
			if err := json.Unmarshal(e.Value(), &r); err == nil {
				leases = append(leases, Lease{Key: e.Key(), Range: r, Written: e.Created()})
			}
		}
	}
}

// Leases reads the ranges of the live coverage leases.
func Leases(ctx context.Context, kv jetstream.KeyValue) ([]Range, error) {
	leases, err := ListLeases(ctx, kv)
	if err != nil {
		return nil, err
	}
	ranges := make([]Range, 0, len(leases))
	for _, l := range leases {
		ranges = append(ranges, l.Range)
	}
	return ranges, nil
}

// RiskCoverageKey is risk:coverage, which holds the open question of
// budget_coverage_lost (architecture §3.15.2, §3.15.7).
const RiskCoverageKey = "risk.coverage"

// Risk is the value of risk:coverage (implementation §1.2.10): the question's
// last attempt with its place in its lineage, as in Freeze; Requester, the
// Network Monitor instance whose write opened it; Since, the oldest
// expiry of its partitions; the Partitions it asks about, of which Added are
// those whose notices its first attempt broadcasts; Decision, the answer
// or the silence once stamped; and Uncontained, the partitions an earlier
// question of the key closed with run_uncontained, which are not asked about
// again.
type Risk struct {
	TaskID          string    `json:"task_id"`
	Requester       string    `json:"requester"`
	Attempts        int       `json:"attempts"`
	PreviousAttempt string    `json:"previous_attempt,omitempty"`
	FinalRound      bool      `json:"final_round,omitempty"`
	Announced       bool      `json:"announced,omitempty"`
	Since           time.Time `json:"since"`
	Partitions      []Range   `json:"partitions"`
	Added           []Range   `json:"added,omitempty"`
	Decision        string    `json:"decision,omitempty"`
	Uncontained     []Range   `json:"uncontained,omitempty"`
	// Written is when the Bus stored the value read.
	Written time.Time `json:"-"`
}

// ReadRisk reads risk:coverage and the revision it was read at; without one it
// returns nil and revision 0.
func ReadRisk(ctx context.Context, kv jetstream.KeyValue) (*Risk, uint64, error) {
	e, err := kv.Get(ctx, RiskCoverageKey)
	if errors.Is(err, jetstream.ErrKeyNotFound) {
		return nil, 0, nil
	}
	if err != nil {
		return nil, 0, err
	}
	var r Risk
	if err := json.Unmarshal(e.Value(), &r); err != nil {
		// The revision goes with the error, so a value that does not decode
		// can be replaced over it.
		return nil, e.Revision(), fmt.Errorf("contention: %s: %w", e.Key(), err)
	}
	r.Written = e.Created()
	return &r, e.Revision(), nil
}

// FreezeEntry is a freeze key as a listing reads it.
type FreezeEntry struct {
	TraceID  string
	Value    []byte
	Revision uint64
}

// Freezes lists the freeze keys the bucket holds: the frozen traces
// (architecture §3.15.2).
func Freezes(ctx context.Context, kv jetstream.KeyValue) ([]FreezeEntry, error) {
	w, err := kv.WatchFiltered(ctx, []string{FreezePrefix + "*"}, jetstream.IgnoreDeletes())
	if err != nil {
		return nil, err
	}
	defer func() { _ = w.Stop() }()
	var out []FreezeEntry
	for {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case e, ok := <-w.Updates():
			// The watch delivers the current values and then a nil entry.
			if !ok || e == nil {
				return out, nil
			}
			out = append(out, FreezeEntry{TraceID: TraceOfFreeze(e.Key()), Value: e.Value(), Revision: e.Revision()})
		}
	}
}

// Covered says whether any of the ranges covers the TraceID.
func Covered(ranges []Range, traceID string) bool {
	for _, r := range ranges {
		if r.Covers(traceID) {
			return true
		}
	}
	return false
}

func parse(s string) (uint64, error) {
	if len(s) != 16 {
		return 0, fmt.Errorf("contention: %q is not 16 hexadecimal characters", s)
	}
	return strconv.ParseUint(s, 16, 64)
}
