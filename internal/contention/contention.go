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
func (r Range) Covers(traceID string) bool {
	from, err1 := parse(r.From)
	to, err2 := parse(r.To)
	if err1 != nil || err2 != nil {
		return false
	}
	p := Position(traceID)
	if from <= to {
		return from <= p && p <= to
	}
	return p >= from || p <= to
}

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

// Leases reads the ranges of the live coverage leases (architecture §3.15.7):
// the bucket's lifetime removes a lease that is not renewed. A value that does
// not decode covers nothing, so it is left out.
func Leases(ctx context.Context, kv jetstream.KeyValue) ([]Range, error) {
	w, err := kv.WatchFiltered(ctx, []string{coveragePrefix + "*"}, jetstream.IgnoreDeletes())
	if err != nil {
		return nil, err
	}
	defer func() { _ = w.Stop() }()
	var ranges []Range
	for {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case e, ok := <-w.Updates():
			// The watch delivers the current values and then a nil entry.
			if !ok || e == nil {
				return ranges, nil
			}
			var r Range
			if err := json.Unmarshal(e.Value(), &r); err == nil {
				ranges = append(ranges, r)
			}
		}
	}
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
