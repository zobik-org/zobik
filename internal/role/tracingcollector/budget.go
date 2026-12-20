package tracingcollector

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"zobik.org/zobik/internal/bus"
	"zobik.org/zobik/internal/contention"
	"zobik.org/zobik/internal/globalconfig"
	"zobik.org/zobik/internal/role"
)

// accumulated is what the trace's own facts add up to (architecture §3.15.1):
// the cost of every terminal event, and one reopen per attempt announced with
// a previous_attempt. A re-announcement of the same attempt is the same
// reopen, and an event the role already keeps is not added again.
func (t *trace) accumulated() contention.Budget {
	var b contention.Budget
	reopens := map[string]bool{}
	for _, f := range t.Facts {
		switch {
		case outcomes[f.Type] != "" && f.Data.Metrics != nil:
			b.Cost += f.Data.Metrics.Cost
		case f.Type == bus.TypeAnnounced && f.Data.PreviousAttempt != nil:
			reopens[f.Task] = true
		}
	}
	b.Reopens = int64(len(reopens))
	return t.Base.Add(b)
}

// counts says whether the fact moves the accumulated budget.
func (f *fact) counts() bool {
	return (outcomes[f.Type] != "" && f.Data.Metrics != nil) ||
		(f.Type == bus.TypeAnnounced && f.Data.PreviousAttempt != nil)
}

// rootClosed says whether the trace's root has closed (architecture §3.9.1).
func (t *trace) rootClosed() bool {
	for _, f := range t.Facts {
		if f.Task == t.ID && outcomes[f.Type] != "" {
			return true
		}
	}
	return false
}

const costEpsilon = 1e-9

// budgets writes budget:<TraceID> and renews budget_limit:<TraceID>
// (architecture §3.15.2, implementation §1.2.10).
type budgets struct {
	kv jetstream.KeyValue
}

// base is what the registry holds for a trace the role starts keeping: what
// was accumulated before its events reached this volume.
func (b *budgets) base(ctx context.Context, traceID string) (contention.Budget, error) {
	have, _, err := contention.ReadBudget(ctx, b.kv, traceID)
	if err != nil || have == nil {
		return contention.Budget{}, err
	}
	return *have, nil
}

// write takes budget:<TraceID> to the trace's accumulated count, and returns
// what the key holds after it. The count never decreases, so what is written is
// the larger of the two in each dimension. An unchanged count is written only
// when renewing. Each write is a CAS on the revision read, so as not to
// overwrite what another instance wrote during a rebalancing (implementation
// §1.2.10).
func (b *budgets) write(ctx context.Context, traceID string, count contention.Budget, renew bool) (contention.Budget, error) {
	for range 5 {
		have, rev, err := contention.ReadBudget(ctx, b.kv, traceID)
		if err != nil {
			return count, err
		}
		next := count
		if have != nil {
			next = count.Max(*have)
			if next == *have && !renew {
				return next, nil
			}
		}
		v, err := json.Marshal(next)
		if err != nil {
			return count, err
		}
		if have == nil {
			_, err = b.kv.Create(ctx, contention.BudgetKey(traceID), v)
		} else {
			_, err = b.kv.Update(ctx, contention.BudgetKey(traceID), v, rev)
		}
		if err == nil {
			return next, nil
		}
		if !errors.Is(err, jetstream.ErrKeyExists) {
			return count, err
		}
	}
	return count, fmt.Errorf("budget of %s: the key kept changing under the write", traceID)
}

// renewLimit rewrites budget_limit:<TraceID> unchanged, if the trace has one.
func (b *budgets) renewLimit(ctx context.Context, traceID string) error {
	e, err := b.kv.Get(ctx, contention.BudgetLimitKey(traceID))
	if errors.Is(err, jetstream.ErrKeyNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	_, err = b.kv.Update(ctx, e.Key(), e.Value(), e.Revision())
	if errors.Is(err, jetstream.ErrKeyExists) {
		return nil // written since it was read: renewed by that write
	}
	return err
}

// renew rewrites a trace's budget keys, so that they expire
// context_retention_grace after the last rewrite.
func (b *budgets) renew(ctx context.Context, traceID string, count contention.Budget) (contention.Budget, error) {
	held, err := b.write(ctx, traceID, count, true)
	if err != nil {
		return held, err
	}
	return held, b.renewLimit(ctx, traceID)
}

// countBudget writes the budget of the trace f belongs to after applying f,
// and renews its keys one last time when f closes the root. It returns what
// the registry holds after the write, and whether f moved the count.
func (c *collector) countBudget(ctx context.Context, traceID string, f fact) (contention.Budget, bool, error) {
	closesRoot := f.Task == traceID && outcomes[f.Type] != ""
	if !f.counts() && !closesRoot {
		return contention.Budget{}, false, nil
	}
	c.mu.Lock()
	t := c.traces[traceID]
	var count contention.Budget
	if t != nil {
		count = t.accumulated()
	}
	c.mu.Unlock()
	if t == nil {
		return contention.Budget{}, false, nil
	}
	ctx, cancel := context.WithTimeout(ctx, opTimeout)
	defer cancel()
	if closesRoot {
		held, err := c.budgets.renew(ctx, traceID, count)
		if err != nil {
			return held, false, err
		}
		return held, false, c.reconcile(traceID, held, time.Now())
	}
	held, err := c.budgets.write(ctx, traceID, count, false)
	if err != nil {
		return held, false, err
	}
	return held, f.counts(), c.reconcile(traceID, held, time.Time{})
}

// reconcile takes into the trace's base what the registry holds beyond the
// trace's own facts: what another instance counted from events this volume
// never kept. The events that follow add to it instead of hiding under it. It
// compares against the facts the trace holds now, which a write from another
// goroutine may have counted. A renewal records when both keys were rewritten.
func (c *collector) reconcile(traceID string, held contention.Budget, renewed time.Time) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !renewed.IsZero() {
		c.renewed[traceID] = renewed
	}
	t := c.traces[traceID]
	if t == nil {
		return nil
	}
	count := t.accumulated()
	// A difference below costEpsilon is the rounding of adding the same costs.
	if held.Cost-count.Cost < costEpsilon && held.Reopens <= count.Reopens {
		return nil
	}
	base := t.Base
	if held.Cost-count.Cost >= costEpsilon {
		t.Base.Cost += held.Cost - count.Cost
	}
	t.Base.Reopens += max(held.Reopens-count.Reopens, 0)
	if err := c.store.save(t); err != nil {
		t.Base = base
		return err
	}
	return nil
}

// renewBudgets rewrites the budget keys of each live trace last renewed before
// before. A trace whose root closed was renewed one last time at its close, and
// is left to expire. A trace that fails is logged and left for the next pass,
// and the rest go on; it returns how many failed.
func (c *collector) renewBudgets(ctx context.Context, l *role.Loop, before time.Time) int {
	type due struct {
		id    string
		count contention.Budget
	}
	var list []due
	c.mu.Lock()
	for id, t := range c.traces {
		if !c.renewed[id].Before(before) || t.rootClosed() {
			continue
		}
		list = append(list, due{id, t.accumulated()})
	}
	c.mu.Unlock()
	failed := 0
	for _, d := range list {
		l.Mark()
		rctx, cancel := context.WithTimeout(ctx, opTimeout)
		held, err := c.budgets.renew(rctx, d.id, d.count)
		cancel()
		if err == nil {
			err = c.reconcile(d.id, held, time.Now())
		}
		if err != nil {
			log.Printf("tracing_collector: renewing the budget of %s: %v", d.id, err)
			failed++
		}
	}
	return failed
}

// renewDue renews the budget keys of each live trace whose last renewal is a
// third of context_retention_grace old (implementation §6, The initial Global
// Configuration).
func (c *collector) renewDue(ctx context.Context, l *role.Loop, now time.Time) {
	c.renewBudgets(ctx, l, now.Add(-time.Duration(c.grace.Load())/3))
}

// loadBudgets is the first half of the precondition for claiming the coverage
// lease: every live trace's budget is in the registry, and the registry's is in
// the trace (architecture §3.15.7). It renews each one, and retries only those
// that failed.
func (c *collector) loadBudgets(ctx context.Context, l *role.Loop) error {
	start := time.Now()
	for c.renewBudgets(ctx, l, start) > 0 {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second):
		}
	}
	return nil
}

// caughtUp says whether every family has been read up to since: the events
// stored while the role was down are applied, and counted.
func (c *collector) caughtUp(since time.Time) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, f := range families {
		if r, ok := c.read[f]; !ok || r.Before(since) {
			return false
		}
	}
	return true
}

// The coverage lease of the single instance, which owns the whole ring
// (implementation §1.2.10).
var lease = contention.WholeRing

// cover claims coverage:<p> once every family has been read up to since, and
// renews it at a third of coverage_lease_ttl while the role runs; it keeps the
// contention bucket's lifetime on coverage_lease_ttl (architecture §3.15.7,
// implementation §6, The initial Global Configuration). The budget bucket
// follows context_retention_grace in the sweep.
func (c *collector) cover(ctx context.Context, l *role.Loop, js jetstream.JetStream, kv jetstream.KeyValue, since time.Time) {
	value, _ := json.Marshal(lease)
	t := time.NewTicker(time.Second)
	defer t.Stop()
	var next time.Time
	for {
		l.Mark()
		if now := time.Now(); !now.Before(next) && c.caughtUp(since) {
			ttl, err := c.renew(ctx, js, kv, value)
			if err != nil {
				log.Printf("tracing_collector: renewing coverage: %v", err)
				next = now.Add(time.Second)
			} else {
				next = now.Add(ttl / 3)
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// renew renews the open questions and then the lease that declares them in
// force (architecture §3.15.7). A question that fails to renew does not hold
// the lease: the network keeps its coverage, and the question its expiry.
func (c *collector) renew(ctx context.Context, js jetstream.JetStream, kv jetstream.KeyValue, value []byte) (time.Duration, error) {
	c.renewFreezes(ctx)
	return c.renewLease(ctx, js, kv, value)
}

func (c *collector) renewLease(ctx context.Context, js jetstream.JetStream, kv jetstream.KeyValue, value []byte) (time.Duration, error) {
	ctx, cancel := context.WithTimeout(ctx, opTimeout)
	defer cancel()
	ttl, err := currentDuration(ctx, js, "coverage_lease_ttl")
	if err != nil {
		return 0, err
	}
	// The lease does not depend on the lifetime: a failed adjustment is retried
	// on the next renewal.
	if err := bus.FollowLifetime(ctx, js, bus.BucketContention, ttl); err != nil {
		log.Printf("tracing_collector: the contention bucket's lifetime: %v", err)
	}
	_, err = kv.Put(ctx, contention.CoverageKey(lease), value)
	return ttl, err
}

// currentDuration reads a duration key from the head (architecture §2.3).
func currentDuration(ctx context.Context, js jetstream.JetStream, key string) (time.Duration, error) {
	head, _, err := globalconfig.Head(ctx, js)
	if err != nil {
		return 0, err
	}
	d := head.Duration(key)
	if d <= 0 {
		return 0, fmt.Errorf("%s is %v", key, d)
	}
	return d, nil
}
