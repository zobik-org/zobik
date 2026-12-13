package tracingcollector_test

import (
	"encoding/json"
	"errors"
	"math"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go/jetstream"

	"zobik.org/zobik/internal/bus"
	"zobik.org/zobik/internal/contention"
	"zobik.org/zobik/internal/globalconfig"
	"zobik.org/zobik/internal/testnet"
)

// registry opens the Contention Registry's buckets as the Tracing Collector does.
func (f *fixture) registry() (budget, cover jetstream.KeyValue) {
	f.T.Helper()
	js := f.JetStream(f.Conn(bus.TracingCollectorScope.Role, nil))
	budget, err := js.KeyValue(f.Ctx, bus.BucketBudget)
	if err != nil {
		f.T.Fatal(err)
	}
	cover, err = js.KeyValue(f.Ctx, bus.BucketContention)
	if err != nil {
		f.T.Fatal(err)
	}
	return budget, cover
}

// awaitBudget waits until budget:<TraceID> holds want.
func (f *fixture) awaitBudget(kv jetstream.KeyValue, want contention.Budget) {
	f.T.Helper()
	deadline := time.Now().Add(10 * time.Second)
	var have *contention.Budget
	for {
		var err error
		have, _, err = contention.ReadBudget(f.Ctx, kv, f.trace)
		if err != nil {
			f.T.Fatal(err)
		}
		if have != nil && math.Abs(have.Cost-want.Cost) < 1e-9 && have.Reopens == want.Reopens {
			return
		}
		if time.Now().After(deadline) {
			f.T.Fatalf("budget %+v, want %+v", have, want)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// spend closes a task of the trace with cost, as its assignee does.
func (f *fixture) spend(task string, cost float64) *bus.Event {
	return f.emit(bus.TypeCompleted, store, task, bus.SubjectTerminal(bus.TypeCompleted, channel, "config_change"), f.root,
		map[string]any{"topic": "config_change", "metrics": map[string]any{"tokens_in": 0, "tokens_out": 0, "cost": cost, "duration_ms": 1}})
}

// reopen announces an attempt of the trace that reopens previous, as the
// requester's Integration Sidecar stamps it (architecture §3.3).
func (f *fixture) reopen(task, previous string, attempts int) {
	f.emit(bus.TypeAnnounced, channel, task, bus.SubjectAnnounced("config_change"), f.root,
		map[string]any{"topic": "config_change", "task_text": "again", "requester_identity": channel,
			"previous_attempt": previous, "current_attempts": attempts})
}

// The accumulated count of a trace is the cost of every terminal event and one
// reopen per reopened attempt, however many times the Task Broker re-announces
// it (architecture §3.15.1).
func TestBudgetAccumulates(t *testing.T) {
	f := newFixture(t, &backend{}, nil)
	f.start()
	budget, _ := f.registry()

	first, second := uuid.NewString(), uuid.NewString()
	f.spend(first, 0.5)
	f.awaitBudget(budget, contention.Budget{Cost: 0.5})
	f.reopen(second, first, 2)
	f.reopen(second, first, 2) // the Task Broker's re-announcement of the same attempt
	f.emit(bus.TypeFailed, store, second, bus.SubjectTerminal(bus.TypeFailed, channel, "config_change"), f.root,
		map[string]any{"topic": "config_change", "failure_reason": "wrong", "metrics": map[string]any{"tokens_in": 0, "tokens_out": 0, "cost": 0.25, "duration_ms": 1}})
	f.reopen(uuid.NewString(), second, 3)
	f.awaitBudget(budget, contention.Budget{Cost: 0.75, Reopens: 2})
}

// An event read again, as a redelivery brings it, does not count twice.
func TestBudgetRereadEvent(t *testing.T) {
	f := newFixture(t, &backend{}, nil)
	f.start()
	budget, _ := f.registry()

	e := f.spend(uuid.NewString(), 0.5)
	f.awaitBudget(budget, contention.Budget{Cost: 0.5})
	// The same event, stored again: the stream's deduplication does not stop it.
	payload, _ := json.Marshal(e)
	if _, err := f.js.Publish(f.Ctx, bus.SubjectTerminal(bus.TypeCompleted, channel, "config_change"), payload); err != nil {
		t.Fatal(err)
	}
	f.spend(uuid.NewString(), 0.25)
	f.awaitBudget(budget, contention.Budget{Cost: 0.75})
	time.Sleep(time.Second)
	f.awaitBudget(budget, contention.Budget{Cost: 0.75})
}

// A restart loads the live traces' budgets and counts the events stored while
// it was down before claiming the lease: what the registry holds beyond the
// role's own events, as another instance counted it during a rebalancing, is
// renewed and kept, and the events that follow add to it (architecture §3.15.7).
func TestBudgetRestart(t *testing.T) {
	f := newFixture(t, &backend{}, func(v globalconfig.Values) {
		testnet.Set(v, map[string]any{"coverage_lease_ttl": 1500})
	})
	stop := f.start()
	budget, cover := f.registry()
	f.opening()
	f.spend(uuid.NewString(), 0.5)
	f.awaitBudget(budget, contention.Budget{Cost: 0.5})
	stop()

	// The lease lapses with the role down.
	deadline := time.Now().Add(10 * time.Second)
	for {
		_, err := cover.Get(f.Ctx, contention.CoverageKey(contention.WholeRing))
		if errors.Is(err, jetstream.ErrKeyNotFound) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the lease did not lapse: %v", err)
		}
		time.Sleep(100 * time.Millisecond)
	}
	written, err := budget.Put(f.Ctx, contention.BudgetKey(f.trace), []byte(`{"cost":2,"reopens":1}`))
	if err != nil {
		t.Fatal(err)
	}
	f.spend(uuid.NewString(), 0.25) // stored while the role is down

	f.start()
	deadline = time.Now().Add(10 * time.Second)
	for {
		if _, err := cover.Get(f.Ctx, contention.CoverageKey(contention.WholeRing)); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the lease was not claimed")
		}
		time.Sleep(20 * time.Millisecond)
	}
	e, err := budget.Get(f.Ctx, contention.BudgetKey(f.trace))
	if err != nil {
		t.Fatal(err)
	}
	if e.Revision() <= written {
		t.Error("the lease was claimed before the trace's budget was renewed")
	}
	var have contention.Budget
	if err := json.Unmarshal(e.Value(), &have); err != nil || math.Abs(have.Cost-2.25) > 1e-9 || have.Reopens != 1 {
		t.Errorf("the lease was claimed with the budget at %s, want the event stored meanwhile counted", e.Value())
	}
	f.spend(uuid.NewString(), 0.5)
	f.awaitBudget(budget, contention.Budget{Cost: 2.75, Reopens: 1})
}

// A trace the role starts keeping adds to what the registry already holds for it.
func TestBudgetBase(t *testing.T) {
	f := newFixture(t, &backend{}, nil)
	budget, _ := f.registry()
	if _, err := budget.Put(f.Ctx, contention.BudgetKey(f.trace), []byte(`{"cost":1,"reopens":3}`)); err != nil {
		t.Fatal(err)
	}
	f.start()
	f.spend(uuid.NewString(), 0.5)
	f.awaitBudget(budget, contention.Budget{Cost: 1.5, Reopens: 3})
}

// The lease covers the whole ring, and each bucket lives what the Global
// Configuration says (implementation §1.2.10).
func TestCoverageLease(t *testing.T) {
	f := newFixture(t, &backend{}, func(v globalconfig.Values) {
		testnet.Set(v, map[string]any{"coverage_lease_ttl": 3000, "context_retention_grace": 600000})
	})
	f.start()
	budget, cover := f.registry()
	deadline := time.Now().Add(10 * time.Second)
	var e jetstream.KeyValueEntry
	for {
		var err error
		if e, err = cover.Get(f.Ctx, contention.CoverageKey(contention.WholeRing)); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("no lease")
		}
		time.Sleep(50 * time.Millisecond)
	}
	if e.Key() != "coverage.0000000000000000" {
		t.Errorf("lease key %s", e.Key())
	}
	var r contention.Range
	if err := json.Unmarshal(e.Value(), &r); err != nil || r != contention.WholeRing {
		t.Errorf("lease %s", e.Value())
	}
	if !r.Covers(f.trace) {
		t.Error("the lease does not cover the trace")
	}
	// Renewed at a third of coverage_lease_ttl: it outlives its own lifetime.
	time.Sleep(4 * time.Second)
	again, err := cover.Get(f.Ctx, contention.CoverageKey(contention.WholeRing))
	if err != nil || again.Revision() <= e.Revision() {
		t.Errorf("the lease was not renewed: %v", err)
	}
	for kv, want := range map[jetstream.KeyValue]time.Duration{cover: 3 * time.Second, budget: 10 * time.Minute} {
		deadline := time.Now().Add(10 * time.Second)
		for {
			st, err := kv.Status(f.Ctx)
			if err != nil {
				t.Fatal(err)
			}
			if st.TTL() == want {
				break
			}
			if time.Now().After(deadline) {
				t.Errorf("%s lives %v, want %v", st.Bucket(), st.TTL(), want)
				break
			}
			time.Sleep(100 * time.Millisecond)
		}
	}
}
