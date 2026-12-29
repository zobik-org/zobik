package tracingcollector_test

import (
	"encoding/json"
	"math"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"zobik.org/zobik/internal/bus"
	"zobik.org/zobik/internal/contention"
	"zobik.org/zobik/internal/globalconfig"
	"zobik.org/zobik/internal/testnet"
)

const operator = "UOPERATOR"

// budgetLimits leaves a trace two reopens and one unit of cost, and extends
// each by what continue grants.
func budgetLimits(v globalconfig.Values) {
	testnet.Set(v, map[string]any{
		"trace_budget_cost": 1, "trace_budget_reopens": 2,
		"trace_budget_extension_cost": 1, "trace_budget_extension_reopens": 3,
	})
}

// next reads the next event on ch, or fails.
func (f *fixture) next(ch chan *nats.Msg, what string) (*bus.Event, string) {
	f.T.Helper()
	select {
	case m := <-ch:
		var e bus.Event
		if err := json.Unmarshal(m.Data, &e); err != nil {
			f.T.Fatal(err)
		}
		return &e, m.Subject
	case <-time.After(15 * time.Second):
		f.T.Fatalf("no %s", what)
	}
	return nil, ""
}

// quiet fails if ch receives anything within a while.
func (f *fixture) quiet(ch chan *nats.Msg, what string) {
	f.T.Helper()
	select {
	case m := <-ch:
		f.T.Fatalf("unexpected %s on %s: %s", what, m.Subject, m.Data)
	case <-time.After(2 * time.Second):
	}
}

// freeze reads the trace's freeze mark, nil if absent.
func (f *fixture) freeze(kv jetstream.KeyValue) *contention.Freeze {
	f.T.Helper()
	fz, _, err := contention.ReadFreeze(f.Ctx, kv, f.trace)
	if err != nil {
		f.T.Fatal(err)
	}
	return fz
}

// awaitUnfrozen waits until the trace's freeze mark is gone.
func (f *fixture) awaitUnfrozen(kv jetstream.KeyValue) {
	f.T.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for f.freeze(kv) != nil {
		if time.Now().After(deadline) {
			f.T.Fatal("the trace is still frozen")
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// reopens reopens the entry subtask n times, each attempt on the last.
func (f *fixture) reopens(n int) {
	prev := f.entry
	for i := range n {
		task := uuid.NewString()
		f.reopen(task, prev, i+2)
		prev = task
	}
}

// query is the data of a budget_exceeded announcement.
type query struct {
	Topic           string `json:"topic"`
	Requester       string `json:"requester_identity"`
	Kind            string `json:"kind"`
	Scope           string `json:"scope"`
	Options         []string
	Silent          string `json:"outcome_if_silent"`
	CurrentAttempts int    `json:"current_attempts"`
	PreviousAttempt string `json:"previous_attempt"`
	FinalRound      bool   `json:"final_round"`
	Evidence        struct {
		TraceID      string  `json:"trace_id"`
		TaskID       string  `json:"task_id"`
		TaskText     string  `json:"task_text"`
		LimitCost    float64 `json:"limit_cost"`
		LimitReopens int64   `json:"limit_reopens"`
		ByTopic      []struct {
			Topic   string  `json:"topic"`
			Cost    float64 `json:"cost"`
			Reopens int64   `json:"reopens"`
		} `json:"by_topic"`
	} `json:"evidence"`
	Details struct {
		Cost              float64 `json:"cost"`
		Reopens           int64   `json:"reopens"`
		ThresholdCrossed  string  `json:"threshold_crossed"`
		ExtensionsGranted int     `json:"extensions_granted"`
	} `json:"details"`
}

func readQuery(t *testing.T, e *bus.Event) query {
	t.Helper()
	var q query
	if err := json.Unmarshal(e.Data, &q); err != nil {
		t.Fatal(err)
	}
	if err := e.ValidateTopic(); err != nil {
		t.Errorf("the query does not validate: %v", err)
	}
	return q
}

// answer awards the query to the operator's channel and closes it with
// decision, addressed to the Tracing Collector.
func (f *fixture) answer(task, decision string) {
	tc := f.ID("tracing_collector")
	f.emit(bus.TypeAssigned, broker, task, bus.SubjectAddressed(bus.TypeAssigned, operator), f.root,
		map[string]any{"topic": "hitl_contact_operator", "requester_identity": tc})
	f.emit(bus.TypeCompleted, operator, task, bus.SubjectTerminal(bus.TypeCompleted, tc, "hitl_contact_operator"), f.root,
		map[string]any{"topic": "hitl_contact_operator", "decision": decision, "metrics": metrics})
}

// unanswered closes a round of the query without an answer, vacant as the
// Spawner closes it or as the channel that held it.
func (f *fixture) unanswered(task string, vacant bool) {
	data := map[string]any{"topic": "hitl_contact_operator", "failure_code": "undelivered", "failure_reason": "nobody", "metrics": metrics}
	if vacant {
		data["vacant"] = true
	}
	f.emit(bus.TypeFailed, f.ID("spawner"), task, bus.SubjectTerminal(bus.TypeFailed, f.ID("tracing_collector"), "hitl_contact_operator"), f.root, data)
}

// A trace that crosses its reopens limit is frozen with the TaskID of the
// query, which goes from the root to the operator with the payload of
// architecture §3.15.6, and the notice on trace_risk follows.
func TestFreezeOnReopens(t *testing.T) {
	f := newFixture(t, &backend{}, budgetLimits)
	queries, notices := f.Tap(bus.SubjectAnnounced("hitl_contact_operator")), f.Tap(bus.SubjectNotice("trace_risk"))
	f.start()
	_, cover := f.registry()
	f.opening()
	f.reopens(2)
	f.quiet(queries, "query at the limit")
	f.reopens(1)

	e, _ := f.next(queries, "query")
	q := readQuery(t, e)
	fz := f.freeze(cover)
	if fz == nil || fz.TaskID != e.Subject || fz.ThresholdCrossed != "reopens" {
		t.Fatalf("freeze %+v, query %s", fz, e.Subject)
	}
	if bus.TraceID(e.TraceParent) != f.trace || e.TraceParent != "00-"+f.trace+"-"+f.root+"-01" || e.Source != f.ID("tracing_collector") {
		t.Errorf("query traceparent %s source %s", e.TraceParent, e.Source)
	}
	if q.Kind != "budget_exceeded" || q.Scope != "trace" || q.Silent != "abandon" || len(q.Options) != 3 ||
		q.Requester != f.ID("tracing_collector") || q.CurrentAttempts != 1 {
		t.Errorf("query %+v", q)
	}
	if q.Details.Reopens != 3 || q.Details.ThresholdCrossed != "reopens" || q.Evidence.LimitReopens != 2 ||
		q.Evidence.TaskText != "set auction_timeout" || q.Evidence.TraceID != f.trace ||
		len(q.Evidence.ByTopic) != 1 || q.Evidence.ByTopic[0].Topic != "config_change" || q.Evidence.ByTopic[0].Reopens != 3 {
		t.Errorf("query data %+v", q)
	}
	n, _ := f.next(notices, "notice")
	if n.Subject != f.trace || n.TraceParent != e.TraceParent {
		t.Errorf("notice %s %s", n.Subject, n.TraceParent)
	}
	if err := n.ValidateTopic(); err != nil {
		t.Errorf("the notice does not validate: %v", err)
	}
	// A frozen trace holds its question: more reopens do not ask again.
	f.reopens(1)
	f.quiet(queries, "second query")
}

// continue extends only the dimension that crossed, by the extension over the
// accumulated count, and only then removes the mark; an answer to another
// TaskID is discarded (architecture §3.15.2, §3.15.6).
func TestFreezeContinue(t *testing.T) {
	f := newFixture(t, &backend{}, budgetLimits)
	queries := f.Tap(bus.SubjectAnnounced("hitl_contact_operator"))
	f.start()
	budget, cover := f.registry()
	f.opening()
	f.spend(uuid.NewString(), 1.5)
	e, _ := f.next(queries, "query")
	if q := readQuery(t, e); q.Details.ThresholdCrossed != "cost" || q.Evidence.LimitCost != 1 {
		t.Fatalf("query %+v", q)
	}

	f.answer(uuid.NewString(), "continue")
	time.Sleep(time.Second)
	if fz := f.freeze(cover); fz == nil || fz.TaskID != e.Subject {
		t.Fatalf("an answer to another TaskID changed the freeze: %+v", fz)
	}

	f.answer(e.Subject, "continue")
	f.awaitUnfrozen(cover)
	l, _, err := contention.ReadLimit(f.Ctx, budget, f.trace)
	if err != nil || l == nil {
		t.Fatalf("limit %v %v", l, err)
	}
	if math.Abs(l.Cost-2.5) > 1e-9 || l.Reopens != 2 || l.ExtensionsGranted != 1 {
		t.Errorf("limit %+v, want cost 2.5, reopens 2 untouched, one extension", l)
	}

	// The next crossing asks again, against the extended limit.
	f.spend(uuid.NewString(), 0.5)
	f.quiet(queries, "query under the extended limit")
	f.spend(uuid.NewString(), 1)
	e, _ = f.next(queries, "second query")
	if q := readQuery(t, e); q.Details.ExtensionsGranted != 1 || math.Abs(q.Evidence.LimitCost-2.5) > 1e-9 {
		t.Errorf("second query %+v", q)
	}
}

// abandon aborts the open entry subtask, addressed to the channel that opened
// it, removes the mark and does not freeze the trace again (architecture §3.15.6).
func TestFreezeAbandon(t *testing.T) {
	f := newFixture(t, &backend{}, budgetLimits)
	queries, aborted := f.Tap(bus.SubjectAnnounced("hitl_contact_operator")), f.Tap("task.aborted.>")
	f.start()
	_, cover := f.registry()
	f.opening()
	f.spend(uuid.NewString(), 2)
	e, _ := f.next(queries, "query")
	f.answer(e.Subject, "accept_partial")

	a, subject := f.next(aborted, "task.aborted")
	var d struct {
		Disposition string            `json:"disposition"`
		Accumulated contention.Budget `json:"accumulated"`
	}
	_ = json.Unmarshal(a.Data, &d)
	if a.Subject != f.entry || subject != bus.SubjectTerminal(bus.TypeAborted, channel, "config_change") ||
		d.Disposition != "partial_accepted" || d.Accumulated.Cost != 2 {
		t.Errorf("abort %s on %s: %s", a.Subject, subject, a.Data)
	}
	f.awaitUnfrozen(cover)
	f.spend(uuid.NewString(), 5)
	f.quiet(queries, "query after the release")
}

// With the entry subtask closed there is nothing to abort: abandon removes the
// mark and emits nothing (architecture §3.15.6).
func TestFreezeAbandonClosedEntry(t *testing.T) {
	f := newFixture(t, &backend{}, budgetLimits)
	queries, aborted := f.Tap(bus.SubjectAnnounced("hitl_contact_operator")), f.Tap("task.aborted.>")
	f.start()
	_, cover := f.registry()
	f.opening()
	// The entry's own close crosses the limit.
	f.emit(bus.TypeCompleted, store, f.entry, bus.SubjectTerminal(bus.TypeCompleted, channel, "config_change"), f.root,
		map[string]any{"topic": "config_change", "metrics": map[string]any{"tokens_in": 0, "tokens_out": 0, "cost": 3, "duration_ms": 1}})
	e, _ := f.next(queries, "query")
	f.answer(e.Subject, "abandon")
	f.awaitUnfrozen(cover)
	f.quiet(aborted, "task.aborted")
	// A reopen of the entry after the release is new work: the budget holds it.
	f.reopen(uuid.NewString(), f.entry, 2)
	if e, _ := f.next(queries, "query on the reopened entry"); readQuery(t, e).Details.Cost != 3 {
		t.Errorf("query %s", e.Data)
	}
}

// continue also extends a dimension that crossed while the trace waited, as the
// query's own rounds make the reopens cross (architecture §3.15.6).
func TestFreezeContinueBoth(t *testing.T) {
	f := newFixture(t, &backend{}, budgetLimits)
	queries := f.Tap(bus.SubjectAnnounced("hitl_contact_operator"))
	f.start()
	budget, cover := f.registry()
	f.opening()
	f.reopens(2)
	f.spend(uuid.NewString(), 2)
	first, _ := f.next(queries, "query")
	if q := readQuery(t, first); q.Details.ThresholdCrossed != "cost" {
		t.Fatalf("query %+v", q)
	}
	f.unanswered(first.Subject, false)
	second, _ := f.next(queries, "round 2")
	f.answer(second.Subject, "continue")
	f.awaitUnfrozen(cover)
	l, _, err := contention.ReadLimit(f.Ctx, budget, f.trace)
	if err != nil || l == nil || math.Abs(l.Cost-3) > 1e-9 || l.Reopens != 6 {
		t.Errorf("limit %+v %v, want cost 3 and reopens 6", l, err)
	}
}

// A round without an answer opens the next one; a vacant round after round 1
// makes the next the final one, and the final round's failure is abandon
// (architecture §3.5.2, §3.15.6). Only the award or the Spawner fails a round.
func TestFreezeSilence(t *testing.T) {
	f := newFixture(t, &backend{}, budgetLimits)
	queries, aborted := f.Tap(bus.SubjectAnnounced("hitl_contact_operator")), f.Tap("task.aborted.>")
	f.start()
	_, cover := f.registry()
	f.opening()
	f.spend(uuid.NewString(), 2)
	first, _ := f.next(queries, "round 1")
	// A failure from neither the award nor the Spawner is discarded
	// (implementation §6, The root and the split Operator Channel).
	f.emit(bus.TypeFailed, other, first.Subject, bus.SubjectTerminal(bus.TypeFailed, f.ID("tracing_collector"), "hitl_contact_operator"), f.root,
		map[string]any{"topic": "hitl_contact_operator", "failure_code": "undelivered", "failure_reason": "forged", "vacant": true, "metrics": metrics})
	f.quiet(queries, "a round after a forged failure")
	f.unanswered(first.Subject, true)
	second, _ := f.next(queries, "round 2")
	if q := readQuery(t, second); q.CurrentAttempts != 2 || q.PreviousAttempt != first.Subject || q.FinalRound {
		t.Errorf("round 2 %+v", q)
	}
	if fz := f.freeze(cover); fz == nil || fz.TaskID != second.Subject {
		t.Errorf("the freeze names %+v, not round 2", fz)
	}
	// The late answer to round 1 is discarded.
	f.answer(first.Subject, "continue")
	f.unanswered(second.Subject, true)
	final, _ := f.next(queries, "final round")
	if q := readQuery(t, final); q.CurrentAttempts != 3 || !q.FinalRound {
		t.Errorf("final round %+v", q)
	}
	f.unanswered(final.Subject, false)
	a, _ := f.next(aborted, "task.aborted")
	var d struct {
		Disposition string `json:"disposition"`
	}
	_ = json.Unmarshal(a.Data, &d)
	if d.Disposition != "abandoned" {
		t.Errorf("abort %s", a.Data)
	}
	f.awaitUnfrozen(cover)
}

// The instance that takes the partition back finds the question open and does
// not ask again; the answer to it applies (architecture §3.15.2).
func TestFreezeRestart(t *testing.T) {
	f := newFixture(t, &backend{}, budgetLimits)
	queries := f.Tap(bus.SubjectAnnounced("hitl_contact_operator"))
	stop := f.start()
	_, cover := f.registry()
	f.opening()
	f.spend(uuid.NewString(), 2)
	e, _ := f.next(queries, "query")
	stop()
	f.start()
	f.spend(uuid.NewString(), 1)
	// A stop between the announcement and its record in the key announces the
	// same event again, which the stream deduplicates; a new question is a
	// failure.
	for done := time.After(3 * time.Second); ; {
		select {
		case m := <-queries:
			var again bus.Event
			if err := json.Unmarshal(m.Data, &again); err != nil || again.ID != e.ID {
				t.Fatalf("another query after the restart: %s", m.Data)
			}
			continue
		case <-done:
		}
		break
	}
	if fz := f.freeze(cover); fz == nil || fz.TaskID != e.Subject {
		t.Fatalf("freeze %+v after the restart", fz)
	}
	f.answer(e.Subject, "continue")
	f.awaitUnfrozen(cover)
}
