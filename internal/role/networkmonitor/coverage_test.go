package networkmonitor_test

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"zobik.org/zobik/internal/bus"
	"zobik.org/zobik/internal/contention"
)

const (
	topicOperator = "hitl_contact_operator"
	channel       = "UCHANNEL"
)

// leases is the contention bucket as the Tracing Collector writes it.
func (o *observer) leases() jetstream.KeyValue {
	o.T.Helper()
	kv, err := o.JetStream(o.Conn(bus.TracingCollectorScope.Role, nil)).KeyValue(o.Ctx, bus.BucketContention)
	if err != nil {
		o.T.Fatal(err)
	}
	return kv
}

func (o *observer) cover(kv jetstream.KeyValue) {
	o.T.Helper()
	value, _ := json.Marshal(contention.WholeRing)
	if _, err := kv.Put(o.Ctx, contention.CoverageKey(contention.WholeRing), value); err != nil {
		o.T.Fatal(err)
	}
}

// risk reads risk:coverage, or nil.
func (o *observer) risk() *contention.Risk {
	o.T.Helper()
	kv, err := o.Console.KeyValue(o.Ctx, bus.BucketContention)
	if err != nil {
		o.T.Fatal(err)
	}
	r, _, err := contention.ReadRisk(o.Ctx, kv)
	if err != nil {
		o.T.Fatal(err)
	}
	return r
}

// question waits for the next announcement on hitl_contact_operator.
func question(t *testing.T, ch chan *nats.Msg, within time.Duration) (*bus.Event, map[string]any) {
	t.Helper()
	select {
	case m := <-ch:
		var e bus.Event
		var d map[string]any
		json.Unmarshal(m.Data, &e)
		json.Unmarshal(e.Data, &d)
		return &e, d
	case <-time.After(within):
		return nil, nil
	}
}

func (o *observer) eventually(what string, within time.Duration, ok func() bool) {
	o.T.Helper()
	for deadline := time.Now().Add(within); !ok(); {
		if time.Now().After(deadline) {
			o.T.Fatal(what)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// A covered start asks nothing. The lease that expires opens a single question
// over the whole ring, with its notice on the partition; when the lease comes
// back, the key is deleted (architecture §3.15.7, implementation §1.2.8).
func TestCoverageLost(t *testing.T) {
	o := newObserverWith(t, map[string]any{"coverage_lease_ttl": 1500})
	kv := o.leases()
	o.cover(kv)
	asked := o.Tap(bus.SubjectAnnounced(topicOperator))
	notices := o.Tap(bus.SubjectNotice("network_risk"))

	if e, d := question(t, asked, 3*time.Second); e != nil {
		t.Fatalf("asked with the ring covered: %v", d)
	}
	if err := kv.Delete(o.Ctx, contention.CoverageKey(contention.WholeRing)); err != nil {
		t.Fatal(err)
	}
	e, d := question(t, asked, 5*time.Second)
	if e == nil {
		t.Fatal("no question")
	}
	details, _ := d["details"].(map[string]any)
	partitions, _ := details["partitions"].([]any)
	if d["kind"] != "budget_coverage_lost" || d["scope"] != "network" || d["outcome_if_silent"] != "wait" ||
		d["requester_identity"] != o.ID("network_monitor") || d["origin_audience"] != "operator" ||
		len(partitions) != 1 || partitions[0].(map[string]any)["from"] != contention.WholeRing.From ||
		partitions[0].(map[string]any)["to"] != contention.WholeRing.To ||
		details["partitions_total"] != 1.0 || details["policy_in_effect"] != "fail_closed" || details["oldest_lease_expiry"] != d["since"] {
		t.Errorf("the question %v", d)
	}
	if bus.TraceID(e.TraceParent) == "" {
		t.Errorf("the question carries no trace")
	}
	select {
	case m := <-notices:
		var n bus.Event
		var nd struct {
			Kind    string         `json:"kind"`
			Details map[string]any `json:"details"`
		}
		json.Unmarshal(m.Data, &n)
		json.Unmarshal(n.Data, &nd)
		if n.Subject != contention.CoverageKey(contention.WholeRing) || n.TraceParent != "" || nd.Kind != "budget_coverage_lost" || nd.Details["task_id"] != e.Subject {
			t.Errorf("the notice %s %+v", n.Subject, nd)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("no notice")
	}
	o.eventually("risk:coverage does not hold the question", 3*time.Second, func() bool {
		r := o.risk()
		return r != nil && r.TaskID == e.Subject && r.Announced
	})
	if e, d := question(t, asked, 3*time.Second); e != nil {
		t.Fatalf("asked again: %v", d)
	}
	// An instance that restarts finds the question in the key.
	o.stop()
	o.start()
	if e, d := question(t, asked, 3*time.Second); e != nil {
		t.Fatalf("asked again after a restart: %v", d)
	}

	o.cover(kv)
	o.eventually("risk:coverage outlived the coverage", 5*time.Second, func() bool { return o.risk() == nil })
}

// A ring never covered is asked about once it stays uncovered for
// coverage_lease_ttl; its evidence counts the re-announcements of a trace in
// the partition and not its first announcement (implementation §1.2.8).
func TestCoverageNeverCovered(t *testing.T) {
	o := newObserverWith(t, map[string]any{"coverage_lease_ttl": 3000})
	asked := o.Tap(bus.SubjectAnnounced(topicOperator))
	time.Sleep(1500 * time.Millisecond)
	trace := newTrace()
	task := o.announce(requester, topic, trace, "")
	o.publish(bus.SubjectAnnounced(topic), bus.TypeAnnounced, "UBROKER", task, trace,
		map[string]any{"topic": topic, "requester_identity": requester, "task_text": "translate this"})

	e, d := question(t, asked, 6*time.Second)
	if e == nil {
		t.Fatal("no question")
	}
	if evidence, _ := d["evidence"].(map[string]any); evidence["reannouncements"] != 1.0 {
		t.Errorf("the evidence %v", d["evidence"])
	}
}

// The answer comes from the channel the question was awarded to; another's is
// discarded. run_uncontained is stamped in the key, the root closes and the
// partition is not asked about again (architecture §3.15.7).
func TestCoverageAnswer(t *testing.T) {
	o := newObserverWith(t, map[string]any{"coverage_lease_ttl": 1000})
	nm := o.ID("network_monitor")
	asked := o.Tap(bus.SubjectAnnounced(topicOperator))
	roots := o.Tap(bus.SubjectTerminal(bus.TypeCompleted, nm, topicOperator))
	e, _ := question(t, asked, 5*time.Second)
	if e == nil {
		t.Fatal("no question")
	}
	trace := bus.TraceID(e.TraceParent)
	answer := func(from string) {
		o.publish(bus.SubjectTerminal(bus.TypeCompleted, nm, topicOperator), bus.TypeCompleted, from, e.Subject, trace,
			map[string]any{"topic": topicOperator, "decision": "run_uncontained", "metrics": someMetrics(0, 10)})
	}
	o.assign(channel, topicOperator, e.Subject, trace, nm, 0)
	answer("UOTHER")
	time.Sleep(time.Second)
	if r := o.risk(); r == nil || r.Decision != "" {
		t.Fatalf("an answer from outside the award was applied: %+v", r)
	}
	answer(channel)
	o.eventually("the decision was not stamped", 5*time.Second, func() bool {
		r := o.risk()
		return r != nil && r.Decision == "run_uncontained"
	})
	waitRoot(t, roots, trace)
	if e, d := question(t, asked, 2*time.Second); e != nil {
		t.Fatalf("asked again: %v", d)
	}
}

// A round without an answer opens the next attempt from the same root; a
// vacant round after the first opens the final one, and its silence is wait
// (architecture §3.5.2, §3.15.7).
func TestCoverageSilence(t *testing.T) {
	o := newObserverWith(t, map[string]any{"coverage_lease_ttl": 1000})
	nm := o.ID("network_monitor")
	asked := o.Tap(bus.SubjectAnnounced(topicOperator))
	roots := o.Tap(bus.SubjectTerminal(bus.TypeCompleted, nm, topicOperator))
	notices := o.Tap(bus.SubjectNotice("network_risk"))
	e, _ := question(t, asked, 5*time.Second)
	if e == nil {
		t.Fatal("no question")
	}
	trace := bus.TraceID(e.TraceParent)
	fail := func(source, task string, vacant bool) {
		data := map[string]any{"topic": topicOperator, "failure_reason": "nobody answered", "metrics": someMetrics(0, 10)}
		if vacant {
			data["vacant"] = true
		}
		o.publish(bus.SubjectTerminal(bus.TypeFailed, nm, topicOperator), bus.TypeFailed, source, task, trace, data)
	}
	// A failure from neither the award nor the Spawner is discarded, and so
	// is the Spawner's once a channel holds the award (implementation §6, The
	// root and the split Operator Channel).
	fail("UOTHER", e.Subject, true)
	o.assign(channel, topicOperator, e.Subject, trace, nm, 0)
	fail(o.ID("spawner"), e.Subject, true)
	if next, _ := question(t, asked, 2*time.Second); next != nil {
		t.Fatal("a forged failure opened the next attempt")
	}
	// Only the Spawner's vacant mark ends the ordinary rounds.
	previous := e.Subject
	for round, step := range []struct {
		awarded, vacant, final bool
	}{{true, false, false}, {true, true, false}, {false, true, true}} {
		source := o.ID("spawner")
		if step.awarded {
			if round > 0 {
				o.assign(channel, topicOperator, previous, trace, nm, 0)
			}
			source = channel
		}
		fail(source, previous, step.vacant)
		next, d := question(t, asked, 5*time.Second)
		if next == nil {
			t.Fatalf("no attempt after round %d", round+1)
		}
		if bus.TraceID(next.TraceParent) != trace || d["previous_attempt"] != previous || d["current_attempts"] != float64(round+2) ||
			(d["final_round"] == true) != step.final {
			t.Errorf("the attempt after round %d %v", round+1, d)
		}
		previous = next.Subject
	}
	fail(o.ID("spawner"), previous, false)
	o.eventually("the silence was not stamped", 5*time.Second, func() bool {
		r := o.risk()
		return r != nil && r.Decision == "wait"
	})
	waitRoot(t, roots, trace)
	// The silence is broadcast (architecture §3.15.7).
	for deadline := time.After(5 * time.Second); ; {
		select {
		case m := <-notices:
			var n struct {
				Data struct {
					Details map[string]any `json:"details"`
				} `json:"data"`
			}
			json.Unmarshal(m.Data, &n)
			if n.Data.Details["outcome"] == "wait" && n.Data.Details["task_id"] == previous {
				return
			}
		case <-deadline:
			t.Fatal("the silence was not broadcast")
		}
	}
}

func waitRoot(t *testing.T, roots chan *nats.Msg, trace string) {
	t.Helper()
	for deadline := time.After(5 * time.Second); ; {
		select {
		case m := <-roots:
			var r bus.Event
			json.Unmarshal(m.Data, &r)
			if r.Subject == trace {
				return
			}
		case <-deadline:
			t.Fatal("the question's root did not close")
		}
	}
}

// An attempt aborted is no answer: like the silence, it is wait, and the root
// closes (implementation §1.2.8).
func TestCoverageAborted(t *testing.T) {
	o := newObserverWith(t, map[string]any{"coverage_lease_ttl": 1000})
	nm := o.ID("network_monitor")
	asked := o.Tap(bus.SubjectAnnounced(topicOperator))
	roots := o.Tap(bus.SubjectTerminal(bus.TypeCompleted, nm, topicOperator))
	e, _ := question(t, asked, 5*time.Second)
	if e == nil {
		t.Fatal("no question")
	}
	trace := bus.TraceID(e.TraceParent)
	o.publish(bus.SubjectTerminal(bus.TypeAborted, nm, topicOperator), bus.TypeAborted, "UCOLLECTOR", e.Subject, trace,
		map[string]any{"topic": topicOperator, "disposition": "abandoned"})
	o.eventually("the abort was not stamped as wait", 5*time.Second, func() bool {
		r := o.risk()
		return r != nil && r.Decision == "wait"
	})
	waitRoot(t, roots, trace)
}
