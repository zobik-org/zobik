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
	fail := func(task string, vacant bool) {
		data := map[string]any{"topic": topicOperator, "failure_reason": "nobody answered", "metrics": someMetrics(0, 10)}
		if vacant {
			data["vacant"] = true
		}
		o.publish(bus.SubjectTerminal(bus.TypeFailed, nm, topicOperator), bus.TypeFailed, "USPAWNER", task, trace, data)
	}
	previous := e.Subject
	for round, vacant := range []bool{false, true} {
		fail(previous, vacant)
		next, d := question(t, asked, 5*time.Second)
		if next == nil {
			t.Fatalf("no attempt after round %d", round+1)
		}
		if bus.TraceID(next.TraceParent) != trace || d["previous_attempt"] != previous || d["current_attempts"] != float64(round+2) ||
			(d["final_round"] == true) != vacant {
			t.Errorf("the attempt after round %d %v", round+1, d)
		}
		previous = next.Subject
	}
	fail(previous, false)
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

// A stretch that grows over a partition the key does not name asks again,
// about all of them, neighbors joined, and the notices go out for the added
// part only
// (implementation §1.2.8).
func TestCoverageGrows(t *testing.T) {
	o := newObserverWith(t, map[string]any{"coverage_lease_ttl": 1500})
	kv := o.leases()
	a := contention.Range{From: "0000000000000000", To: "3fffffffffffffff"}
	b := contention.Range{From: "4000000000000000", To: "7fffffffffffffff"}
	c := contention.Range{From: "8000000000000000", To: "ffffffffffffffff"}
	for _, r := range []contention.Range{a, b, c} {
		value, _ := json.Marshal(r)
		if _, err := kv.Put(o.Ctx, contention.CoverageKey(r), value); err != nil {
			t.Fatal(err)
		}
	}
	asked := o.Tap(bus.SubjectAnnounced(topicOperator))
	notices := o.Tap(bus.SubjectNotice("network_risk"))
	time.Sleep(1500 * time.Millisecond)
	renew := func(stop chan struct{}, rs ...contention.Range) {
		for {
			select {
			case <-stop:
				return
			case <-time.After(300 * time.Millisecond):
				for _, r := range rs {
					value, _ := json.Marshal(r)
					kv.Put(o.Ctx, contention.CoverageKey(r), value)
				}
			}
		}
	}
	notified := func() []string {
		var out []string
		for deadline := time.After(2 * time.Second); ; {
			select {
			case m := <-notices:
				var n bus.Event
				json.Unmarshal(m.Data, &n)
				out = append(out, n.Subject)
			case <-deadline:
				return out
			}
		}
	}

	stopA := make(chan struct{})
	defer close(stopA)
	go renew(stopA, a)
	kv.Delete(o.Ctx, contention.CoverageKey(b))
	kv.Delete(o.Ctx, contention.CoverageKey(c))
	value, _ := json.Marshal(c)
	kv.Put(o.Ctx, contention.CoverageKey(c), value)
	stopC := make(chan struct{})
	go renew(stopC, c)
	e, d := question(t, asked, 5*time.Second)
	if e == nil {
		t.Fatal("no question")
	}
	if p := d["details"].(map[string]any)["partitions"].([]any); len(p) != 1 || p[0].(map[string]any)["from"] != b.From ||
		d["details"].(map[string]any)["partitions_total"] != 3.0 {
		t.Fatalf("the first question %v", d["details"])
	}
	if got := notified(); len(got) != 1 || got[0] != contention.CoverageKey(b) {
		t.Fatalf("the first notices %v", got)
	}

	close(stopC)
	kv.Delete(o.Ctx, contention.CoverageKey(c))
	e2, d2 := question(t, asked, 5*time.Second)
	if e2 == nil || e2.Subject == e.Subject {
		t.Fatal("no question about the partition added")
	}
	p := d2["details"].(map[string]any)["partitions"].([]any)
	// Neighbors read as one partition, which partitions_total counts once.
	if len(p) != 1 || p[0].(map[string]any)["from"] != b.From || p[0].(map[string]any)["to"] != c.To ||
		d2["details"].(map[string]any)["partitions_total"] != 2.0 {
		t.Errorf("the second question %v", d2["details"])
	}
	if got := notified(); len(got) != 1 || got[0] != contention.CoverageKey(c) {
		t.Errorf("the second notices %v", got)
	}
}

// With run_uncontained the operator is not interrupted again about the
// partitions it settled: a partition lost later is asked about alone
// (architecture §3.15.7).
func TestCoverageGrowsSettled(t *testing.T) {
	o := newObserverWith(t, map[string]any{"coverage_lease_ttl": 1500})
	kv := o.leases()
	a := contention.Range{From: "0000000000000000", To: "3fffffffffffffff"}
	b := contention.Range{From: "4000000000000000", To: "7fffffffffffffff"}
	c := contention.Range{From: "8000000000000000", To: "ffffffffffffffff"}
	for _, r := range []contention.Range{a, b, c} {
		value, _ := json.Marshal(r)
		if _, err := kv.Put(o.Ctx, contention.CoverageKey(r), value); err != nil {
			t.Fatal(err)
		}
	}
	asked := o.Tap(bus.SubjectAnnounced(topicOperator))
	notices := o.Tap(bus.SubjectNotice("network_risk"))
	time.Sleep(1500 * time.Millisecond)
	renew := func(stop chan struct{}, rs ...contention.Range) {
		for {
			select {
			case <-stop:
				return
			case <-time.After(300 * time.Millisecond):
				for _, r := range rs {
					value, _ := json.Marshal(r)
					kv.Put(o.Ctx, contention.CoverageKey(r), value)
				}
			}
		}
	}
	notified := func() []string {
		var out []string
		for deadline := time.After(2 * time.Second); ; {
			select {
			case m := <-notices:
				var n bus.Event
				json.Unmarshal(m.Data, &n)
				out = append(out, n.Subject)
			case <-deadline:
				return out
			}
		}
	}

	stopA := make(chan struct{})
	defer close(stopA)
	go renew(stopA, a)
	kv.Delete(o.Ctx, contention.CoverageKey(b))
	kv.Delete(o.Ctx, contention.CoverageKey(c))
	value, _ := json.Marshal(c)
	kv.Put(o.Ctx, contention.CoverageKey(c), value)
	stopC := make(chan struct{})
	go renew(stopC, c)
	e, d := question(t, asked, 5*time.Second)
	if e == nil {
		t.Fatal("no question")
	}
	if p := d["details"].(map[string]any)["partitions"].([]any); len(p) != 1 || p[0].(map[string]any)["from"] != b.From ||
		d["details"].(map[string]any)["partitions_total"] != 3.0 {
		t.Fatalf("the first question %v", d["details"])
	}
	if got := notified(); len(got) != 1 || got[0] != contention.CoverageKey(b) {
		t.Fatalf("the first notices %v", got)
	}

	nm := o.ID("network_monitor")
	trace := bus.TraceID(e.TraceParent)
	o.assign(channel, topicOperator, e.Subject, trace, nm, 0)
	o.publish(bus.SubjectTerminal(bus.TypeCompleted, nm, topicOperator), bus.TypeCompleted, channel, e.Subject, trace,
		map[string]any{"topic": topicOperator, "decision": "run_uncontained", "metrics": someMetrics(0, 10)})
	o.eventually("the decision was not stamped", 5*time.Second, func() bool {
		r := o.risk()
		return r != nil && r.Decision == "run_uncontained"
	})

	close(stopC)
	kv.Delete(o.Ctx, contention.CoverageKey(c))
	e2, d2 := question(t, asked, 5*time.Second)
	if e2 == nil || e2.Subject == e.Subject {
		t.Fatal("no question about the partition added")
	}
	if p := d2["details"].(map[string]any)["partitions"].([]any); len(p) != 1 || p[0].(map[string]any)["from"] != c.From {
		t.Errorf("the second question %v", d2["details"])
	}
	// Its since is that of the partition it asks about.
	first, _ := time.Parse(time.RFC3339Nano, d["details"].(map[string]any)["oldest_lease_expiry"].(string))
	second, _ := time.Parse(time.RFC3339Nano, d2["details"].(map[string]any)["oldest_lease_expiry"].(string))
	if !second.After(first) {
		t.Errorf("the second question's since %s is not after the first's %s", second, first)
	}
	if r := o.risk(); r == nil || len(r.Uncontained) != 1 || r.Uncontained[0] != b || r.Decision != "" {
		t.Errorf("the key %+v", r)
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

// An open question whose requester stopped renewing its key is asked again by
// whoever reads it, keeping apart the partitions settled with run_uncontained
// (implementation §1.2.8).
func TestCoverageTakeover(t *testing.T) {
	o := newObserverWith(t, map[string]any{"coverage_lease_ttl": 1500})
	asked := o.Tap(bus.SubjectAnnounced(topicOperator))
	e, _ := question(t, asked, 5*time.Second)
	if e == nil {
		t.Fatal("no question")
	}
	r := o.risk()
	if r == nil || len(r.Partitions) != 1 {
		t.Fatalf("the key %+v", r)
	}
	whole := r.Partitions[0]
	// Another instance's question, over a part of the ring settled before.
	settled := contention.Range{From: whole.From, To: "7fffffffffffffff"}
	other := contention.Risk{TaskID: "another", Requester: "UOTHER", Attempts: 1, Announced: true, Since: r.Since,
		Partitions: []contention.Range{{From: "8000000000000000", To: whole.To}}, Uncontained: []contention.Range{settled}}
	value, _ := json.Marshal(other)
	kv, err := o.JetStream(o.Conn(bus.NetworkMonitorScope.Role, nil)).KeyValue(o.Ctx, bus.BucketContention)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := kv.Put(o.Ctx, contention.RiskCoverageKey, value); err != nil {
		t.Fatal(err)
	}
	e2, d2 := question(t, asked, 5*time.Second)
	if e2 == nil || e2.Subject == e.Subject {
		t.Fatal("the question was not asked again")
	}
	if p := d2["details"].(map[string]any)["partitions"].([]any); len(p) != 1 || p[0].(map[string]any)["from"] != "8000000000000000" {
		t.Errorf("the question asked again %v", d2["details"])
	}
	o.eventually("the key was not taken over", 5*time.Second, func() bool {
		r := o.risk()
		return r != nil && r.Requester != "UOTHER" && len(r.Uncontained) == 1 && r.Uncontained[0] == settled
	})
}
