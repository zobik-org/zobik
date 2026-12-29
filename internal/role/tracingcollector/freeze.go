package tracingcollector

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go/jetstream"

	"zobik.org/zobik/internal/bus"
	"zobik.org/zobik/internal/contention"
	"zobik.org/zobik/internal/globalconfig"
	"zobik.org/zobik/internal/signing"
)

// The query the role opens on a crossed budget and its notice (architecture
// §3.15.2, §3.15.6).
const (
	topicOperator      = signing.HITLPrefix + "operator"
	topicTraceRisk     = "trace_risk"
	kindBudgetExceeded = "budget_exceeded"
	decisionContinue   = "continue"
	decisionPartial    = "accept_partial"
	decisionAbandon    = "abandon"
)

var budgetOptions = []string{decisionContinue, decisionPartial, decisionAbandon}

// The dispositions of the task.aborted that closes the entry subtask
// (architecture §3.15.6).
var dispositions = map[string]string{decisionPartial: "partial_accepted", decisionAbandon: "abandoned"}

// The values of threshold_crossed.
const (
	crossedCost    = "cost"
	crossedReopens = "reopens"
	crossedBoth    = "both"
)

// thresholds are the budget parameters a trace pinned (architecture §2.3,
// §3.15.1, §3.15.6).
type thresholds struct {
	cost, extensionCost       float64
	reopens, extensionReopens int64
}

// pinned caches the thresholds by config_version: a version does not change.
type pinned struct {
	mu sync.Mutex
	by map[string]thresholds
}

func (c *collector) thresholds(ctx context.Context, version string) (thresholds, error) {
	c.pinned.mu.Lock()
	th, ok := c.pinned.by[version]
	c.pinned.mu.Unlock()
	if ok {
		return th, nil
	}
	rec, err := globalconfig.Version(ctx, c.js, version)
	if err != nil {
		return th, err
	}
	for key, dst := range map[string]any{
		"trace_budget_cost": &th.cost, "trace_budget_reopens": &th.reopens,
		"trace_budget_extension_cost": &th.extensionCost, "trace_budget_extension_reopens": &th.extensionReopens,
	} {
		if err := json.Unmarshal(rec.Values[key], dst); err != nil {
			return th, fmt.Errorf("%s of %s: %w", key, version, err)
		}
	}
	c.pinned.mu.Lock()
	c.pinned.by[version] = th
	c.pinned.mu.Unlock()
	return th, nil
}

// view is what the containment reads of a trace: its root, the entry
// subtask's lineage and the accumulated count by topic (architecture §3.5.1,
// §3.15.6).
type view struct {
	traceID, root, version, audience, workspace string
	// entry is the entry subtask's first announcement, and current its last
	// attempt's; closed, whether that attempt has its terminal event.
	entry, current *fact
	closed         bool
	rootClosed     bool
	// released is the entry's attempt the trace was released on, if it was.
	released string
	byTopic  []topicCount
	base     contention.Budget
	// assignees are the identities each task was last awarded to.
	assignees map[string]string
}

// topicCount is one row of the breakdown by topic (architecture §3.15.6).
type topicCount struct {
	Topic   string  `json:"topic"`
	Cost    float64 `json:"cost"`
	Reopens int64   `json:"reopens"`
}

// view reads the trace. The entry subtask is the first announcement that hangs
// from the root and is not the role's own; a reopen of it names its previous
// attempt (architecture §3.3).
func (t *trace) view(self string) *view {
	v := &view{traceID: t.ID, rootClosed: t.rootClosed(), released: t.Released, base: t.Base, assignees: map[string]string{}}
	for _, s := range t.spans() {
		if s.Root {
			v.root = s.ID
			if s.Announcement != nil {
				v.version = s.Announcement.ConfigVersion
			}
		}
	}
	facts := make([]*fact, len(t.Facts))
	for i := range t.Facts {
		facts[i] = &t.Facts[i]
	}
	sort.SliceStable(facts, func(i, j int) bool { return facts[i].Stored.Before(facts[j].Stored) })
	topics := map[string]*topicCount{}
	row := func(f *fact) *topicCount {
		name := ""
		if f.Data.Topic != nil {
			name = *f.Data.Topic
		}
		if topics[name] == nil {
			topics[name] = &topicCount{Topic: name}
		}
		return topics[name]
	}
	reopened := map[string]bool{}
	terminal := map[string]bool{}
	for _, f := range facts {
		switch {
		case f.Type == bus.TypeAssigned:
			v.assignees[f.Task] = f.Node
		case outcomes[f.Type] != "":
			terminal[f.Task] = true
			if f.Data.Metrics != nil && f.Data.Metrics.Cost != 0 {
				row(f).Cost += f.Data.Metrics.Cost
			}
		case f.Type == bus.TypeAnnounced && f.Data.PreviousAttempt != nil && !reopened[f.Task]:
			reopened[f.Task] = true
			row(f).Reopens++
		}
		if f.Type != bus.TypeAnnounced || v.root == "" || f.Parent != v.root || f.Task == t.ID {
			continue
		}
		switch {
		case v.entry == nil && f.Source != self:
			v.entry, v.current = f, f
		case v.current != nil && f.Data.PreviousAttempt != nil && *f.Data.PreviousAttempt == v.current.Task:
			v.current = f
		}
	}
	if v.current != nil {
		v.closed = terminal[v.current.Task]
	}
	if v.entry != nil {
		if a := v.entry.Data.OriginAudience; a != nil {
			v.audience = *a
		}
		if w := v.entry.Data.Workspace; w != nil {
			v.workspace = *w
		}
	}
	for _, r := range topics {
		v.byTopic = append(v.byTopic, *r)
	}
	sort.Slice(v.byTopic, func(i, j int) bool { return v.byTopic[i].Topic < v.byTopic[j].Topic })
	return v
}

func (c *collector) viewOf(traceID string) *view {
	c.mu.Lock()
	defer c.mu.Unlock()
	t := c.traces[traceID]
	if t == nil {
		return nil
	}
	return t.view(c.id)
}

// eventID derives the id of an event the role publishes for a query attempt,
// so publishing it again after a failure is deduplicated by the stream.
func eventID(taskID, what string) string {
	return uuid.NewSHA1(uuid.NameSpaceURL, []byte("zobik:tracing_collector:"+what+":"+taskID)).String()
}

// contain is the containment's share of an event: the answer to an open
// question, or a fact that moved the accumulated count past the limit
// (architecture §3.15.2, §3.15.6).
func (c *collector) contain(ctx context.Context, traceID string, f fact, e *bus.Event, subject string, held contention.Budget, counted bool) error {
	ctx, cancel := context.WithTimeout(ctx, opTimeout)
	defer cancel()
	tokens := strings.Split(subject, ".")
	if (f.Type == bus.TypeCompleted || f.Type == bus.TypeFailed) && len(tokens) == 4 && tokens[2] == c.id && tokens[3] == topicOperator {
		return c.applyAnswer(ctx, traceID, f, e)
	}
	if counted {
		return c.check(ctx, traceID, held)
	}
	return nil
}

// limits are the limits the trace is held to: budget_limit:<TraceID> if a
// continue wrote it, and the pinned thresholds otherwise (architecture §3.15.2).
func (c *collector) limits(ctx context.Context, traceID string, th thresholds) (contention.Limit, uint64, bool, error) {
	l, rev, err := contention.ReadLimit(ctx, c.budgets.kv, traceID)
	if err != nil {
		return contention.Limit{}, 0, false, err
	}
	if l == nil {
		return contention.Limit{Cost: th.cost, Reopens: th.reopens}, 0, false, nil
	}
	return *l, rev, true, nil
}

// crossed says which limit the accumulated count went past, or "".
func crossed(held contention.Budget, l contention.Limit) string {
	cost, reopens := held.Cost-l.Cost >= costEpsilon, held.Reopens > l.Reopens
	switch {
	case cost && reopens:
		return crossedBoth
	case cost:
		return crossedCost
	case reopens:
		return crossedReopens
	}
	return ""
}

// usable says whether the role holds enough of the trace to ask about it and
// apply the answer: its root, its pinned version and its entry subtask.
func (v *view) usable() bool {
	return v != nil && v.root != "" && v.version != "" && v.entry != nil
}

// check freezes the trace if its accumulated count crossed its limit: the
// mark with the TaskID of the query, the query and the notice, in that order
// (architecture §3.15.2). A trace already frozen holds its question; one whose
// root closed, or that the role released on the entry's last attempt, is not
// frozen again.
func (c *collector) check(ctx context.Context, traceID string, held contention.Budget) error {
	v := c.viewOf(traceID)
	if !v.usable() || v.rootClosed || v.released != "" && v.released == v.current.Task {
		return nil
	}
	th, err := c.thresholds(ctx, v.version)
	if err != nil {
		return err
	}
	l, _, _, err := c.limits(ctx, traceID, th)
	if err != nil {
		return err
	}
	which := crossed(held, l)
	if which == "" {
		return nil
	}
	fz := contention.Freeze{TaskID: uuid.NewString(), ThresholdCrossed: which, Since: time.Now().UTC(), Attempts: 1}
	value, _ := json.Marshal(fz)
	rev, err := c.contention.Create(ctx, contention.FreezeKey(traceID), value)
	if errors.Is(err, jetstream.ErrKeyExists) {
		// Frozen already: the question is open, and announced unless the
		// write that froze it was cut short.
		return c.resume(ctx, traceID)
	}
	if err != nil {
		return err
	}
	log.Printf("tracing_collector: %s crossed its %s limit: frozen, asking the operator in %s", traceID, which, fz.TaskID)
	return c.ask(ctx, traceID, fz, rev)
}

// resume announces the open question of a frozen trace if its write was not
// followed by its announcement.
func (c *collector) resume(ctx context.Context, traceID string) error {
	fz, rev, err := contention.ReadFreeze(ctx, c.contention, traceID)
	if err != nil || fz == nil || fz.Announced {
		return err
	}
	return c.ask(ctx, traceID, *fz, rev)
}

// ask announces the attempt the freeze names on hitl_contact_operator, from the
// trace's root, and on its first attempt broadcasts the notice on trace_risk;
// then it records in the key that the attempt went out (architecture §3.15.2).
func (c *collector) ask(ctx context.Context, traceID string, fz contention.Freeze, rev uint64) error {
	v := c.viewOf(traceID)
	if !v.usable() {
		return fmt.Errorf("the trace %s is not held", traceID)
	}
	th, err := c.thresholds(ctx, v.version)
	if err != nil {
		return err
	}
	l, _, _, err := c.limits(ctx, traceID, th)
	if err != nil {
		return err
	}
	held, _, err := contention.ReadBudget(ctx, c.budgets.kv, traceID)
	if err != nil {
		return err
	}
	if held == nil {
		held = &contention.Budget{}
	}
	details := map[string]any{
		"cost": held.Cost, "reopens": held.Reopens,
		"threshold_crossed": fz.ThresholdCrossed, "extensions_granted": l.ExtensionsGranted,
	}
	evidence := map[string]any{
		"trace_id": traceID, "task_id": v.current.Task,
		"limit_cost": l.Cost, "limit_reopens": l.Reopens, "by_topic": v.byTopic,
	}
	if v.byTopic == nil {
		evidence["by_topic"] = []topicCount{}
	}
	if v.entry.Data.TaskText != nil {
		evidence["task_text"] = *v.entry.Data.TaskText
	}
	if v.base != (contention.Budget{}) {
		evidence["unattributed"] = v.base
	}
	data := map[string]any{
		"topic": topicOperator, "requester_identity": c.id,
		"kind": kindBudgetExceeded, "scope": "trace", "since": fz.Since.Format(time.RFC3339Nano),
		"options": budgetOptions, "outcome_if_silent": decisionAbandon,
		"evidence": evidence, "details": details,
		"current_attempts": fz.Attempts,
	}
	if fz.PreviousAttempt != "" {
		data["previous_attempt"] = fz.PreviousAttempt
	}
	if fz.FinalRound {
		data["final_round"] = true
	}
	if v.audience != "" {
		data["origin_audience"] = v.audience
	}
	if v.workspace != "" {
		data["workspace"] = v.workspace
	}
	parent := "00-" + traceID + "-" + v.root + "-01"
	e, err := bus.NewEvent(bus.TypeAnnounced, c.id, fz.TaskID, data)
	if err != nil {
		return err
	}
	e.ID, e.TraceParent, e.ConfigVersion = eventID(fz.TaskID, "announce"), parent, v.version
	// The role validates what it assembles (implementation §10.2).
	if err := e.ValidateTopic(); err != nil {
		return err
	}
	if err := bus.Publish(ctx, c.js, bus.SubjectAnnounced(topicOperator), e); err != nil {
		return err
	}
	if fz.Attempts == 1 {
		details["task_id"] = fz.TaskID
		n, err := bus.NewEvent(bus.TypeNotice, c.id, traceID, map[string]any{"topic": topicTraceRisk, "details": details})
		if err != nil {
			return err
		}
		n.ID, n.TraceParent, n.ConfigVersion = eventID(fz.TaskID, "notice"), parent, v.version
		if err := n.ValidateTopic(); err != nil {
			return err
		}
		if err := bus.Publish(ctx, c.js, bus.SubjectNotice(topicTraceRisk), n); err != nil {
			return err
		}
	}
	fz.Announced = true
	value, _ := json.Marshal(fz)
	if _, err := c.contention.Update(ctx, contention.FreezeKey(traceID), value, rev); err != nil && !errors.Is(err, jetstream.ErrKeyExists) {
		return err
	}
	// A renewal that came first left the key as it was: the next renewal finds
	// it not announced and announces it again, which the stream deduplicates
	// and the Task Broker takes as the same task.
	return nil
}

// errAwaitAward is a close of the query from an identity that is not the
// Spawner, for an attempt whose award the role has not kept yet: it is
// redelivered for the award to come first, up to awardDeliveries times, about
// a minute (implementation §6, The root and the split Operator Channel).
var errAwaitAward = errors.New("the award of the attempt is not kept yet")

const awardDeliveries = 60

// awardOf is the identity the role keeps as the award of the attempt task, or
// empty.
func (c *collector) awardOf(traceID, task string) string {
	if v := c.viewOf(traceID); v != nil {
		return v.assignees[task]
	}
	return ""
}

// applyAnswer applies what came back for the open question of the trace: an answer
// to another attempt is discarded; a round without an answer opens the next
// one, and once the final round closes, silence is abandon (architecture
// §3.5.2, §3.15.2, §3.15.6).
func (c *collector) applyAnswer(ctx context.Context, traceID string, f fact, e *bus.Event) error {
	fz, rev, err := contention.ReadFreeze(ctx, c.contention, traceID)
	if err != nil {
		return err
	}
	if fz == nil || fz.TaskID != f.Task {
		return nil
	}
	// An answer the role cannot apply is let go: unrenewed, the mark expires
	// with its question (architecture §3.15.3).
	if !c.viewOf(traceID).usable() {
		log.Printf("tracing_collector: the answer %s of %s finds the trace not held: left to expire", f.Task, traceID)
		return nil
	}
	switch f.Type {
	case bus.TypeCompleted:
		// Only the awarded channel answers (implementation §6, The root and
		// the split Operator Channel).
		switch a := c.awardOf(traceID, f.Task); {
		case a == "":
			return errAwaitAward
		case a != f.Source:
			log.Printf("tracing_collector: %s on %s comes from %s, which holds no award of it: discarded", f.Type, f.Task, f.Source)
			return nil
		}
		var d struct {
			Decision string `json:"decision"`
		}
		_ = json.Unmarshal(e.Data, &d) // a field of another type reads as absent
		decision := d.Decision
		// A decision outside the options is silence (architecture §3.5.2).
		if !slices.Contains(budgetOptions, decision) {
			decision = decisionAbandon
		}
		return c.decide(ctx, traceID, *fz, decision)
	case bus.TypeFailed:
		// The awarded channel closes a round it did not answer, and the
		// Spawner one no channel claimed (implementation §6, The root and the
		// split Operator Channel).
		// The Spawner's close follows a round with no proposal, also one
		// whose award lapsed and was announced again.
		switch a := c.awardOf(traceID, f.Task); {
		case c.isSpawner(f.Source) || a == f.Source:
		case a == "":
			return errAwaitAward
		default:
			log.Printf("tracing_collector: %s on %s comes from %s, which holds no award of it: discarded", f.Type, f.Task, f.Source)
			return nil
		}
		if fz.FinalRound {
			log.Printf("tracing_collector: the query %s of %s closed its final round without an answer: abandon", f.Task, traceID)
			return c.decide(ctx, traceID, *fz, decisionAbandon)
		}
		var d struct {
			Vacant bool `json:"vacant"`
		}
		_ = json.Unmarshal(e.Data, &d) // a field of another type reads as absent
		next := contention.Freeze{
			TaskID: eventID(f.Task, "reopen"), ThresholdCrossed: fz.ThresholdCrossed, Since: fz.Since,
			Attempts: fz.Attempts + 1, PreviousAttempt: f.Task,
			// The Spawner's close of a vacant round after round 1 ends the
			// ordinary rounds (architecture §3.5.2, §3.13.2).
			FinalRound: d.Vacant && c.isSpawner(f.Source) && fz.Attempts > 1,
		}
		value, _ := json.Marshal(next)
		rev, err = c.contention.Update(ctx, contention.FreezeKey(traceID), value, rev)
		if err != nil {
			return err
		}
		return c.ask(ctx, traceID, next, rev)
	}
	return nil
}

// decide applies the human decision and only then removes the mark: continue
// raises the limit that was crossed; accept_partial and abandon abort the entry
// subtask if it is still open and release the trace (architecture §3.15.3,
// §3.15.6).
func (c *collector) decide(ctx context.Context, traceID string, fz contention.Freeze, decision string) error {
	v := c.viewOf(traceID)
	if !v.usable() {
		return fmt.Errorf("the trace %s is not held", traceID)
	}
	if decision == decisionContinue {
		if err := c.extend(ctx, traceID, v, fz); err != nil {
			return err
		}
	} else {
		if err := c.release(ctx, traceID, v, fz, decision); err != nil {
			return err
		}
	}
	if err := c.contention.Delete(ctx, contention.FreezeKey(traceID)); err != nil {
		return err
	}
	log.Printf("tracing_collector: %s: %s, unfrozen", traceID, decision)
	return nil
}

// extend writes budget_limit:<TraceID> with the accumulated count plus the
// extension in the dimension that crossed, and increments extensions_granted
// (architecture §3.15.6). The same answer applied again writes nothing.
func (c *collector) extend(ctx context.Context, traceID string, v *view, fz contention.Freeze) error {
	th, err := c.thresholds(ctx, v.version)
	if err != nil {
		return err
	}
	l, rev, exists, err := c.limits(ctx, traceID, th)
	if err != nil || l.Decided == fz.TaskID {
		return err
	}
	held, _, err := contention.ReadBudget(ctx, c.budgets.kv, traceID)
	if err != nil {
		return err
	}
	if held == nil {
		held = &contention.Budget{}
	}
	next := l
	next.ExtensionsGranted++
	next.Decided = fz.TaskID
	// The dimension that crossed is extended, and so is one that crossed
	// while the trace waited: the query's own rounds count in it, and leaving
	// it over its limit would ask again what was just answered.
	now := crossed(*held, l)
	if fz.ThresholdCrossed != crossedReopens || now == crossedCost || now == crossedBoth {
		next.Cost = held.Cost + th.extensionCost
	}
	if fz.ThresholdCrossed != crossedCost || now == crossedReopens || now == crossedBoth {
		next.Reopens = held.Reopens + th.extensionReopens
	}
	value, _ := json.Marshal(next)
	if exists {
		_, err = c.budgets.kv.Update(ctx, contention.BudgetLimitKey(traceID), value, rev)
	} else {
		_, err = c.budgets.kv.Create(ctx, contention.BudgetLimitKey(traceID), value)
	}
	return err
}

// release closes the circuit with accept_partial or abandon: the task.aborted
// of the entry subtask, without having it assigned and addressed to its
// requester, if that subtask has not closed; a closed one has its outcome
// already, which its delivery carries. The trace is not frozen again
// (architecture §3.15.6).
func (c *collector) release(ctx context.Context, traceID string, v *view, fz contention.Freeze, decision string) error {
	c.mu.Lock()
	t := c.traces[traceID]
	var err error
	if t != nil && t.Released != v.current.Task {
		was := t.Released
		t.Released = v.current.Task
		if err = c.store.save(t); err != nil {
			t.Released = was
		}
	}
	c.mu.Unlock()
	if err != nil {
		return err
	}
	if v.current == nil || v.closed {
		return nil
	}
	held, _, err := contention.ReadBudget(ctx, c.budgets.kv, traceID)
	if err != nil {
		return err
	}
	if held == nil {
		held = &contention.Budget{}
	}
	topic := ""
	if v.current.Data.Topic != nil {
		topic = *v.current.Data.Topic
	}
	data := map[string]any{
		"topic": topic, "disposition": dispositions[decision],
		// The real cost of the whole trace travels with the close
		// (architecture §3.15.1); the event itself did no work.
		"accumulated": held,
		"metrics":     map[string]any{"tokens_in": 0, "tokens_out": 0, "cost": 0, "duration_ms": 0},
	}
	e, err := bus.NewEvent(bus.TypeAborted, c.id, v.current.Task, data)
	if err != nil {
		return err
	}
	e.ID, e.TraceParent, e.ConfigVersion = eventID(fz.TaskID, "abort"), "00-"+traceID+"-"+v.root+"-01", v.version
	return bus.Publish(ctx, c.js, bus.SubjectTerminal(bus.TypeAborted, v.current.Source, topic), e)
}

// renewFreezes rewrites unchanged the freeze of each frozen trace the lease
// covers and the role holds, so it lives coverage_lease_ttl past the last
// renewal, and announces the question of one whose write was cut short
// (architecture §3.15.2, §3.15.3). The mark of a trace the role does not hold
// is left to expire: nobody here could apply its answer. Each key has its own
// timeout, and a key that fails is logged and left for the next pass.
func (c *collector) renewFreezes(ctx context.Context) {
	lctx, cancel := context.WithTimeout(ctx, opTimeout)
	list, err := contention.Freezes(lctx, c.contention)
	cancel()
	if err != nil {
		log.Printf("tracing_collector: listing the freezes: %v", err)
		return
	}
	for _, f := range list {
		if f.TraceID == "" || !lease.Covers(f.TraceID) || !c.viewOf(f.TraceID).usable() {
			continue
		}
		kctx, cancel := context.WithTimeout(ctx, opTimeout)
		rev, err := c.contention.Update(kctx, contention.FreezeKey(f.TraceID), f.Value, f.Revision)
		var fz contention.Freeze
		switch {
		case errors.Is(err, jetstream.ErrKeyExists):
			// Written since it was listed: renewed by that write.
		case err != nil:
			log.Printf("tracing_collector: renewing the freeze of %s: %v", f.TraceID, err)
		case json.Unmarshal(f.Value, &fz) == nil && !fz.Announced:
			if err := c.ask(kctx, f.TraceID, fz, rev); err != nil {
				log.Printf("tracing_collector: announcing the question of %s: %v", f.TraceID, err)
			}
		}
		cancel()
	}
}
