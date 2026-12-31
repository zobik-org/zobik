package spawner

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"

	"zobik.org/zobik/internal/bus"
	"zobik.org/zobik/internal/claim"
	"zobik.org/zobik/internal/globalconfig"
	"zobik.org/zobik/internal/role"
	"zobik.org/zobik/internal/role/catalog"
	"zobik.org/zobik/internal/signing"
)

// The memory_growth query (architecture §3.13.10, §3.15.7).
const (
	topicOperator    = signing.HITLPrefix + "operator"
	kindMemoryGrowth = "memory_growth"
	decisionRaise    = "raise"
	decisionRemove   = "remove"
)

var growthOptions = []string{decisionRaise, decisionRemove}

const (
	// growthCycle is how often the Spawner looks at the questions it has open:
	// what an event or a review leaves to do wakes it before.
	growthCycle = 5 * time.Second
	// growthCloseTries is how many deliveries, a second apart, a close waits
	// for the award it has to come from (implementation §6, The root and the
	// split Operator Channel).
	growthCloseTries = 60
)

// memoryGrowth is the reservation-raise key: the reservation a death asked
// for, above memory_auto_share of the capacity, and since when; task_id is the
// query's open attempt, and decision what closed it, the answer or the silence
// (architecture §3.13.10, §3.15.7). A key without a question and without a
// decision holds nothing, and the next death asks.
type memoryGrowth struct {
	MemoryRequired int64     `json:"memory_required"`
	Since          time.Time `json:"since"`
	TaskID         string    `json:"task_id,omitempty"`
	Decision       string    `json:"decision,omitempty"`
	// Question is the query while it is open or its decision is not applied.
	// The library does not carry it.
	Question *growthQuestion `json:"question,omitempty"`
}

// growthQuestion is what the Spawner needs to ask, to recognize the close and
// to apply it, also after a restart (implementation §1.2.4).
type growthQuestion struct {
	Root   claim.Root `json:"root"`
	NodeID string     `json:"node_id"`
	// Attempts, PreviousAttempt and FinalRound place the attempt in its
	// lineage (architecture §3.5.2).
	Attempts        int    `json:"attempts"`
	PreviousAttempt string `json:"previous_attempt,omitempty"`
	FinalRound      bool   `json:"final_round,omitempty"`
	// OpenedAt is when the attempt was written and, once Announced, when it
	// went out.
	OpenedAt  time.Time `json:"opened_at"`
	Announced bool      `json:"announced,omitempty"`
	// Assignee is the channel the Task Broker awarded the attempt to.
	Assignee string `json:"assignee,omitempty"`
	// Provisioned says the operator brought the entry back before its remove
	// was applied.
	Provisioned bool           `json:"provisioned,omitempty"`
	Evidence    map[string]any `json:"evidence"`
	Details     map[string]any `json:"details"`
}

// growthRecord is a reservation-raise key as it was read.
type growthRecord struct {
	memoryGrowth
	digest string
	rev    int64
}

func (s *spawner) readGrowth(ctx context.Context, cat Catalog, digest string) (*growthRecord, error) {
	r := growthRecord{digest: digest}
	rev, ok, err := cat.Record(ctx, s.o.Network, memoryGrowthPrefix+digest, &r.memoryGrowth)
	if err != nil || !ok {
		return nil, err
	}
	r.rev = rev
	return &r, nil
}

// writeGrowth writes the key over the revision it was read at, or only if
// absent.
func (s *spawner) writeGrowth(ctx context.Context, cat Catalog, r *growthRecord) error {
	return cat.PutRecord(ctx, s.o.Network, memoryGrowthPrefix+r.digest, r.memoryGrowth, catalog.Write{IfAbsent: r.rev == 0, IfMatch: r.rev})
}

func (s *spawner) deleteGrowth(ctx context.Context, cat Catalog, r *growthRecord) error {
	err := cat.DeleteRecord(ctx, s.o.Network, memoryGrowthPrefix+r.digest, r.rev)
	if errors.Is(err, catalog.ErrPrecondition) {
		return nil // another write came first: it is read on the next cycle
	}
	return err
}

// removedByGrowth reports whether the entry's reservation-raise key is stamped
// with remove (architecture §3.13.2, §3.13.10).
func (s *spawner) removedByGrowth(ctx context.Context, cat Catalog, digest string) (bool, error) {
	r, err := s.readGrowth(ctx, cat, digest)
	return r != nil && r.Decision == decisionRemove, err
}

// provisionedAgain deletes a key stamped with remove once the operator brought
// the entry back (architecture §3.13.10). One whose removal is not applied yet
// is deleted when it is.
func (s *spawner) provisionedAgain(ctx context.Context, cat Catalog, digest string) {
	r, err := s.readGrowth(ctx, cat, digest)
	if err == nil && r != nil && r.Decision == decisionRemove {
		if r.Question == nil {
			err = s.deleteGrowth(ctx, cat, r)
		} else {
			r.Question.Provisioned = true
			err = s.writeGrowth(ctx, cat, r)
		}
	}
	if err != nil {
		log.Printf("spawner: clearing the reservation-raise key of %s: %v", digest, err)
	}
}

// growthFacts are the decision's data and the evidence of a memory_growth
// (architecture §3.15.7).
type growthFacts struct {
	effective, target int64
	capacity, sidecar int64
	autoShare         float64
	operatorSlot      bool
}

// askGrowth writes the reservation-raise key with the question, over prev if
// it holds none; the key goes first, and the loop announces it (architecture
// §3.15.7).
func (s *spawner) askGrowth(ctx context.Context, cat Catalog, req reviewRequest, n Running, prev *growthRecord, f growthFacts) error {
	var signals struct {
		MemoryKills int      `json:"memory_kills"`
		UsageShare  *float64 `json:"usage_share"`
	}
	_ = json.Unmarshal(req.Signals, &signals) // a field of another type reads as absent
	evidence := map[string]any{"memory_kills": signals.MemoryKills, "topic_assignments": req.TopicAssignments}
	if signals.UsageShare != nil {
		evidence["usage_share"] = *signals.UsageShare
	}
	now := time.Now().UTC()
	r := &growthRecord{digest: n.ArtifactRef, memoryGrowth: memoryGrowth{
		MemoryRequired: f.target, Since: now, TaskID: uuid.NewString(),
		Question: &growthQuestion{
			Root: claim.OpenRoot(s.head.Load().ConfigVersion, topicOperator), NodeID: n.NodeID, Attempts: 1, OpenedAt: now,
			Evidence: evidence,
			Details: map[string]any{
				"topic": n.Topic, "artifact_ref": n.ArtifactRef, "node_id": n.NodeID,
				"memory_required": f.effective, "memory_requested": f.target, "sidecar_memory": f.sidecar,
				"fleet_capacity": f.capacity, "memory_auto_share": f.autoShare, "operator_slot": f.operatorSlot,
			},
		},
	}}
	if prev != nil {
		r.rev, r.Since = prev.rev, prev.Since
	}
	if err := s.writeGrowth(ctx, cat, r); err != nil {
		return err
	}
	s.wakeGrowth()
	return nil
}

func (s *spawner) wakeGrowth() {
	select {
	case s.growth <- struct{}{}:
	default:
	}
}

// serveGrowth carries the memory_growth questions forward from their keys: it
// announces the attempts that did not go out and applies the decisions.
func (s *spawner) serveGrowth(ctx context.Context, l *role.Loop) {
	t := time.NewTicker(growthCycle)
	defer t.Stop()
	for {
		l.Mark()
		if err := s.growthStep(ctx); err != nil && ctx.Err() == nil {
			log.Printf("spawner: the memory_growth queries: %v", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		case <-s.growth:
		}
	}
}

func (s *spawner) growthStep(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, actTimeout)
	defer cancel()
	cat, err := s.o.Catalog(ctx)
	if errors.Is(err, ErrNoCatalog) {
		return nil
	}
	if err != nil {
		return err
	}
	open, err := s.openGrowths(ctx, cat)
	if err != nil {
		return err
	}
	s.keepAsked(open)
	var errs []error
	for _, r := range open {
		lost := false
		if r.Decision == "" && r.Question.Announced {
			if lost, err = s.lostClose(ctx, r.Question); err != nil {
				errs = append(errs, fmt.Errorf("%s: %w", r.digest, err))
				continue
			}
		}
		switch {
		case r.Decision != "":
			err = s.applyGrowth(ctx, cat, r)
		case !r.Question.Announced:
			err = s.announceGrowth(ctx, cat, r)
		case lost:
			log.Printf("spawner: the memory_growth query %s did not close: asking again", r.TaskID)
			err = s.nextGrowth(ctx, cat, r, r.Question.FinalRound)
		default:
			continue
		}
		if err != nil && !errors.Is(err, catalog.ErrPrecondition) {
			errs = append(errs, fmt.Errorf("%s: %w", r.digest, err))
		}
	}
	return errors.Join(errs...)
}

// lostClose reports whether the attempt has been open for twice the
// hitl_response_window its trace pinned, which is the one its channel waits:
// its close is lost. What arrived while the role was down is still to be read,
// so the time counts from the start at the earliest (implementation §1.2.4).
func (s *spawner) lostClose(ctx context.Context, q *growthQuestion) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, opTimeout)
	defer cancel()
	rec, err := globalconfig.Version(ctx, s.js, q.Root.ConfigVersion)
	if err != nil {
		return false, err
	}
	from := q.OpenedAt
	if s.started.After(from) {
		from = s.started
	}
	return time.Since(from) > 2*rec.Duration("hitl_response_window"), nil
}

// keepAsked keeps the attempts of the open keys. Only the loop announces, and
// it reads the keys before, so an attempt that went out is among them.
func (s *spawner) keepAsked(open []*growthRecord) {
	asked := map[string]bool{}
	for _, r := range open {
		asked[r.TaskID] = true
	}
	s.mu.Lock()
	s.asked = asked
	s.mu.Unlock()
}

// mayBeAsked reports whether taskID can be an attempt of its own, which until
// the loop first reads the keys is any.
func (s *spawner) mayBeAsked(taskID string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.asked == nil || s.asked[taskID]
}

// openGrowths are the keys with a question open or a decision to apply.
func (s *spawner) openGrowths(ctx context.Context, cat Catalog) ([]*growthRecord, error) {
	records, err := cat.Records(ctx, memoryGrowthPrefix, s.o.Network)
	if err != nil {
		return nil, err
	}
	var out []*growthRecord
	for _, rec := range records {
		r := &growthRecord{digest: strings.TrimPrefix(rec.Key, memoryGrowthPrefix), rev: rec.Revision}
		if err := json.Unmarshal(rec.Value, &r.memoryGrowth); err != nil {
			log.Printf("spawner: reading %s: %v", rec.Key, err)
			continue
		}
		if r.Question != nil {
			out = append(out, r)
		}
	}
	return out, nil
}

// announceGrowth announces the attempt the key names on hitl_contact_operator,
// from the question's root, and the first one broadcasts its notice before
// (architecture §3.15.7). Their ids derive from the TaskID, so what is
// published again after a failure is deduplicated.
func (s *spawner) announceGrowth(ctx context.Context, cat Catalog, r *growthRecord) error {
	q := r.Question
	data := map[string]any{
		"topic": topicOperator, "requester_identity": s.rt.ID,
		"kind": kindMemoryGrowth, "scope": "entry", "since": r.Since.Format(time.RFC3339Nano),
		"options": growthOptions, "outcome_if_silent": decisionRemove,
		"evidence": q.Evidence, "details": q.Details, "current_attempts": q.Attempts,
	}
	if q.PreviousAttempt != "" {
		data["previous_attempt"] = q.PreviousAttempt
	}
	if q.FinalRound {
		data["final_round"] = true
	}
	for k, v := range q.Root.Inherited() {
		data[k] = v
	}
	e, err := bus.NewEvent(bus.TypeAnnounced, s.rt.ID, r.TaskID, data)
	if err != nil {
		return err
	}
	e.ID = eventID("announce", r.TaskID)
	q.Root.Announce(e)
	if err := e.ValidateTopic(); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, opTimeout)
	defer cancel()
	if q.Attempts == 1 {
		details := map[string]any{"task_id": r.TaskID}
		for k, v := range q.Details {
			details[k] = v
		}
		if err := s.notify(ctx, eventID("notice", r.TaskID), kindMemoryGrowth, memoryGrowthPrefix+r.digest, details); err != nil {
			return err
		}
	}
	if err := bus.Publish(ctx, s.js, bus.SubjectAnnounced(topicOperator), e); err != nil {
		return err
	}
	q.Announced, q.OpenedAt = true, time.Now().UTC()
	return s.writeGrowth(ctx, cat, r)
}

// nextGrowth replaces the attempt the key names with the one that reopens it.
func (s *spawner) nextGrowth(ctx context.Context, cat Catalog, r *growthRecord, final bool) error {
	q := r.Question
	q.PreviousAttempt, r.TaskID = r.TaskID, eventID("reopen", r.TaskID)
	q.Attempts++
	q.FinalRound, q.Assignee, q.Announced, q.OpenedAt = final, "", false, time.Now().UTC()
	if err := s.writeGrowth(ctx, cat, r); err != nil {
		return err
	}
	s.wakeGrowth()
	return nil
}

// growthOf is the key whose open attempt is taskID, nil if there is none. The
// queries of other requesters do not reach the Catalog.
func (s *spawner) growthOf(ctx context.Context, taskID string) (Catalog, *growthRecord, error) {
	if !s.mayBeAsked(taskID) {
		return nil, nil, nil
	}
	cat, err := s.o.Catalog(ctx)
	if errors.Is(err, ErrNoCatalog) {
		return nil, nil, nil
	}
	if err != nil {
		return nil, nil, err
	}
	open, err := s.openGrowths(ctx, cat)
	if err != nil {
		return nil, nil, err
	}
	i := slices.IndexFunc(open, func(r *growthRecord) bool { return r.TaskID == taskID && r.Decision == "" })
	if i < 0 {
		return cat, nil, nil
	}
	return cat, open[i], nil
}

// growthAssigned keeps the channel an attempt was awarded to: only it answers
// (implementation §6, The root and the split Operator Channel).
func (s *spawner) growthAssigned(ctx context.Context, taskID, assignee string) error {
	cat, r, err := s.growthOf(ctx, taskID)
	if err != nil || r == nil || r.Question.Assignee == assignee {
		return err
	}
	// An attempt with an award went out.
	r.Question.Assignee, r.Question.Announced = assignee, true
	return s.writeGrowth(ctx, cat, r)
}

// growthClosed reads the close of an attempt: the answer, or the silence of the
// final round, is stamped in the key, and any other round opens the next one
// (architecture §3.5.2, §3.15.7). delivery is which delivery of the close it is.
func (s *spawner) growthClosed(ctx context.Context, e *bus.Event, delivery uint64) error {
	cat, r, err := s.growthOf(ctx, e.Subject)
	if err != nil || r == nil {
		return err
	}
	q := r.Question
	var d struct {
		Decision string `json:"decision"`
		Vacant   bool   `json:"vacant"`
	}
	_ = json.Unmarshal(e.Data, &d) // a field of another type reads as absent
	// The awarded channel closes its round, and the Spawner one with no
	// proposal, also one whose award lapsed. Only the Tracing Collector can
	// publish a task.aborted (implementation §6).
	own := e.Type == bus.TypeFailed && e.Source == s.rt.ID
	if e.Type != bus.TypeAborted && !own && e.Source != q.Assignee {
		if q.Assignee == "" && delivery < growthCloseTries {
			return fmt.Errorf("%s of %s before its award", e.Type, e.Subject)
		}
		log.Printf("spawner: %s on %s comes from %s, neither its award nor the Spawner: discarded", e.Type, e.Subject, e.Source)
		return nil
	}
	if e.Type == bus.TypeFailed && !q.FinalRound {
		// The Spawner's close of a vacant round after round 1 ends the
		// ordinary rounds (architecture §3.5.2, §3.13.2).
		return s.nextGrowth(ctx, cat, r, own && d.Vacant && q.Attempts > 1)
	}
	r.Decision = d.Decision
	// Silence, and a decision outside the options, are remove (architecture
	// §3.5.2, §3.15.7).
	if e.Type != bus.TypeCompleted || !slices.Contains(growthOptions, d.Decision) {
		r.Decision = decisionRemove
		if err := s.notify(ctx, eventID("silence", r.TaskID), kindMemoryGrowth, memoryGrowthPrefix+r.digest,
			map[string]any{"task_id": r.TaskID, "artifact_ref": r.digest, "outcome": decisionRemove}); err != nil {
			return err
		}
	}
	q.Announced = true
	if err := s.writeGrowth(ctx, cat, r); err != nil {
		return err
	}
	log.Printf("spawner: the memory_growth query %s closed with %s", r.TaskID, r.Decision)
	s.wakeGrowth()
	return nil
}

// applyGrowth executes a decision and closes the question's root. Either one
// leaves the entry with the requested reservation. raise replaces N and
// deletes the key; remove archives N with memory_exceeded and leaves the key
// stamped, unless the operator already brought the entry back. An N that already left has nothing to replace or archive
// (architecture §3.13.10). A failure leaves it for the next cycle, and so does
// an act in progress.
func (s *spawner) applyGrowth(ctx context.Context, cat Catalog, r *growthRecord) error {
	if !s.fleet.TryLock() {
		return nil
	}
	defer s.fleet.Unlock()
	fleet, err := s.o.Driver.Fleet(ctx)
	if err != nil {
		return err
	}
	if err := s.reserve(ctx, cat, r.digest, r.MemoryRequired); err != nil {
		return err
	}
	if i := slices.IndexFunc(fleet, func(n Running) bool { return n.NodeID == r.Question.NodeID }); i >= 0 {
		n := fleet[i]
		if r.Decision == decisionRemove {
			if _, err := s.archiveReviewed(ctx, cat, nil, n, triggerMemoryExceeded, false); err != nil {
				return err
			}
		} else if err := s.raiseAnswered(ctx, cat, fleet, n, r.MemoryRequired); err != nil {
			return err
		}
	}
	closeCtx, cancel := context.WithTimeout(ctx, opTimeout)
	defer cancel()
	if err := r.Question.Root.Close(closeCtx, s.js, s.rt.ID); err != nil {
		return err
	}
	if r.Decision == decisionRaise || r.Question.Provisioned {
		return s.deleteGrowth(ctx, cat, r)
	}
	r.Question = nil
	return s.writeGrowth(ctx, cat, r)
}

// raiseAnswered replaces N with the raised reservation, unless it has a slot
// only the operator associates: that one waits for a node_provision
// (architecture §3.13.4, §3.13.10). Without room, or if the replacement is
// refused, N keeps running below its entry's reservation, and its next review
// replaces it.
func (s *spawner) raiseAnswered(ctx context.Context, cat Catalog, fleet []Running, n Running, target int64) error {
	if only, err := s.operatorSlot(n); err != nil {
		return err
	} else if only {
		log.Printf("spawner: %s keeps its reservation: only a node_provision of the operator replaces it", n.NodeID)
		return nil
	}
	p, err := readStrategy(s.head.Load())
	if err != nil {
		return err
	}
	marked, err := s.marks(ctx, cat)
	if err != nil {
		return err
	}
	maturing := marked[n.NodeID]
	if maturing {
		// Unread, the replacement inherits the mark, whose expiry looks again.
		if live := s.pointQuery(ctx, nil, n); live != nil {
			maturing = p.maturing(readSignals(live.Signals), live.TopicAssignments)
		}
	}
	out, err := s.replaceRaised(ctx, cat, nil, fleet, n, target, maturing)
	if err == nil && out.Data["action"] != ActionArchived {
		log.Printf("spawner: %s keeps its reservation for now: %v", n.NodeID, out.Data)
	}
	return err
}
