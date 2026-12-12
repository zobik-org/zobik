package spawner

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"slices"
	"strings"
	"sync"

	"zobik.org/zobik/internal/bus"
	"zobik.org/zobik/internal/claim"
	"zobik.org/zobik/internal/embedding"
	"zobik.org/zobik/internal/role/catalog"
	"zobik.org/zobik/internal/signing"
)

// TopicReview is the Network Monitor's review of a node, which the Spawner of
// target_topic's partition claims (architecture §3.12.3).
const TopicReview = "node_review"

// The data.action values of a review's close (architecture §3.13.5).
const (
	ActionArchived = "archived"
	ActionNoAction = "no_action"
	ActionSnoozed  = "snoozed"
	ActionCapped   = "capped"
)

// The data.reason values of a no_action close (architecture §3.13.4,
// implementation §10.1).
const (
	ReasonNotProvisioned = "not_provisioned"
	ReasonHITLChannel    = "hitl_channel"
	ReasonNotEvaluable   = "not_evaluable"
	// The candidate that was due cannot be provisioned (architecture §3.13.4,
	// §3.13.10).
	ReasonNoCandidate       = "no_candidate"
	ReasonExplorationCap    = "exploration_cap"
	ReasonOperatorSlot      = "operator_slot"
	ReasonCapacityExhausted = "capacity_exhausted"
	// The widened floor is no higher than one a current narrowing gave up
	// (architecture §3.13.4).
	ReasonUndoesNarrowing = "undoes_narrowing"
	// The reservation a death asks for waits for the operator in the
	// entry's reservation-raise key (architecture §3.13.10).
	ReasonMemoryGrowth = "memory_growth"
)

// The trigger_reason values the comparison resolves: low_score under
// disqualification, the rest under tie-break by confidence (architecture
// §3.12.3, §3.13.4).
const (
	triggerNoDemand    = "no_demand"
	triggerLowScore    = "low_score"
	triggerHighCost    = "high_cost"
	triggerHighLatency = "high_latency"
	triggerRoutine     = "routine"
	// The usage and radius triggers move the node's floor (architecture
	// §3.13.4).
	triggerLowUsage      = "low_usage"
	triggerOuterGradient = "outer_gradient"
	// A death by memory raises the reservation (architecture §3.13.10).
	triggerMemoryExhausted = "memory_exhausted"
)

// reviewRequest is what the Spawner reads of a node_review.
type reviewRequest struct {
	NodeID           string          `json:"node_id"`
	TargetTopic      string          `json:"target_topic"`
	TriggerReason    string          `json:"trigger_reason"`
	Signals          json.RawMessage `json:"signals"`
	TopicAssignments int             `json:"topic_assignments"`
}

// review resolves a node_review along the path of architecture §3.13.4: the
// filters over identifiers, the direct outcomes, the reservation raise, the
// usage and radius triggers and the comparison. A trigger_reason whose rule this Spawner does
// not build yet fails the review, which the Network Monitor snoozes as
// snoozed (implementation §5.9).
func (s *spawner) review(ctx context.Context, a *claim.Assignment) (outcome, error) {
	ann := a.Announcement
	if err := ann.ValidateTopic(); err != nil {
		return failed(Refuse(CodeRequestInvalid, "%v", err)), nil
	}
	var req reviewRequest
	if err := json.Unmarshal(ann.Data, &req); err != nil {
		return failed(Refuse(CodeRequestInvalid, "data: %v", err)), nil
	}

	if strings.HasPrefix(req.TargetTopic, signing.HITLPrefix) {
		return s.noAction(ReasonHITLChannel), nil
	}
	fleet, err := s.o.Driver.Fleet(ctx)
	if err != nil {
		return outcome{}, err
	}
	// A node_id no blueprint of this Spawner runs is structural, or already
	// left: there is nothing to archive or replace.
	i := slices.IndexFunc(fleet, func(n Running) bool { return n.NodeID == req.NodeID })
	if i < 0 {
		return s.noAction(ReasonNotProvisioned), nil
	}
	// A target_topic other than the node's sends the review to a partition
	// that does not own the niche.
	if fleet[i].Topic != req.TargetTopic {
		return failed(Refuse(CodeRequestInvalid, "the node's topic is %s, not %s", fleet[i].Topic, req.TargetTopic)), nil
	}

	switch req.TriggerReason {
	case triggerNoDemand, triggerNoticeProvenance, triggerLowUsage, triggerOuterGradient, triggerMemoryExhausted,
		triggerLowScore, triggerHighCost, triggerHighLatency, triggerRoutine:
	default:
		return failed(fmt.Errorf("the Spawner does not resolve %s yet", req.TriggerReason)), nil
	}
	cat, err := s.o.Catalog(ctx)
	if errors.Is(err, ErrNoCatalog) {
		return failed(err), nil
	}
	if err != nil {
		return outcome{}, err
	}
	switch req.TriggerReason {
	case triggerNoDemand, triggerNoticeProvenance:
		return s.archiveReviewed(ctx, cat, a, fleet[i], req.TriggerReason, false)
	case triggerLowUsage:
		return s.lowUsage(ctx, cat, a, req, fleet, fleet[i])
	case triggerOuterGradient:
		return s.narrow(ctx, cat, a, req, fleet, fleet[i])
	case triggerMemoryExhausted:
		return s.raise(ctx, cat, a, req, fleet, fleet[i])
	}
	return s.compare(ctx, cat, a, req, fleet, fleet[i])
}

// archiveReviewed archives the node under review and clears the niche's
// successive-reviews counter, the sign that the niche moved; winning, which
// is winning neighbor, also clears the successive-candidates one, the sign
// that the niche ended up covered (architecture §3.13.5).
func (s *spawner) archiveReviewed(ctx context.Context, cat Catalog, a *claim.Assignment, n Running, reason string, winning bool) (outcome, error) {
	if _, err := s.archive(ctx, cat, a, []Running{n}, reason); err != nil {
		return outcome{}, err
	}
	ni, err := s.readNiche(ctx, cat, n.Topic)
	if err == nil && (ni.SuccessiveReviews > 0 || (winning && ni.SuccessiveCandidates > 0)) {
		ni.SuccessiveReviews, ni.CountedReview = 0, ""
		if winning {
			ni.SuccessiveCandidates = 0
		}
		err = s.writeNiche(ctx, cat, n.Topic, ni)
	}
	if err != nil {
		log.Printf("spawner: clearing the counters of the niche %s: %v", n.Topic, err)
	}
	return outcome{Type: bus.TypeCompleted, Data: map[string]any{"action": ActionArchived}}, nil
}

// compare runs the comparison of architecture §3.13.4 over the node under
// review: the rule its trigger_reason decides, the neighborhood among the
// entries of its topic, and the outcomes of architecture §3.13.5. Each marked
// candidate it reads, N included, goes through the maturation expiry
// (implementation §1.2.4).
func (s *spawner) compare(ctx context.Context, cat Catalog, a *claim.Assignment, req reviewRequest, fleet []Running, n Running) (outcome, error) {
	p, err := readStrategy(s.head.Load())
	if err != nil {
		return outcome{}, err
	}
	disqualification := req.TriggerReason == triggerLowScore
	nv := readSignals(req.Signals)
	marked, expired, err := s.reviewedExpiry(ctx, cat, a, p, req, n)
	if err != nil || expired {
		return archivedOutcome, err
	}
	if !disqualification && !p.evaluable(nv) {
		return s.backedOff(ctx, cat, a.TaskID, n.Topic, ReasonNotEvaluable)
	}
	neighbors, err := s.neighborhood(ctx, cat, n, fleet)
	if err != nil {
		return abstained(err)
	}
	live, err := s.readAll(ctx, a, neighbors)
	if err != nil {
		return abstained(err)
	}
	// A pair with either of the two not evaluable is not compared, and it
	// keeps a trial open while either is maturing (architecture §3.13.4,
	// §3.13.5). Under tie-break N is evaluable here; under disqualification
	// the Network Monitor emits low_score only on an evaluable node, but the
	// rule is the pair's. An expired candidate keeps no trial open: it is
	// archived.
	var immature, covered bool
	for i, m := range neighbors {
		if marked[m.NodeID] {
			maturing, err := s.expiry(ctx, cat, a, p, m, live[i])
			if err != nil {
				return outcome{}, err
			}
			if !maturing && readSignals(live[i].Signals).NObservations < p.minObservations {
				continue
			}
		}
		mv := readSignals(live[i].Signals)
		if !p.evaluable(mv) || !p.evaluable(nv) {
			immature = immature || p.maturing(mv, live[i].TopicAssignments) || p.maturing(nv, req.TopicAssignments)
			continue
		}
		// A neighbor that violates the constraint never wins, and one with a
		// higher floor covers only a subset of the niche (architecture
		// §3.13.4).
		if !healthy(mv) || m.SimilarityFloor > n.SimilarityFloor {
			continue
		}
		covered = true
		win := disqualification
		if !win {
			beats, comparable := p.beats(mv, nv)
			win = beats && comparable
		}
		if win {
			log.Printf("spawner: %s beats %s", m.NodeID, n.NodeID)
			return s.archiveReviewed(ctx, cat, a, n, req.TriggerReason, true)
		}
	}
	switch {
	case immature:
		return s.snoozed()
	case covered && !disqualification:
		return s.backedOff(ctx, cat, a.TaskID, n.Topic, "")
	}
	return s.provisionCandidate(ctx, cat, a, p, n, nv, disqualification)
}

// archivedOutcome is the close of a review that archived N.
var archivedOutcome = outcome{Type: bus.TypeCompleted, Data: map[string]any{"action": ActionArchived}}

// reviewedExpiry applies the maturation expiry to N when it is a marked
// candidate, with the signals the review carries (implementation §1.2.4),
// and returns the partition's marks and whether N was archived.
func (s *spawner) reviewedExpiry(ctx context.Context, cat Catalog, a *claim.Assignment, p strategy, req reviewRequest, n Running) (map[string]bool, bool, error) {
	marked, err := s.marks(ctx, cat)
	if err != nil || !marked[n.NodeID] {
		return marked, false, err
	}
	maturing, err := s.expiry(ctx, cat, a, p, n, &reading{Signals: req.Signals, TopicAssignments: req.TopicAssignments})
	if err != nil {
		return nil, false, err
	}
	return marked, !maturing && readSignals(req.Signals).NObservations < p.minObservations, nil
}

// abstention is a neighborhood the Spawner could not read (architecture
// §3.13.3).
type abstention struct{ reason string }

func (e *abstention) Error() string { return "abstaining: " + e.reason }

// abstained fails the review over an abstention, and returns any other error.
func abstained(err error) (outcome, error) {
	var abstain *abstention
	if errors.As(err, &abstain) {
		return failed(err), nil
	}
	return outcome{}, err
}

// readAll asks for the live signals of every node together (implementation
// §4.3). Not being able to look at one is not knowing that it does not cover
// the niche, so it returns an abstention (architecture §3.13.4).
func (s *spawner) readAll(ctx context.Context, a *claim.Assignment, nodes []Running) ([]*reading, error) {
	live := make([]*reading, len(nodes))
	var asked sync.WaitGroup
	for i, m := range nodes {
		asked.Go(func() { live[i] = s.pointQuery(ctx, a, m) })
	}
	asked.Wait()
	for i, m := range nodes {
		if live[i] == nil {
			return nil, &abstention{"the signals of " + m.NodeID + " could not be read"}
		}
	}
	return live, nil
}

// neighborhood is the running nodes of the entries of n's topic whose vector
// is within agent_similarity_floor of n's entry, without n's entry
// (architecture §3.13.4). If the discard of the vectors that could not be
// regenerated empties it, it returns an abstention and stamps the vector
// space key (architecture §3.13.3).
func (s *spawner) neighborhood(ctx context.Context, cat Catalog, n Running, fleet []Running) ([]Running, error) {
	head := s.head.Load()
	var floor float64
	if err := json.Unmarshal(head.Values["agent_similarity_floor"], &floor); err != nil {
		return nil, fmt.Errorf("agent_similarity_floor: %w", err)
	}
	space, err := embedding.Resolve(head.Values)
	if err != nil {
		return nil, err
	}
	own, ok, err := cat.Entry(ctx, n.ArtifactRef)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, fmt.Errorf("the entry %s of %s is not in the Catalog", n.ArtifactRef, n.NodeID)
	}
	ownVector, err := s.decodedVector(ctx, cat, space.ModelID, own)
	if errors.Is(err, errGeneration) {
		s.abstain(ctx, cat, space.ModelID, []string{own.ArtifactRef})
		return nil, &abstention{"the vector of the node under review could not be regenerated"}
	}
	if err != nil {
		return nil, err
	}
	entries, err := cat.Entries(ctx)
	if err != nil {
		return nil, err
	}
	var out []Running
	var failed []string
	for _, e := range entries {
		if e.Topic != n.Topic || e.ArtifactRef == n.ArtifactRef {
			continue
		}
		nodes := slices.DeleteFunc(running(fleet, e.ArtifactRef), func(r Running) bool { return r.Topic != n.Topic })
		if len(nodes) == 0 {
			continue
		}
		v, err := s.decodedVector(ctx, cat, space.ModelID, &e)
		if errors.Is(err, errGeneration) {
			failed = append(failed, e.ArtifactRef)
			continue
		}
		if err != nil {
			return nil, err
		}
		if sim, err := embedding.Similarity(ownVector, v); err == nil && sim >= floor {
			out = append(out, nodes...)
		}
	}
	if len(out) == 0 && len(failed) > 0 {
		s.abstain(ctx, cat, space.ModelID, failed)
		return nil, &abstention{"neighbors of " + n.NodeID + " could not be regenerated"}
	}
	return out, nil
}

// decodedVector is entryVector, decoded.
func (s *spawner) decodedVector(ctx context.Context, cat Catalog, modelID string, e *catalog.Entry) ([]float32, error) {
	raw, err := s.entryVector(ctx, cat, modelID, e)
	if err != nil {
		return nil, err
	}
	return embedding.Decode(raw)
}

// backedOff is a no_action close under tie-break: snoozed for no_action_snooze
// doubled once per earlier successive review, up to max_exploration_backoff,
// and counted in the niche (architecture §3.13.5). reason is empty for the
// common outcome, a healthy neighbor that covers the niche without beating N.
func (s *spawner) backedOff(ctx context.Context, cat Catalog, taskID, topic, reason string) (outcome, error) {
	earlier, err := s.countReview(ctx, cat, taskID, topic)
	if err != nil {
		return outcome{}, err
	}
	head := s.head.Load()
	snooze, ceiling := head.Duration("no_action_snooze"), head.Duration("max_exploration_backoff")
	for range earlier {
		if snooze >= ceiling {
			break
		}
		snooze *= 2
	}
	snooze = min(snooze, ceiling)
	data := map[string]any{"action": ActionNoAction, "snooze_until": snooze.Milliseconds()}
	if reason != "" {
		data["reason"] = reason
	}
	return outcome{Type: bus.TypeCompleted, Data: data}, nil
}

// countReview counts a review under tie-break that does not archive N in the
// niche's successive reviews—a no_action close or an exploration candidate—
// and returns how many came before it (architecture §3.13.5). The niche keeps
// the TaskID of the review it last counted, so a review that comes back after
// its close failed is not counted twice.
func (s *spawner) countReview(ctx context.Context, cat Catalog, taskID, topic string) (int, error) {
	ni, err := s.readNiche(ctx, cat, topic)
	if err != nil {
		return 0, err
	}
	earlier := ni.SuccessiveReviews
	if ni.CountedReview == taskID {
		return earlier - 1, nil
	}
	ni.SuccessiveReviews++
	ni.CountedReview = taskID
	return earlier, s.writeNiche(ctx, cat, topic, ni)
}

// noAction is a no_action close with reason, snoozed for no_action_snooze:
// the backoff doubles it only under tie-break (architecture §3.13.5).
func (s *spawner) noAction(reason string) outcome {
	return outcome{Type: bus.TypeCompleted, Data: map[string]any{
		"action": ActionNoAction, "reason": reason,
		"snooze_until": s.head.Load().Duration("no_action_snooze").Milliseconds(),
	}}
}
