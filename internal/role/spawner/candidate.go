package spawner

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"strings"
	"sync"
	"time"

	"zobik.org/zobik/internal/bus"
	"zobik.org/zobik/internal/claim"
	"zobik.org/zobik/internal/egress"
	"zobik.org/zobik/internal/embedding"
	"zobik.org/zobik/internal/role/catalog"
)

// candidatePrefix is the key of a lifecycle candidate's mark (implementation
// §1.2.4, §1.2.11).
const candidatePrefix = "candidate:"

// TriggerMaturationExpired is the trigger_reason of a candidate archived by the
// maturation expiry, a value the Network Monitor does not emit (architecture
// §3.13.5).
const TriggerMaturationExpired = "maturation_expired"

// candidateMark is the value of a candidate's mark: it names no node under
// review, so it links the candidate to no one (architecture §3.13.5).
type candidateMark struct {
	Topic string `json:"topic"`
}

// marks are the node_ids the network marks as lifecycle candidates.
func (s *spawner) marks(ctx context.Context, cat Catalog) (map[string]bool, error) {
	records, err := cat.Records(ctx, candidatePrefix, s.o.Network)
	if err != nil {
		return nil, err
	}
	out := map[string]bool{}
	for _, r := range records {
		out[strings.TrimPrefix(r.Key, candidatePrefix)] = true
	}
	return out, nil
}

// unmark deletes the node's candidate mark; an absent one is no error.
func (s *spawner) unmark(ctx context.Context, cat Catalog, nodeID string) {
	rev, ok, err := cat.Record(ctx, s.o.Network, candidatePrefix+nodeID, nil)
	if err == nil && ok {
		err = cat.DeleteRecord(ctx, s.o.Network, candidatePrefix+nodeID, rev)
	}
	if err != nil && !errors.Is(err, catalog.ErrPrecondition) {
		log.Printf("spawner: deleting the candidate mark of %s: %v", nodeID, err)
	}
}

// expiry applies the maturation expiry to a marked candidate whose signals
// were just read (implementation §1.2.4): with min_observations it matured
// and loses the mark; below them, past max_candidate_maturation assignments of
// its topic, it is archived with that reading as its snapshot (architecture
// §3.13.5). It reports whether the candidate is still maturing.
func (s *spawner) expiry(ctx context.Context, cat Catalog, a *claim.Assignment, p strategy, n Running, r *reading) (maturing bool, err error) {
	v := readSignals(r.Signals)
	switch {
	case v.NObservations >= p.minObservations:
		log.Printf("spawner: the candidate %s matured", n.NodeID)
		s.unmark(ctx, cat, n.NodeID)
		return false, nil
	case r.TopicAssignments >= p.maxMaturation:
		log.Printf("spawner: the candidate %s did not mature within %d assignments of %s", n.NodeID, p.maxMaturation, n.Topic)
		_, err := s.archiveRead(ctx, cat, a, []Running{n}, TriggerMaturationExpired, []json.RawMessage{r.Signals})
		return false, err
	}
	return true, nil
}

// maturingCandidates counts the partition's candidates that are still
// maturing, which is what max_concurrent_exploration bounds (architecture
// §3.13.4): it applies the expiry to each marked one, and deletes the mark of
// a node no longer in the fleet. One whose signals cannot be read counts.
func (s *spawner) maturingCandidates(ctx context.Context, cat Catalog, a *claim.Assignment, p strategy) (int, error) {
	marked, err := s.marks(ctx, cat)
	if err != nil {
		return 0, err
	}
	fleet, err := s.o.Driver.Fleet(ctx)
	if err != nil {
		return 0, err
	}
	var nodes []Running
	for id := range marked {
		i := indexNode(fleet, id)
		if i < 0 {
			s.unmark(ctx, cat, id)
			continue
		}
		nodes = append(nodes, fleet[i])
	}
	read := make([]*reading, len(nodes))
	var asked sync.WaitGroup
	for i, n := range nodes {
		asked.Go(func() { read[i] = s.pointQuery(ctx, a, n) })
	}
	asked.Wait()
	count := 0
	for i, n := range nodes {
		if read[i] == nil {
			count++
			continue
		}
		maturing, err := s.expiry(ctx, cat, a, p, n, read[i])
		if err != nil {
			return 0, err
		}
		if maturing {
			count++
		}
	}
	return count, nil
}

func indexNode(fleet []Running, id string) int {
	for i, n := range fleet {
		if n.NodeID == id {
			return i
		}
	}
	return -1
}

// operatorSlot reports whether n has a slot only the operator associates: a
// grant of an entry with grant_scope provision (architecture §3.16.3).
func (s *spawner) operatorSlot(n Running) (bool, error) {
	raw, ok := s.head.Load().Values["egress_registry"]
	if !ok || len(n.EgressGrants) == 0 {
		return false, nil
	}
	registry, err := egress.ParseRegistry(raw)
	if err != nil {
		return false, fmt.Errorf("egress_registry: %w", err)
	}
	for _, g := range n.EgressGrants {
		if e := registry[g.Entry]; e != nil && e.GrantScope == egress.ScopeProvision {
			return true, nil
		}
	}
	return false, nil
}

// reviewCandidates are the archived Local Catalog entries of n's topic within
// agent_similarity_floor of its entry, without its entry, that would beat it
// with the snapshot of the row they would be provisioned with, in the order
// the decision strategy chooses them (architecture §3.13.4, implementation
// §4.3). Under disqualification it is enough to satisfy the constraint; under
// tie-break, to beat n by dominance. Either way the floor it would be
// provisioned with is no higher than n's.
func (s *spawner) reviewCandidates(ctx context.Context, cat Catalog, p strategy, n Running, nv signals, disqualification bool) ([]candidate, error) {
	head := s.head.Load()
	var agentFloor, taskFloor float64
	if err := json.Unmarshal(head.Values["agent_similarity_floor"], &agentFloor); err != nil {
		return nil, fmt.Errorf("agent_similarity_floor: %w", err)
	}
	if err := json.Unmarshal(head.Values["task_similarity_floor"], &taskFloor); err != nil {
		return nil, fmt.Errorf("task_similarity_floor: %w", err)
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
	if err != nil {
		return nil, err
	}
	status, err := cat.Status(ctx)
	if err != nil {
		return nil, err
	}
	entries, err := cat.Entries(ctx)
	if err != nil {
		return nil, err
	}
	fleet, err := s.o.Driver.Fleet(ctx)
	if err != nil {
		return nil, err
	}
	var out []candidate
	for _, e := range entries {
		if e.Topic != n.Topic || e.ArtifactRef == n.ArtifactRef || len(running(fleet, e.ArtifactRef)) > 0 {
			continue
		}
		if ok, err := s.eligible(ctx, cat, &e, status); err != nil {
			return nil, err
		} else if !ok {
			continue
		}
		v, err := s.decodedVector(ctx, cat, space.ModelID, &e)
		if errors.Is(err, errGeneration) {
			// Not being able to read an entry leaves it out: it is not a
			// candidate that would beat N.
			continue
		}
		if err != nil {
			return nil, err
		}
		sim, err := embedding.Similarity(ownVector, v)
		if err != nil || sim < agentFloor {
			continue
		}
		src, err := s.provisioning(ctx, cat, e.ArtifactRef)
		if err != nil {
			return nil, err
		}
		// A non-evaluable entry beats nothing (implementation §4.3).
		if src.row == nil || src.row.Snapshot == nil || time.Since(src.row.ArchivedAt) > p.evidenceStaleness {
			continue
		}
		ev := readSignals(src.row.Snapshot)
		floor := taskFloor
		if src.floor != nil {
			floor = *src.floor
		}
		if !p.evaluable(ev) || !healthy(ev) || floor > n.SimilarityFloor {
			continue
		}
		if !disqualification {
			if win, comparable := p.beats(ev, nv); !win || !comparable {
				continue
			}
		}
		out = append(out, candidate{entry: e, similarity: sim, evaluable: true, evidence: ev})
	}
	return p.order(out), nil
}

// provisionCandidate is the Candidate outcome of architecture §3.13.5: under
// disqualification a replacement candidate, under tie-break an exploration
// one. It closes no_action where the path cannot provision one—N has a slot
// only the operator associates, the partition already has
// max_concurrent_exploration candidates, no entry would beat N, or the
// candidate does not fit, because a candidate evicts no one (architecture
// §3.13.4, §3.13.10)—with the backoff only under tie-break. A replacement
// counts toward max_successive_candidates, and reaching it caps the niche; an
// exploration counts toward the backoff (architecture §3.13.5).
func (s *spawner) provisionCandidate(ctx context.Context, cat Catalog, a *claim.Assignment, p strategy, n Running, nv signals, replacement bool) (outcome, error) {
	nothing := func(reason string) (outcome, error) {
		if replacement {
			return s.noAction(reason), nil
		}
		return s.backedOff(ctx, cat, a.TaskID, n.Topic, reason)
	}
	if only, err := s.operatorSlot(n); err != nil {
		return outcome{}, err
	} else if only {
		return nothing(ReasonOperatorSlot)
	}
	var maxConcurrent int
	if err := json.Unmarshal(s.head.Load().Values["max_concurrent_exploration"], &maxConcurrent); err != nil {
		return outcome{}, fmt.Errorf("max_concurrent_exploration: %w", err)
	}
	if count, err := s.maturingCandidates(ctx, cat, a, p); err != nil {
		return outcome{}, err
	} else if count >= maxConcurrent {
		return nothing(ReasonExplorationCap)
	}
	choices, err := s.reviewCandidates(ctx, cat, p, n, nv, replacement)
	if err != nil {
		return outcome{}, err
	}
	if len(choices) == 0 {
		return nothing(ReasonNoCandidate)
	}

	var ni niche
	if replacement {
		var maxCandidates int
		if err := json.Unmarshal(s.head.Load().Values["max_successive_candidates"], &maxCandidates); err != nil {
			return outcome{}, fmt.Errorf("max_successive_candidates: %w", err)
		}
		if ni, err = s.readNiche(ctx, cat, n.Topic); err != nil {
			return outcome{}, err
		}
		if !ni.Capped && ni.SuccessiveCandidates >= maxCandidates {
			ni.Capped = true
			if err := s.writeNiche(ctx, cat, n.Topic, ni); err != nil {
				return outcome{}, err
			}
			log.Printf("spawner: the niche %s reached max_successive_candidates and is capped", n.Topic)
		}
		if ni.Capped {
			return outcome{Type: bus.TypeCompleted, Data: map[string]any{"action": ActionCapped}}, nil
		}
	}

	full := false
	for _, c := range choices {
		node, err := s.bringUp(ctx, cat, upRequest{entry: c.entry, request: a, noEvict: true})
		var r *Refusal
		if errors.As(err, &r) {
			// Another choice may need less memory (architecture §3.13.10).
			full = full || r.Code == CodeCapacityExhausted
			log.Printf("spawner: %s: %s is not provisionable: %s", a.TaskID, c.entry.ArtifactRef, r.Reason)
			continue
		}
		if err != nil {
			return outcome{}, err
		}
		if err := s.mark(ctx, cat, node.ID, n.Topic); err != nil {
			return outcome{}, err
		}
		if replacement {
			err = s.countCandidate(ctx, cat, n.Topic)
		} else {
			_, err = s.countReview(ctx, cat, a.TaskID, n.Topic)
		}
		if err != nil {
			log.Printf("spawner: counting the niche %s: %v", n.Topic, err)
		}
		log.Printf("spawner: %s on %s: provisioned %s as candidate %s", a.TaskID, n.NodeID, c.entry.ArtifactRef, node.ID)
		return s.snoozed()
	}
	if full {
		return nothing(ReasonCapacityExhausted)
	}
	return nothing(ReasonNoCandidate)
}

// mark writes a candidate's mark. Without it the candidate would escape the
// expiry and the cap (implementation §1.2.4), so one that cannot be marked
// does not stay up.
func (s *spawner) mark(ctx context.Context, cat Catalog, nodeID, topic string) error {
	if err := cat.PutRecord(ctx, s.o.Network, candidatePrefix+nodeID, candidateMark{Topic: topic}, catalog.Write{}); err != nil {
		s.takeDown(ctx, nodeID)
		return fmt.Errorf("marking the candidate %s: %w", nodeID, err)
	}
	return nil
}

// countCandidate counts a replacement candidate toward
// max_successive_candidates (architecture §3.13.5), reading the niche again
// if a write happened since.
func (s *spawner) countCandidate(ctx context.Context, cat Catalog, topic string) (err error) {
	for range 5 {
		var ni niche
		if ni, err = s.readNiche(ctx, cat, topic); err != nil {
			return err
		}
		ni.SuccessiveCandidates++
		if err = s.writeNiche(ctx, cat, topic, ni); !errors.Is(err, catalog.ErrPrecondition) {
			return err
		}
	}
	return err
}

// takeDown decommissions a node just brought up that cannot stay: it never
// ran, so it leaves no row in the floor history.
func (s *spawner) takeDown(ctx context.Context, nodeID string) {
	fleet, err := s.o.Driver.Fleet(ctx)
	if err == nil {
		if i := indexNode(fleet, nodeID); i >= 0 {
			err = s.o.Driver.Decommission(ctx, fleet[i])
		}
	}
	if err != nil {
		log.Printf("spawner: taking down %s: %v", nodeID, err)
	}
}

// snoozed is the close of a review with a trial maturing: snoozed for
// node_review_snooze (architecture §3.13.5).
func (s *spawner) snoozed() (outcome, error) {
	var snooze int
	if err := json.Unmarshal(s.head.Load().Values["node_review_snooze"], &snooze); err != nil {
		return outcome{}, fmt.Errorf("node_review_snooze: %w", err)
	}
	return outcome{Type: bus.TypeCompleted, Data: map[string]any{"action": ActionSnoozed, "snooze_until": snooze}}, nil
}
