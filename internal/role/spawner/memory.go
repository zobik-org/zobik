package spawner

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"math"

	"zobik.org/zobik/internal/claim"
	"zobik.org/zobik/internal/role/catalog"
)

// The Catalog keys of an entry's reservation (implementation §1.2.11).
const (
	memoryPrefix       = "memory:"
	memoryGrowthPrefix = "memory_growth:"
)

// memoryRecord is an entry's effective reservation in this network, in MB
// (architecture §3.13.10).
type memoryRecord struct {
	MemoryRequired int64 `json:"memory_required"`
}

// raise resolves a memory_exhausted (architecture §3.13.10): it multiplies by
// memory_growth_factor the reservation N runs with and raises the entry's
// effective reservation to that value if it is lower. Above the capacity it
// archives N with memory_exceeded, without asking, and so it does while the
// reservation-raise key is stamped with remove; while the key holds a question,
// the reviews of the entry's deaths close no_action; above memory_auto_share
// of the capacity, it asks and N keeps running; otherwise it replaces N with
// another instance of the entry at N's floor, evicting if it does not fit, and
// archives N when it is ready, like narrowing. An instance that runs below an
// effective reservation another death already raised is replaced with it,
// without raising it again. An N with a slot only the operator associates is
// not replaced: the raised reservation waits for their node_provision.
func (s *spawner) raise(ctx context.Context, cat Catalog, a *claim.Assignment, req reviewRequest, fleet []Running, n Running) (outcome, error) {
	head := s.head.Load()
	p, err := readStrategy(head)
	if err != nil {
		return outcome{}, err
	}
	marked, expired, err := s.reviewedExpiry(ctx, cat, a, p, req, n)
	if err != nil || expired {
		return archivedOutcome, err
	}
	var factor, autoShare float64
	if err := json.Unmarshal(head.Values["memory_growth_factor"], &factor); err != nil {
		return outcome{}, fmt.Errorf("memory_growth_factor: %w", err)
	}
	if err := json.Unmarshal(head.Values["memory_auto_share"], &autoShare); err != nil {
		return outcome{}, fmt.Errorf("memory_auto_share: %w", err)
	}
	capacity, sidecar := s.o.Driver.Capacity()
	own := n.MemoryMB - sidecar
	want := int64(math.Ceil(float64(own) * factor))

	var effective memoryRecord
	revision, found, err := cat.Record(ctx, s.o.Network, memoryPrefix+n.ArtifactRef, &effective)
	if err != nil {
		return outcome{}, err
	}
	if !found || effective.MemoryRequired == 0 {
		effective.MemoryRequired = own
	}
	target := max(effective.MemoryRequired, want)
	raises := target > effective.MemoryRequired
	// A reservation that does not fit even with the fleet empty is removed
	// without asking, also for an instance below an effective reservation
	// that no longer fits: its replacement could not run either.
	if capacity > 0 && target+sidecar > capacity {
		if raises {
			if err := s.writeReservation(ctx, cat, n.ArtifactRef, revision, found, target); err != nil {
				return outcome{}, err
			}
		}
		log.Printf("spawner: %s on %s: %d MB does not fit in the fleet's %d MB", a.TaskID, n.NodeID, target+sidecar, capacity)
		return s.archiveReviewed(ctx, cat, a, n, triggerMemoryExceeded, false)
	}
	growth, err := s.readGrowth(ctx, cat, n.ArtifactRef)
	if err != nil {
		return outcome{}, err
	}
	within := capacity <= 0 || float64(target+sidecar) <= autoShare*float64(capacity)
	if growth != nil && growth.Decision == decisionRemove {
		if !within || growth.Question != nil {
			log.Printf("spawner: %s on %s: the entry's reservation-raise key is stamped with remove", a.TaskID, n.NodeID)
			return s.archiveReviewed(ctx, cat, a, n, triggerMemoryExceeded, false)
		}
		// The condition cleared: the reservation no longer needs asking.
		if err := s.deleteGrowth(ctx, cat, growth); err != nil {
			return outcome{}, err
		}
		growth = nil
	}
	if raises && growth != nil && growth.Question != nil {
		return s.noAction(ReasonMemoryGrowth), nil
	}
	only, err := s.operatorSlot(n)
	if err != nil {
		return outcome{}, err
	}
	if raises && !within {
		if err := s.askGrowth(ctx, cat, req, n, growth, growthFacts{
			effective: effective.MemoryRequired, target: target, capacity: capacity, sidecar: sidecar,
			autoShare: autoShare, operatorSlot: only,
		}); err != nil {
			return outcome{}, err
		}
		log.Printf("spawner: %s on %s: %d MB is above memory_auto_share: asking the operator", a.TaskID, n.NodeID, target+sidecar)
		return s.noAction(ReasonMemoryGrowth), nil
	}
	if raises {
		if err := s.writeReservation(ctx, cat, n.ArtifactRef, revision, found, target); err != nil {
			return outcome{}, err
		}
	}
	if only {
		return s.noAction(ReasonOperatorSlot), nil
	}
	maturing := marked[n.NodeID] && p.maturing(readSignals(req.Signals), req.TopicAssignments)
	return s.replaceRaised(ctx, cat, a, fleet, n, target, maturing)
}

// replaceRaised replaces N with another instance of its entry at N's floor and
// with the entry's effective reservation, target, and archives N; maturing
// says the replacement inherits N's candidate mark. a is the review, nil when
// an answer to memory_growth asks for it. Without room it closes no_action,
// and N keeps running.
func (s *spawner) replaceRaised(ctx context.Context, cat Catalog, a *claim.Assignment, fleet []Running, n Running, target int64, maturing bool) (outcome, error) {
	_, sidecar := s.o.Driver.Capacity()
	// An instance at N's floor with the reservation is the one a review that
	// came back brought up, and N is archived without another.
	id := ""
	for _, m := range fleet {
		if m.ArtifactRef == n.ArtifactRef && m.Topic == n.Topic && m.NodeID != n.NodeID &&
			m.SimilarityFloor == n.SimilarityFloor && m.MemoryMB-sidecar >= target {
			id = m.NodeID
			break
		}
	}
	if id == "" {
		floor := n.SimilarityFloor
		node, closed, err := s.moveFloor(ctx, cat, a, n, upRequest{floor: &floor, replaces: n.NodeID})
		if node == nil {
			return closed, err
		}
		id = node.ID
	}
	if maturing {
		if err := s.mark(ctx, cat, id, n.Topic); err != nil {
			return outcome{}, err
		}
	}
	log.Printf("spawner: %s replaced with %d MB as %s", n.NodeID, target, id)
	return s.archiveReviewed(ctx, cat, a, n, triggerMemoryExhausted, false)
}

// reserve raises the entry's effective reservation to target, if it is lower.
func (s *spawner) reserve(ctx context.Context, cat Catalog, digest string, target int64) error {
	var current memoryRecord
	revision, found, err := cat.Record(ctx, s.o.Network, memoryPrefix+digest, &current)
	if err != nil || (found && current.MemoryRequired >= target) {
		return err
	}
	return s.writeReservation(ctx, cat, digest, revision, found, target)
}

// writeReservation raises the entry's effective reservation to target,
// conditional on the revision read; one another write raised further stays.
func (s *spawner) writeReservation(ctx context.Context, cat Catalog, digest string, revision int64, found bool, target int64) error {
	key := memoryPrefix + digest
	for {
		w := catalog.Write{IfAbsent: !found, IfMatch: revision}
		err := cat.PutRecord(ctx, s.o.Network, key, memoryRecord{MemoryRequired: target}, w)
		if !errors.Is(err, catalog.ErrPrecondition) {
			return err
		}
		var current memoryRecord
		if revision, found, err = cat.Record(ctx, s.o.Network, key, &current); err != nil {
			return err
		}
		if found && current.MemoryRequired >= target {
			return nil
		}
	}
}
