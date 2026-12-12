package spawner

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"math"
	"time"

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

// memoryGrowth is the reservation-raise key: the reservation a death asked
// for, above memory_auto_share of the capacity, and since when; task_id is the
// memory_growth query that holds it, absent while nobody asks it
// (architecture §3.13.10, §3.15.7).
type memoryGrowth struct {
	MemoryRequired int64     `json:"memory_required"`
	Since          time.Time `json:"since"`
	TaskID         string    `json:"task_id,omitempty"`
}

// raise resolves a memory_exhausted (architecture §3.13.10): it multiplies by
// memory_growth_factor the reservation N runs with and raises the entry's
// effective reservation to that value if it is lower. Above the capacity it
// archives N with memory_exceeded, without asking; while the
// reservation-raise key is stamped, the reviews of the entry's deaths close
// no_action; above memory_auto_share of the capacity, it stamps the key and N
// keeps running; otherwise it replaces N with another instance of the entry
// at N's floor, evicting if it does not fit, and archives N when it is
// ready, like narrowing. An instance that runs below an effective
// reservation another death already raised is replaced with it, without
// raising it again.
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
	if raises {
		// The raise is a question while the key holds it.
		var growth memoryGrowth
		_, asked, err := cat.Record(ctx, s.o.Network, memoryGrowthPrefix+n.ArtifactRef, &growth)
		if err != nil {
			return outcome{}, err
		}
		if asked {
			return s.noAction(ReasonMemoryGrowth), nil
		}
	}
	if raises && capacity > 0 && float64(target+sidecar) > autoShare*float64(capacity) {
		// Until the memory_growth query, the key is stamped without a TaskID
		// (development decision of the stage).
		err := cat.PutRecord(ctx, s.o.Network, memoryGrowthPrefix+n.ArtifactRef,
			memoryGrowth{MemoryRequired: target, Since: time.Now().UTC()}, catalog.Write{IfAbsent: true})
		if err != nil && !errors.Is(err, catalog.ErrPrecondition) {
			return outcome{}, err
		}
		log.Printf("spawner: %s on %s: %d MB is above memory_auto_share", a.TaskID, n.NodeID, target+sidecar)
		return s.noAction(ReasonMemoryGrowth), nil
	}
	if only, err := s.operatorSlot(n); err != nil {
		return outcome{}, err
	} else if only {
		return s.noAction(ReasonOperatorSlot), nil
	}
	if raises {
		if err := s.writeReservation(ctx, cat, n.ArtifactRef, revision, found, target); err != nil {
			return outcome{}, err
		}
	}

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
	if marked[n.NodeID] && p.maturing(readSignals(req.Signals), req.TopicAssignments) {
		if err := s.mark(ctx, cat, id, n.Topic); err != nil {
			return outcome{}, err
		}
	}
	log.Printf("spawner: %s on %s: replaced with %d MB as %s", a.TaskID, n.NodeID, target, id)
	return s.archiveReviewed(ctx, cat, a, n, triggerMemoryExhausted, false)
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
