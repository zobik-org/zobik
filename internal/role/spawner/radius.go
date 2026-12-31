package spawner

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"math"
	"strconv"
	"strings"
	"time"

	"zobik.org/zobik/internal/claim"
	"zobik.org/zobik/internal/embedding"
)

// lowUsage resolves a low_usage (architecture §3.13.4): with a trial under way
// on N's niche, immature neighbor; otherwise by win_rate. Below high_win_rate,
// undefined, or on an N that violates the constraint, it archives N; at or
// above, it provisions as a candidate another instance of N's entry with the
// widened floor, which consumes no counter (architecture §3.13.5).
func (s *spawner) lowUsage(ctx context.Context, cat Catalog, a *claim.Assignment, req reviewRequest, fleet []Running, n Running) (outcome, error) {
	p, err := readStrategy(s.head.Load())
	if err != nil {
		return outcome{}, err
	}
	marked, expired, err := s.reviewedExpiry(ctx, cat, a, p, req, n)
	if err != nil || expired {
		return archivedOutcome, err
	}
	trial, err := s.trial(ctx, cat, a, p, req, fleet, n, marked)
	if err != nil {
		return abstained(err)
	}
	if trial {
		return s.snoozed()
	}

	nv := readSignals(req.Signals)
	var highWinRate float64
	if err := json.Unmarshal(s.head.Load().Values["high_win_rate"], &highWinRate); err != nil {
		return outcome{}, fmt.Errorf("high_win_rate: %w", err)
	}
	if nv.WinRate == nil || *nv.WinRate < highWinRate || violates(nv) {
		return s.archiveReviewed(ctx, cat, a, n, triggerLowUsage, false)
	}

	floor, err := s.movedFloor(ctx, a, n.SimilarityFloor, -1)
	if err != nil {
		return failed(err), nil
	}
	// An instance of N's entry that already runs at the widened floor or
	// lower covers N's whole region with the same artifact, and has no trial
	// left open: N is the surplus one.
	if wider(fleet, n, floor) != nil {
		return s.archiveReviewed(ctx, cat, a, n, triggerLowUsage, false)
	}
	if undoes, err := s.undoesNarrowing(ctx, cat, p, n.ArtifactRef, floor); err != nil {
		return outcome{}, err
	} else if undoes {
		return s.noAction(ReasonUndoesNarrowing), nil
	}
	if only, err := s.operatorSlot(n); err != nil {
		return outcome{}, err
	} else if only {
		return s.noAction(ReasonOperatorSlot), nil
	}
	var maxConcurrent int
	if err := json.Unmarshal(s.head.Load().Values["max_concurrent_exploration"], &maxConcurrent); err != nil {
		return outcome{}, fmt.Errorf("max_concurrent_exploration: %w", err)
	}
	if count, err := s.maturingCandidates(ctx, cat, a, p); err != nil {
		return outcome{}, err
	} else if count >= maxConcurrent {
		return s.noAction(ReasonExplorationCap), nil
	}
	node, closed, err := s.moveFloor(ctx, cat, a, n, upRequest{noEvict: true, floor: &floor})
	if node == nil {
		return closed, err
	}
	if err := s.mark(ctx, cat, node.ID, n.Topic); err != nil {
		return outcome{}, err
	}
	log.Printf("spawner: %s on %s: widened to %v as candidate %s", a.TaskID, n.NodeID, floor, node.ID)
	return s.snoozed()
}

// trial reports whether a trial is under way on N's niche (architecture
// §3.13.4): among the neighborhood and the other instances of N's entry that
// run with another floor, one is maturing, or N is and has at least one of
// them. Each marked candidate it reads goes through the maturation expiry,
// and one it archives is no pair (implementation §1.2.4).
func (s *spawner) trial(ctx context.Context, cat Catalog, a *claim.Assignment, p strategy, req reviewRequest, fleet []Running, n Running, marked map[string]bool) (bool, error) {
	pairs, err := s.neighborhood(ctx, cat, n, fleet)
	if err != nil {
		return false, err
	}
	for _, m := range fleet {
		if m.ArtifactRef == n.ArtifactRef && m.Topic == n.Topic && m.NodeID != n.NodeID && m.SimilarityFloor != n.SimilarityFloor {
			pairs = append(pairs, m)
		}
	}
	live, err := s.readAll(ctx, a, pairs)
	if err != nil {
		return false, err
	}
	count := 0
	for i, m := range pairs {
		mv := readSignals(live[i].Signals)
		if marked[m.NodeID] {
			maturing, err := s.expiry(ctx, cat, a, p, m, live[i])
			if err != nil {
				return false, err
			}
			if !maturing && mv.NObservations < p.minObservations {
				continue
			}
		}
		if p.maturing(mv, live[i].TopicAssignments) {
			return true, nil
		}
		count++
	}
	return count > 0 && p.maturing(readSignals(req.Signals), req.TopicAssignments), nil
}

// narrow resolves an outer_gradient (architecture §3.13.4): it provisions
// another instance of N's entry with the narrowed floor, evicting if it does
// not fit (architecture §3.13.10), and when it is ready archives N with that
// trigger_reason. It counts toward no counter and no cap. An instance already
// running at the narrowed floor is the one a review that came back brought
// up, and N is archived without another. A marked N that is still maturing
// passes its mark on, so the trial keeps its expiry and its cap
// (implementation §1.2.4).
func (s *spawner) narrow(ctx context.Context, cat Catalog, a *claim.Assignment, req reviewRequest, fleet []Running, n Running) (outcome, error) {
	p, err := readStrategy(s.head.Load())
	if err != nil {
		return outcome{}, err
	}
	marked, expired, err := s.reviewedExpiry(ctx, cat, a, p, req, n)
	if err != nil || expired {
		return archivedOutcome, err
	}
	if only, err := s.operatorSlot(n); err != nil {
		return outcome{}, err
	} else if only {
		return s.noAction(ReasonOperatorSlot), nil
	}
	floor, err := s.movedFloor(ctx, a, n.SimilarityFloor, 1)
	if err != nil {
		return failed(err), nil
	}
	id := ""
	if m := at(fleet, n, floor); m != nil {
		id = m.NodeID
	} else {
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
	log.Printf("spawner: %s on %s: narrowed to %v as %s", a.TaskID, n.NodeID, floor, id)
	return s.archiveReviewed(ctx, cat, a, n, triggerOuterGradient, false)
}

// at is the instance of n's entry on its topic that runs at floor, if any.
func at(fleet []Running, n Running, floor float64) *Running {
	for i, m := range fleet {
		if m.ArtifactRef == n.ArtifactRef && m.Topic == n.Topic && m.NodeID != n.NodeID && m.SimilarityFloor == floor {
			return &fleet[i]
		}
	}
	return nil
}

// wider is an instance of n's entry on its topic that runs at floor or lower,
// if any.
func wider(fleet []Running, n Running, floor float64) *Running {
	for i, m := range fleet {
		if m.ArtifactRef == n.ArtifactRef && m.Topic == n.Topic && m.NodeID != n.NodeID && m.SimilarityFloor <= floor {
			return &fleet[i]
		}
	}
	return nil
}

// moveFloor brings up another instance of n's entry with r's floor. Where
// the act refuses for lack of room the review closes no_action; any other
// refusal fails it. Without a node it returns the close.
func (s *spawner) moveFloor(ctx context.Context, cat Catalog, a *claim.Assignment, n Running, r upRequest) (*Node, outcome, error) {
	entry, ok, err := cat.Entry(ctx, n.ArtifactRef)
	if err != nil {
		return nil, outcome{}, err
	}
	if !ok {
		return nil, outcome{}, fmt.Errorf("the entry %s of %s is not in the Catalog", n.ArtifactRef, n.NodeID)
	}
	// The operator refused the reservation another instance would come up with
	// (architecture §3.13.10).
	if removed, err := s.removedByGrowth(ctx, cat, n.ArtifactRef); err != nil {
		return nil, outcome{}, err
	} else if removed {
		return nil, s.noAction(ReasonMemoryGrowth), nil
	}
	r.entry, r.request = *entry, a
	node, err := s.bringUp(ctx, cat, r)
	var refusal *Refusal
	switch {
	case errors.As(err, &refusal) && refusal.Code == CodeCapacityExhausted:
		return nil, s.noAction(ReasonCapacityExhausted), nil
	case errors.As(err, &refusal):
		return nil, failed(err), nil
	case err != nil:
		return nil, outcome{}, err
	}
	return node, outcome{}, nil
}

// movedFloor is floor moved one similarity_floor_step in direction—down to
// widen, up to narrow—and rounded to the similarity_precision_decimals the
// review's trace pinned (implementation §4.4). A step the rounding cancels
// is an error: the instance would be a copy of N.
func (s *spawner) movedFloor(ctx context.Context, a *claim.Assignment, floor float64, direction float64) (float64, error) {
	var step float64
	if err := json.Unmarshal(s.head.Load().Values["similarity_floor_step"], &step); err != nil {
		return 0, fmt.Errorf("similarity_floor_step: %w", err)
	}
	decimals, err := s.decimals(ctx, a.Announcement.ConfigVersion)
	if err != nil {
		return 0, err
	}
	scale := math.Pow10(decimals)
	moved := math.Round((floor+direction*step)*scale) / scale
	if moved == floor {
		return 0, fmt.Errorf("similarity_floor_step %v does not move the floor %v at %d decimals", step, floor, decimals)
	}
	return moved, nil
}

// undoesNarrowing reports whether floor is equal to or lower than that of a
// row of digest's floor history archived for outer_gradient within
// evidence_staleness, in the current vector space (architecture §3.13.4,
// implementation §4.4).
func (s *spawner) undoesNarrowing(ctx context.Context, cat Catalog, p strategy, digest string, floor float64) (bool, error) {
	space, err := embedding.Resolve(s.head.Load().Values)
	if err != nil {
		return false, err
	}
	rows, err := cat.Records(ctx, floorPrefix+digest+":", s.o.Network)
	if err != nil {
		return false, err
	}
	for _, r := range rows {
		var row floorRow
		f, err := strconv.ParseFloat(strings.TrimPrefix(r.Key, floorPrefix+digest+":"), 64)
		if err != nil || json.Unmarshal(r.Value, &row) != nil {
			continue
		}
		if row.TriggerReason == triggerOuterGradient && row.ModelID == space.ModelID &&
			time.Since(row.ArchivedAt) <= p.evidenceStaleness && floor <= f {
			return true, nil
		}
	}
	return false, nil
}
