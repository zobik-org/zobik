package spawner

import (
	"encoding/json"
	"fmt"
	"math"
	"time"

	"zobik.org/zobik/internal/globalconfig"
)

// signals is what the decision strategy reads of a node's signal vector, with
// the shape of signals.vector.schema.json: an absent signal is undefined
// (architecture §3.12.2).
type signals struct {
	NObservations            int      `json:"n_observations"`
	Margin                   *float64 `json:"margin"`
	CostOwnP50               *float64 `json:"cost_own_p50"`
	CostSubtreeP50           *float64 `json:"cost_subtree_p50"`
	CostPerResolutionOwn     *float64 `json:"cost_per_resolution_own"`
	CostPerResolutionSubtree *float64 `json:"cost_per_resolution_subtree"`
	DurationP50              *float64 `json:"duration_p50"`
	WinRate                  *float64 `json:"win_rate"`
}

// readSignals reads a vector; one that does not parse is not evaluable.
func readSignals(raw json.RawMessage) signals {
	var v signals
	if json.Unmarshal(raw, &v) != nil {
		return signals{}
	}
	return v
}

// strategy is the parameters the comparison reads (architecture §2.3,
// implementation §4).
type strategy struct {
	minObservations   int
	maxMaturation     int
	evidenceStaleness time.Duration
	promotionMargin   float64
}

func readStrategy(head *globalconfig.Record) (strategy, error) {
	p := strategy{evidenceStaleness: head.Duration("evidence_staleness")}
	if err := json.Unmarshal(head.Values["min_observations"], &p.minObservations); err != nil {
		return p, fmt.Errorf("min_observations: %w", err)
	}
	if err := json.Unmarshal(head.Values["promotion_margin"], &p.promotionMargin); err != nil {
		return p, fmt.Errorf("promotion_margin: %w", err)
	}
	if err := json.Unmarshal(head.Values["max_candidate_maturation"], &p.maxMaturation); err != nil {
		return p, fmt.Errorf("max_candidate_maturation: %w", err)
	}
	return p, nil
}

// evaluable reports whether the vector has the observations to be compared
// at all (architecture §3.12.2).
func (p strategy) evaluable(v signals) bool {
	return v.NObservations >= p.minObservations && v.Margin != nil
}

// maturing reports whether a node keeps a trial open: below min_observations
// and with fewer than max_candidate_maturation assignments on its topic since
// it was provisioned (architecture §3.13.5).
func (p strategy) maturing(v signals, topicAssignments int) bool {
	return v.NObservations < p.minObservations && topicAssignments < p.maxMaturation
}

// healthy reports whether the vector satisfies the constraint score ≥
// score_floor (architecture §3.12.2).
func healthy(v signals) bool {
	return v.Margin != nil && *v.Margin >= 0
}

// violates reports whether the vector shows the constraint broken: an
// undefined margin is no evidence of it (architecture §3.12.2,
// implementation §4.4).
func violates(v signals) bool {
	return v.Margin != nil && *v.Margin < 0
}

// spends reports whether the node has a real cost (implementation §4.1).
func spends(v signals) bool {
	return (v.CostOwnP50 != nil && *v.CostOwnP50 > 0) || (v.CostSubtreeP50 != nil && *v.CostSubtreeP50 > 0)
}

// gain is how much m improves on n's value, relative to n's: two zeros are
// equal, and a positive value against zero worsens beyond any margin
// (implementation §4.2).
func gain(n, m float64) float64 {
	if n == 0 {
		if m == 0 {
			return 0
		}
		return math.Inf(-1)
	}
	return (n - m) / n
}

// beats reports whether m beats n under tie-break by confidence, by dominance
// without weights over the objective of the pair (implementation §4.1, §4.2).
// comparable is false when a metric the comparison needs is undefined for
// either of the two.
func (p strategy) beats(m, n signals) (win, comparable bool) {
	margin := p.promotionMargin
	byDuration := func() (bool, bool) {
		if m.DurationP50 == nil || n.DurationP50 == nil {
			return false, false
		}
		return gain(*n.DurationP50, *m.DurationP50) > margin, true
	}
	if !spends(m) && !spends(n) {
		return byDuration()
	}
	if m.CostPerResolutionOwn == nil || n.CostPerResolutionOwn == nil ||
		m.CostPerResolutionSubtree == nil || n.CostPerResolutionSubtree == nil {
		return false, false
	}
	own := gain(*n.CostPerResolutionOwn, *m.CostPerResolutionOwn)
	subtree := gain(*n.CostPerResolutionSubtree, *m.CostPerResolutionSubtree)
	if math.Abs(own) <= margin && math.Abs(subtree) <= margin {
		return byDuration()
	}
	return (own > margin && subtree >= -margin) || (subtree > margin && own >= -margin), true
}
