package spawner

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"

	"zobik.org/zobik/internal/bus"
	"zobik.org/zobik/internal/claim"
	"zobik.org/zobik/internal/signing"
)

// TopicReview is the Network Monitor's review of a node, which the Spawner of
// target_topic's partition claims (architecture §3.12.3).
const TopicReview = "node_review"

// The data.action values of a review's close (architecture §3.13.5).
const (
	ActionArchived = "archived"
	ActionNoAction = "no_action"
)

// The data.reason values of a no_action close (architecture §3.13.4,
// implementation §10.1).
const (
	ReasonNotProvisioned = "not_provisioned"
	ReasonHITLChannel    = "hitl_channel"
)

// triggerNoDemand is the trigger_reason whose niche has no demand
// (architecture §3.12.3).
const triggerNoDemand = "no_demand"

// reviewRequest is what the Spawner reads of a node_review.
type reviewRequest struct {
	NodeID        string `json:"node_id"`
	TargetTopic   string `json:"target_topic"`
	TriggerReason string `json:"trigger_reason"`
}

// review resolves a node_review along the path of architecture §3.13.4: the
// filters over identifiers, then the direct outcomes. A trigger_reason whose
// rule this Spawner does not build yet fails the review, which the Network
// Monitor snoozes as snoozed (implementation §5.9).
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
	case triggerNoDemand, triggerNoticeProvenance:
		cat, err := s.o.Catalog(ctx)
		if errors.Is(err, ErrNoCatalog) {
			return failed(err), nil
		}
		if err != nil {
			return outcome{}, err
		}
		if _, err := s.archive(ctx, cat, a, fleet[i:i+1], req.TriggerReason); err != nil {
			return outcome{}, err
		}
		return outcome{Type: bus.TypeCompleted, Data: map[string]any{"action": ActionArchived}}, nil
	}
	return failed(fmt.Errorf("the Spawner does not resolve %s yet", req.TriggerReason)), nil
}

// noAction is a no_action close with reason, snoozed for no_action_snooze:
// the backoff doubles it only under tie-break (architecture §3.13.5).
func (s *spawner) noAction(reason string) outcome {
	return outcome{Type: bus.TypeCompleted, Data: map[string]any{
		"action": ActionNoAction, "reason": reason,
		"snooze_until": s.head.Load().Duration("no_action_snooze").Milliseconds(),
	}}
}
