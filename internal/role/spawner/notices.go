package spawner

import (
	"context"
	"log"
	"time"

	"github.com/google/uuid"

	"zobik.org/zobik/internal/bus"
)

// topicNetworkRisk is where the Spawner broadcasts the conditions of network
// scope (architecture §3.15.7).
const topicNetworkRisk = "network_risk"

// The kinds of the notices the Spawner broadcasts without asking (architecture
// §3.15.7).
const (
	kindAudienceUnreachable = "audience_unreachable"
	kindCapacityPressure    = "fleet_capacity_pressure"
	kindStoragePressure     = "artifact_storage_pressure"
)

// eventID derives the id of an event the Spawner may publish again, so the
// stream deduplicates it.
func eventID(what, of string) string {
	return uuid.NewSHA1(uuid.NameSpaceURL, []byte("zobik:spawner:"+what+":"+of)).String()
}

// notify broadcasts a notice on network_risk, whose subject is the Catalog key
// that backs it; it has network scope and belongs to no trace (architecture
// §3.15.7). It has its own bound: whoever calls may hold the fleet for a whole
// act.
func (s *spawner) notify(ctx context.Context, id, kind, key string, details map[string]any) error {
	e, err := bus.NewEvent(bus.TypeNotice, s.rt.ID, key, map[string]any{"topic": topicNetworkRisk, "kind": kind, "details": details})
	if err != nil {
		return err
	}
	e.ID = id
	// The role validates what it assembles (implementation §10.2).
	if err := e.ValidateTopic(); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, opTimeout)
	defer cancel()
	return bus.Publish(ctx, s.js, bus.SubjectNotice(topicNetworkRisk), e)
}

// warn broadcasts the notice of a condition whose key was just created. One
// that fails is not repeated: the key stays as queryable state (implementation
// §1.2.4).
func (s *spawner) warn(ctx context.Context, kind, key string, since time.Time, details map[string]any) {
	details["since"] = since.Format(time.RFC3339Nano)
	if err := s.notify(ctx, eventID("notice", key+":"+since.Format(time.RFC3339Nano)), kind, key, details); err != nil {
		log.Printf("spawner: broadcasting %s: %v", kind, err)
	}
}
