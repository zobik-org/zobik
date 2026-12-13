// Package configschema assembles the Global Configuration schema this binary
// brings from the fragment each consumer declares next to its code
// (implementation §1.2.5). The schema's version is the binary's.
package configschema

import (
	"encoding/json"
	"maps"
	"sync"

	"zobik.org/zobik/internal/egress"
	"zobik.org/zobik/internal/globalconfig"
	"zobik.org/zobik/internal/role/channel"
	"zobik.org/zobik/internal/role/contextstore"
	"zobik.org/zobik/internal/role/networkmonitor"
	"zobik.org/zobik/internal/role/spawner"
	"zobik.org/zobik/internal/role/taskbroker"
	"zobik.org/zobik/internal/role/tracingcollector"
	"zobik.org/zobik/internal/sidecar"
)

// Fragments are the fragments the schema is assembled from, one per consumer.
// The panel generates the administration affordance's form from them
// (architecture §3.17.1).
var Fragments = [][]byte{
	taskbroker.ConfigSchema,
	contextstore.ConfigSchema,
	channel.ConfigSchema,
	spawner.ConfigSchema,
	networkmonitor.ConfigSchema,
	tracingcollector.ConfigSchema,
	sidecar.ConfigSchema,
}

// Load returns the assembled schema.
var Load = sync.OnceValues(func() (*globalconfig.Schema, error) {
	s, err := globalconfig.Assemble(Fragments...)
	if err != nil {
		return nil, err
	}
	// An egress entry's conditions and billing_rule compile against its
	// interface (architecture §3.14.4, implementation §8).
	if err := s.AddCheck(egress.CheckRegistry, "egress_registry"); err != nil {
		return nil, err
	}
	if err := s.AddCheck(egress.CheckSpace, "egress_registry", "embedding_model"); err != nil {
		return nil, err
	}
	return s, nil
})

// Declarations returns every key's declaration as its fragment brings it, once
// the schema assembles: the form the panel generates is the schema the Config
// Store validates with (architecture §3.17.1).
var Declarations = sync.OnceValues(func() (map[string]json.RawMessage, error) {
	if _, err := Load(); err != nil {
		return nil, err
	}
	keys := map[string]json.RawMessage{}
	for _, f := range Fragments {
		var frag struct {
			Properties map[string]json.RawMessage `json:"properties"`
		}
		if err := json.Unmarshal(f, &frag); err != nil {
			return nil, err
		}
		maps.Copy(keys, frag.Properties)
	}
	return keys, nil
})
