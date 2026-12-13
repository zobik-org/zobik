package configschema

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"zobik.org/zobik/internal/egress"
	"zobik.org/zobik/internal/globalconfig"
)

// The v0 of implementation §6, The initial Global Configuration, for the keys
// this binary declares.
func TestV0(t *testing.T) {
	s, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]string{
		"auction_timeout":                 `2000`,
		"reannounce_backoff_base":         `5000`,
		"max_reannounce_backoff":          `300000`,
		"task_lease_ttl":                  `30000`,
		"similarity_precision_decimals":   `3`,
		"network_admission":               `"frozen"`,
		"context_retention_grace":         `604800000`,
		"hitl_response_window":            `86400000`,
		"result_delivery":                 `{"audiences":{"user":"acceptance"},"default":"ack"}`,
		"egress_registry":                 `{}`,
		"cost_unit":                       `"USD"`,
		"task_similarity_floor":           `0.6`,
		"default_memory_required":         `256`,
		"memory_growth_factor":            `2`,
		"memory_auto_share":               `0.25`,
		"catalog_presence_ttl":            `300000`,
		"embedding_regeneration_backoff":  `{"attempts":6,"initial":5000}`,
		"vacancy_rounds_threshold":        `3`,
		"topic_similarity_floor":          `0.85`,
		"max_successive_candidates":       `3`,
		"eviction_pressure_threshold":     `6`,
		"eviction_pressure_window":        `3600000`,
		"artifact_storage_pressure_share": `0.8`,
		"promotion_margin":                `0.1`,
		"similarity_floor_step":           `0.05`,
		"max_cost_dispersion":             `4`,
		"max_duration_dispersion":         `4`,
		"runtime_interface_range":         `{"1":0}`,
		"agent_similarity_floor":          `0.85`,
		"max_concurrent_exploration":      `1`,
		"max_candidate_maturation":        `60`,
		"high_win_rate":                   `0.7`,
		"node_review_snooze":              `6`,
		"no_action_snooze":                `86400000`,
		"max_exploration_backoff":         `2592000000`,
		"quality_window":                  `30`,
		"min_observations":                `6`,
		"evidence_staleness":              `2592000000`,
		"grace_period":                    `90000000`,
		"score_floor":                     `0.5`,
		"outer_share":                     `0.25`,
		"usage_window":                    `20`,
		"review_emission_rate":            `12`,
		"exploration_share":               `0.25`,
		"w1":                              `5`,
		"max_idle_share":                  `0.8`,
		"no_demand_retention":             `604800000`,
		"cost_drift_threshold":            `0.3`,
		"duration_drift_threshold":        `0.5`,
		"outer_reopen_threshold":          `0.05`,
		"outer_cost_threshold":            `0.5`,
		"outer_duration_threshold":        `0.5`,
		"trace_budget_cost":               `5`,
		"trace_budget_reopens":            `20`,
		"trace_budget_extension_cost":     `5`,
		"trace_budget_extension_reopens":  `10`,
		"coverage_lease_ttl":              `30000`,
		"budget_coverage_policy":          `"fail_closed"`,
	}
	v0 := s.V0()
	if len(v0) != len(want) {
		t.Errorf("v0 has %d keys, want %d", len(v0), len(want))
	}
	for k, w := range want {
		if got := compact(t, v0[k]); got != w {
			t.Errorf("%s = %s, want %s", k, got, w)
		}
	}
	if _, ok := v0["embedding_model"]; ok {
		t.Error("embedding_model has no default")
	}
}

var (
	model    = `{"entry":"embeddings","model":"nomic-embed-text","document_prefix":"search_document: ","query_prefix":"search_query: ","max_text_size":8192}`
	registry = at("embeddings", "http://llama:8080")
)

// at is a registry with the embeddings entry on target, under key.
func at(key, target string) string {
	return `{"` + key + `":` + string(egress.EmbeddingsEntry(target)) + `}`
}

func TestApplyVersioned(t *testing.T) {
	s, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	v0 := s.V0()
	reg := with(v0, "egress_registry", registry)
	cases := []struct {
		name   string
		head   globalconfig.Values
		assign map[string]string
		reject string // a substring of the reason; empty when it applies
	}{
		{"a valid edit", v0, map[string]string{"auction_timeout": `3000`}, ""},
		{"no key", v0, map[string]string{}, "assigns no key"},
		{"unknown key", v0, map[string]string{"auction_timeut": `3000`}, "no such key"},
		{"wrong type", v0, map[string]string{"auction_timeout": `"3s"`}, "expected integer"},
		{"out of range", v0, map[string]string{"similarity_precision_decimals": `9`}, "maximum"},
		{"enum", v0, map[string]string{"network_admission": `"paused"`}, "not one of"},
		{"open without a vector space", v0, map[string]string{"network_admission": `"open"`}, "embedding_model assigned"},
		{"auction not below the window", v0, map[string]string{"auction_timeout": `86400000`}, "less than hitl_response_window"},
		{"window not above the auction", v0, map[string]string{"hitl_response_window": `1000`}, "less than hitl_response_window"},
		{"a confidence floor above its window", v0, map[string]string{"min_observations": `31`}, "cannot exceed quality_window"},
		{"a window below its confidence floor", v0, map[string]string{"quality_window": `5`}, "cannot exceed quality_window"},
		{"an outer group below the confidence floor", v0, map[string]string{"outer_share": `0.1`}, "outer_share · quality_window"},
		{"a window whose outer group stays at the floor", v0, map[string]string{"quality_window": `24`}, ""},
		{"an idle share that is not most", v0, map[string]string{"max_idle_share": `0.4`}, "minimum"},
		{"assign the vector space frozen", reg, map[string]string{"embedding_model": model}, ""},
		{"assign the vector space and open together", reg, map[string]string{"embedding_model": model, "network_admission": `"open"`}, "requires network_admission = frozen"},
		{"open once it has one", with(reg, "embedding_model", model), map[string]string{"network_admission": `"open"`}, ""},
		{"edit the vector space open", with(with(reg, "embedding_model", model), "network_admission", `"open"`), map[string]string{"embedding_model": model}, "requires network_admission = frozen"},
		{"a composite field missing", reg, map[string]string{"embedding_model": `{"entry":"e","model":"m"}`}, "required"},
		{"the vector space without its entry", v0, map[string]string{"embedding_model": model}, "names no egress_registry entry"},
		{"the entry and the vector space together", v0, map[string]string{"egress_registry": registry, "embedding_model": model}, ""},
		{"remove the vector space's entry", with(reg, "embedding_model", model), map[string]string{"egress_registry": `{}`}, "names no egress_registry entry"},
		{"an https target with a path", v0, map[string]string{"egress_registry": at("e", "https://api.example.com/openai")}, ""},
		{"a target without a scheme", v0, map[string]string{"egress_registry": at("e", "llama:8080")}, "http or https URL"},
		{"a target with credentials", v0, map[string]string{"egress_registry": at("e", "https://u:p@api.example.com")}, "http or https URL"},
		{"a target with a query", v0, map[string]string{"egress_registry": at("e", "https://api.example.com/?k=v")}, "http or https URL"},
		{"an entry without a target", v0, map[string]string{"egress_registry": `{"e":{}}`}, "required"},
		{"an entry whose rule does not compile", v0, map[string]string{"egress_registry": strings.Replace(at("e", "http://llama:8080"), `"then":"allow"`, `"when":"price > 5","then":"allow"},{"then":"deny"`, 1)}, "undeclared reference"},
		{"the vector space on an entry of another interface", with(v0, "egress_registry", strings.Replace(registry, `/v1/embeddings`, `/v2/embeddings`, 1)), map[string]string{"embedding_model": model}, "does not implement the embeddings interface"},
		{"the vector space on an entry whose rule ends in an audience", with(v0, "egress_registry", strings.Replace(registry, `{"then":"allow"}`, `{"when":"size(input) > 1","then":"operator"},{"then":"allow"}`, 1)), map[string]string{"embedding_model": model}, "ends in the audience operator"},
		{"a rate_source that is no bucket key", v0, map[string]string{"egress_registry": strings.Replace(at("e", "http://llama:8080"), `"target"`, `"rate_source":"a b","target"`, 1)}, "key of the rates bucket"},
		{"an IPv6 target", v0, map[string]string{"egress_registry": at("e", "http://[::1]:8080")}, ""},
		{"a target with a space in its host", v0, map[string]string{"egress_registry": at("e", "http://ll ama:8080")}, "http or https URL"},
		{"a target with a port that is no number", v0, map[string]string{"egress_registry": at("e", "http://llama:port")}, "http or https URL"},
		{"a target without a host", v0, map[string]string{"egress_registry": at("e", "http://:8080")}, "http or https URL"},
		{"the vector space on a head without egress_registry", without(v0, "egress_registry"), map[string]string{"embedding_model": model}, "names no egress_registry entry"},
	}
	for _, c := range cases {
		assign := map[string]json.RawMessage{}
		for k, v := range c.assign {
			assign[k] = json.RawMessage(v)
		}
		got, err := s.ApplyVersioned(c.head, assign)
		if c.reject == "" {
			if err != nil {
				t.Errorf("%s: %v", c.name, err)
				continue
			}
			for k, v := range c.assign {
				if compact(t, got[k]) != compact(t, json.RawMessage(v)) {
					t.Errorf("%s: %s = %s", c.name, k, got[k])
				}
			}
			continue
		}
		var invalid *globalconfig.InvalidError
		if !errors.As(err, &invalid) || !strings.Contains(err.Error(), c.reject) {
			t.Errorf("%s: got %v, want a rejection with %q", c.name, err, c.reject)
		}
	}
}

// The head is never modified: each edit produces a new snapshot (architecture §2.3).
func TestApplyLeavesHead(t *testing.T) {
	s, _ := Load()
	head := s.V0()
	if _, err := s.ApplyVersioned(head, map[string]json.RawMessage{"auction_timeout": json.RawMessage(`3000`)}); err != nil {
		t.Fatal(err)
	}
	if string(head["auction_timeout"]) != "2000" {
		t.Errorf("the head changed: %s", head["auction_timeout"])
	}
}

func with(v globalconfig.Values, key, value string) globalconfig.Values {
	out := globalconfig.Values{}
	for k, x := range v {
		out[k] = x
	}
	out[key] = json.RawMessage(value)
	return out
}

func without(v globalconfig.Values, key string) globalconfig.Values {
	out := with(v, key, "null")
	delete(out, key)
	return out
}

func compact(t *testing.T, raw json.RawMessage) string {
	t.Helper()
	var v any
	if err := json.Unmarshal(raw, &v); err != nil {
		t.Fatalf("%s: %v", raw, err)
	}
	b, _ := json.Marshal(v)
	return string(b)
}
