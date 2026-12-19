//go:build e2e

package e2e

import (
	"context"
	"encoding/json"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"zobik.org/zobik/internal/bus"
	"zobik.org/zobik/internal/egress"
)

const (
	embeddingsImage = "zobik-embeddings:e2e"
	documentPrefix  = "search_document: "
	queryPrefix     = "search_query: "
)

// Un nodo: a task.announced published by hand is won by echo, which completes
// it. echo is built on the base image in the tenant's registry, and the engine
// pulls it from there by digest.
func TestNode(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	defer cancel()
	z := newNetwork(t, ctx)
	z.build(t, ctx, "images/zobik-sidecar.Dockerfile", "zobik-sidecar:dev")
	z.build(t, ctx, "test/e2e/embeddings/Dockerfile", embeddingsImage)
	z.init(t, ctx)
	z.blueprint(t, ctx, "examples/blueprints/echo/Dockerfile", "zobik-echo:dev")

	blueprint := filepath.Join(z.root, "examples/blueprints/echo/blueprint.json")
	raw, err := os.ReadFile(blueprint)
	if err != nil {
		t.Fatal(err)
	}
	var b struct {
		CapabilityText string `json:"capability_text"`
	}
	if err := json.Unmarshal(raw, &b); err != nil {
		t.Fatal(err)
	}
	// The task's text and echo's capability share a vector: similarity 1, above
	// the default task_similarity_floor.
	text := "repeat this"
	same := []float32{1, 0}
	z.embeddings(t, ctx, map[string][]float32{documentPrefix + b.CapabilityText: same, queryPrefix + text: same})

	z.run(t, ctx, credentials, "config", "set",
		embeddingsRegistry,
		`embedding_model={"entry":"embeddings","model":"fake","document_prefix":"`+documentPrefix+`","query_prefix":"`+queryPrefix+`","max_text_size":8192}`)
	z.run(t, ctx, credentials, "config", "set", "network_admission=open")

	lines := z.start(t, ctx, "tap")
	waitFor(t, lines, regexp.MustCompile(`^tap: listening`))
	events := tapEvents(lines)

	_, logic := z.provision(t, ctx, "echo", blueprint)
	z.pulledFromRegistry(t, ctx, logic)
	task := uuid.NewString()
	z.run(t, ctx, "", "publish", "--topic", "echo", "--task", task, "--text", text)
	lifecycle(t, events, task)
}

// provision registers a blueprint on topic with zobik register and instantiates
// it with zobik node provision, and returns the node's identity and its Logic
// Container (architecture §3.13.8).
func (z *network) provision(t *testing.T, ctx context.Context, topic, blueprint string, args ...string) (node, logic string) {
	t.Helper()
	ref := z.register(t, ctx, topic, blueprint)
	out := z.run(t, ctx, credentials, append(append([]string{"node", "provision"}, args...), ref)...)
	m := regexp.MustCompile(`provisioned node (U[A-Z0-9]+)`).FindStringSubmatch(out)
	if m == nil {
		t.Fatalf("node provision said: %s", out)
	}
	return m[1], z.logic(m[1])
}

// register registers a blueprint on topic, and returns its artifact_ref.
func (z *network) register(t *testing.T, ctx context.Context, topic, blueprint string) string {
	t.Helper()
	var e struct {
		ArtifactRef string `json:"artifact_ref"`
	}
	out := z.run(t, ctx, "", "register", "--topic", topic, "--topic-description", topicDescription(topic), blueprint)
	if err := json.Unmarshal([]byte(lastLine(out)), &e); err != nil || e.ArtifactRef == "" {
		t.Fatalf("register said: %s", out)
	}
	return e.ArtifactRef
}

// topicDescription is the description a test registers an emergent topic
// with (architecture §3.7.6).
func topicDescription(topic string) string { return "The tasks of " + topic + "." }

// logic names a node's Logic Container (implementation §6, The Docker network).
func (z *network) logic(node string) string {
	return "zobik-" + z.name + "-node-" + strings.ToLower(node[:12]) + "-logic"
}

// pulledFromRegistry checks that the engine runs logic from an image it pulled
// through the link by digest, built on the base image, and that the link's
// port only reads (implementation §1.2.16; §6, The tenant CA, the link and the
// join code).
func (z *network) pulledFromRegistry(t *testing.T, ctx context.Context, logic string) {
	t.Helper()
	image, err := exec.CommandContext(ctx, "docker", "inspect", "--format", "{{.Config.Image}}", logic).Output()
	if err != nil {
		t.Fatal(err)
	}
	base := strings.TrimSpace(z.run(t, ctx, "", "base-image"))
	addr, _, _ := strings.Cut(base, "/")
	m := regexp.MustCompile(`^` + regexp.QuoteMeta(addr) + `/artifacts@(sha256:[0-9a-f]{64})$`).FindStringSubmatch(strings.TrimSpace(string(image)))
	if m == nil {
		t.Fatalf("the Logic Container runs %s, not an image of the registry at %s by digest", image, addr)
	}
	artifact := "http://" + addr + "/v2/artifacts/manifests/" + m[1]
	_, baseDigest, _ := strings.Cut(base, "@")
	echoLayers, baseLayers := manifestLayers(t, ctx, artifact), manifestLayers(t, ctx, "http://"+addr+"/v2/artifacts/manifests/"+baseDigest)
	if len(echoLayers) <= len(baseLayers) || !slices.Equal(echoLayers[:len(baseLayers)], baseLayers) {
		t.Errorf("the artifact's layers %v do not start with the base image's %v", echoLayers, baseLayers)
	}
	for _, method := range []string{http.MethodDelete, http.MethodPut} {
		req, _ := http.NewRequestWithContext(ctx, method, artifact, nil)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusForbidden {
			t.Errorf("%s through the link: %s", method, resp.Status)
		}
	}
}

// manifestLayers reads the digests of the layers of the manifest at u.
func manifestLayers(t *testing.T, ctx context.Context, u string) []string {
	t.Helper()
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	req.Header.Set("Accept", "application/vnd.oci.image.manifest.v1+json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET %s through the link: %s", u, resp.Status)
	}
	var manifest struct {
		Layers []struct {
			Digest string `json:"digest"`
		} `json:"layers"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&manifest); err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, l := range manifest.Layers {
		out = append(out, l.Digest)
	}
	return out
}

// embeddingsRegistry assigns the egress_registry with the entry of the fake
// embeddings endpoint (implementation §1.2.15).
var embeddingsRegistry = `egress_registry={"embeddings":` + string(egress.EmbeddingsEntry("http://embeddings:8080")) + `}`

// embeddings runs the fake embeddings endpoint on the network's Docker network,
// reached at http://embeddings:8080, answering the inputs of fixed with their
// vectors.
func (z *network) embeddings(t *testing.T, ctx context.Context, fixed map[string][]float32) {
	t.Helper()
	vectors, err := json.Marshal(fixed)
	if err != nil {
		t.Fatal(err)
	}
	name := "zobik-" + z.name + "-embeddings"
	// The network's label lets remove find it if the cleanup never runs.
	run := exec.CommandContext(ctx, "docker", "run", "-d", "--name", name,
		"--label", "org.zobik.network="+z.name,
		"--network", "zobik-"+z.name, "--network-alias", "embeddings",
		embeddingsImage, "-vectors", string(vectors))
	if out, err := run.CombinedOutput(); err != nil {
		t.Fatalf("running the embeddings endpoint: %v\n%s", err, out)
	}
	t.Cleanup(func() {
		z.keepLogs(t)
		exec.Command("docker", "rm", "-fv", name).Run()
	})
}

// lifecycle waits for task to walk announced → proposed → assigned → completed,
// and for its completion to carry the context_ref of the portion result of its
// section. It returns the id of the task.assigned.
func lifecycle(t *testing.T, events <-chan tapEvent, task string) (assigned string) {
	t.Helper()
	want := map[string]bool{bus.TypeAnnounced: true, bus.TypeProposed: true, bus.TypeAssigned: true, bus.TypeCompleted: true}
	timeout := time.After(2 * time.Minute)
	for len(want) > 0 {
		var e tapEvent
		var ok bool
		select {
		case e, ok = <-events:
			if !ok {
				t.Fatalf("task %s: zobik tap ended, missing %v", task, want)
			}
		case <-timeout:
			t.Fatalf("task %s: missing %v", task, want)
		}
		if e.Subject != task {
			continue
		}
		switch e.Type {
		case bus.TypeAssigned:
			assigned = e.ID
		case bus.TypeFailed:
			t.Fatalf("task %s failed: %s", task, e.Data)
		case bus.TypeCompleted:
			var d struct {
				ContextRef struct {
					TaskID string `json:"task_id"`
					Name   string `json:"name"`
				} `json:"context_ref"`
			}
			if json.Unmarshal(e.Data, &d); d.ContextRef.TaskID != task || d.ContextRef.Name != "result" {
				t.Errorf("task %s completed without the context_ref of its result: %s", task, e.Data)
			}
		}
		delete(want, e.Type)
	}
	return assigned
}
