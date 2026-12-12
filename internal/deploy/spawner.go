package deploy

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/nats-io/nkeys"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"zobik.org/zobik/internal/bus"
	"zobik.org/zobik/internal/egress"
	"zobik.org/zobik/internal/embedding"
	"zobik.org/zobik/internal/globalconfig"
	"zobik.org/zobik/internal/role"
	"zobik.org/zobik/internal/role/catalog"
	"zobik.org/zobik/internal/role/secrets"
	"zobik.org/zobik/internal/role/spawner"
	"zobik.org/zobik/internal/sidecar"
	"zobik.org/zobik/internal/signing"
)

// EngineSocket is where the container engine's socket is, on the host and in
// the container that mounts it.
const EngineSocket = "/var/run/docker.sock"

// NewIssuer loads the Spawner's material from its role's runtime: its signing
// key, its account, the tenant CA and its connection to the secrets role.
func NewIssuer(ctx context.Context, rt *role.Runtime, js jetstream.JetStream) (*Issuer, error) {
	seed, err := os.ReadFile(filepath.Join(rt.Dir(), role.FileSigningKey))
	if err != nil {
		return nil, fmt.Errorf("deploy: the spawner's signing key: %w", err)
	}
	key, err := nkeys.FromSeed([]byte(strings.TrimSpace(string(seed))))
	if err != nil {
		return nil, fmt.Errorf("deploy: the spawner's signing key: %w", err)
	}
	account, err := rt.Account()
	if err != nil {
		return nil, err
	}
	tenantCA, err := rt.TenantCA()
	if err != nil {
		return nil, err
	}
	roots, err := egress.Roots(tenantCA)
	if err != nil {
		return nil, err
	}
	// The Spawner resolves the embedding model's credential and its Catalog
	// credential, and reads the rate its embeddings are valued with
	// (implementation §1.2.11, §1.2.15, §8.5).
	sc, closeSecrets, err := secrets.Dial(role.AddrSecrets, rt.RPCCredentials(), "")
	if err != nil {
		return nil, err
	}
	return &Issuer{
		ID: rt.ID, Sign: rt.Sign, Certificate: rt.Certificate, SigningKey: key,
		Account: account.Subject, Root: rt.Root, TenantCA: string(tenantCA),
		Egress:  &egress.Executor{HTTP: egress.HTTPClient(roots), Credential: sc.Resolve, Rates: egress.BucketRates(ctx, js)},
		Resolve: sc.Resolve,
		close:   closeSecrets,
	}, nil
}

// SpawnerCatalog returns the Spawner's client of the tenant's Catalog, with the
// network's spawner credential from the Secret Store, or spawner.ErrNoCatalog
// for a network that has none (implementation §1.2.11).
func SpawnerCatalog(iss *Issuer) func(ctx context.Context) (spawner.Catalog, error) {
	var mu sync.Mutex
	var c *catalog.Client
	return func(ctx context.Context) (spawner.Catalog, error) {
		mu.Lock()
		defer mu.Unlock()
		if c != nil {
			return c, nil
		}
		cred, err := iss.Resolve(ctx, secrets.HandleCatalog)
		if status.Code(err) == codes.NotFound {
			return nil, spawner.ErrNoCatalog
		}
		if err != nil {
			return nil, err
		}
		h, err := tenantHTTP(iss.TenantCA)
		if err != nil {
			return nil, err
		}
		c = &catalog.Client{URL: "https://" + CatalogAlias, Credential: string(cred), HTTP: h}
		return c, nil
	}
}

// tenantHTTP is a client of the tenant's pieces, which trusts only the tenant CA.
func tenantHTTP(tenantCA string) (*http.Client, error) {
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM([]byte(tenantCA)) {
		return nil, errors.New("deploy: tenant CA: no certificate")
	}
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.Proxy = nil
	tr.TLSClientConfig = &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS13}
	return &http.Client{Transport: tr, Timeout: time.Minute}, nil
}

// SpawnerRegistry is the Spawner's client of the tenant's image registry, where
// purge deletes an artifact's image (implementation §1.2.16).
func SpawnerRegistry(iss *Issuer) (spawner.Registry, error) {
	h, err := tenantHTTP(iss.TenantCA)
	if err != nil {
		return nil, err
	}
	return &registryClient{base: "https://" + RegistryAlias + ":" + RegistryPort, http: h}, nil
}

type registryClient struct {
	base string
	http *http.Client
}

// Delete deletes the manifest by digest with the protocol's DELETE, which
// takes all its tags with it (implementation §1.2.16).
func (r *registryClient) Delete(ctx context.Context, digest string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, r.base+"/v2/"+Repository+"/manifests/"+digest, nil)
	if err != nil {
		return err
	}
	resp, err := r.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	switch resp.StatusCode {
	case http.StatusAccepted, http.StatusOK, http.StatusNotFound:
		return nil
	}
	return fmt.Errorf("deploy: deleting %s from the registry: %s", digest, resp.Status)
}

// Driver is the Spawner's deployment platform on the container engine: the act
// of provisioning, the fleet as the Active Node Registry's labels list it and
// the renewal of each node's user JWT (implementation §1.2.4, §1.2.14).
type Driver struct {
	Engine  *Engine
	JS      jetstream.JetStream
	Issuer  *Issuer
	Network string
	// SidecarImage is the Integration Sidecar's image, and Registry the address
	// the engine pulls the artifacts from.
	SidecarImage, Registry string
	FleetCapacityMB        int64
	IdentityLifetime       time.Duration
}

// Provision executes the act of provisioning of p.
func (d *Driver) Provision(ctx context.Context, p spawner.Provisioning) (*spawner.Node, error) {
	e := p.Entry
	node, err := Provision(ctx, d.Engine, d.JS, d.Issuer, ProvisionRequest{
		Network: d.Network, Topic: p.Topic,
		Blueprint: Blueprint{
			ArtifactRef: e.ArtifactRef, CapabilityText: e.CapabilityText, AuthorID: e.AuthorID,
			AttemptWindow: e.AttemptWindow, Requires: e.Requires,
		},
		SidecarImage: d.SidecarImage, Registry: d.Registry,
		Associations: p.Associations, Proof: p.Proof, ProvisionGrants: p.ProvisionGrants,
		MemoryMB: p.MemoryMB, Floor: p.Floor, FleetCapacityMB: d.FleetCapacityMB, IdentityLifetime: d.IdentityLifetime,
	})
	if err != nil {
		return nil, err
	}
	return &spawner.Node{ID: node.ID, ModelID: node.ModelID, Embedding: node.Embedding, MemoryMB: node.MemoryRequiredMB}, nil
}

// Shortfall is how many MB the fleet lacks for the node p would bring up
// (architecture §3.13.10).
func (d *Driver) Shortfall(ctx context.Context, p spawner.Provisioning) (int64, error) {
	head, _, err := globalconfig.Head(ctx, d.JS)
	if err != nil {
		return 0, fmt.Errorf("deploy: reading the configuration: %w", err)
	}
	declared, _, _, err := requires(p.Entry.Requires)
	if err != nil {
		return 0, err
	}
	memoryMB, err := reservation(head.Values, declared, p.MemoryMB)
	if err != nil {
		return 0, err
	}
	return shortfall(ctx, d.Engine, d.Network, d.FleetCapacityMB, memoryMB)
}

// Capacity is fleet_capacity and the Integration Sidecar's reservation, in MB
// (implementation §1.2.4).
func (d *Driver) Capacity() (fleetMB, sidecarMB int64) {
	return d.FleetCapacityMB, sidecarMemory >> 20
}

// Document generates the embedding of a stored text under the network's
// embedding_model, encoded as the records carry it (architecture §3.7.3).
func (d *Driver) Document(ctx context.Context, text string) (modelID, vector string, err error) {
	head, _, err := globalconfig.Head(ctx, d.JS)
	if err != nil {
		return "", "", fmt.Errorf("deploy: reading the configuration: %w", err)
	}
	space, err := embedding.Resolve(head.Values)
	if err != nil {
		return "", "", err
	}
	v, err := space.Document(ctx, d.Issuer.Egress, text)
	if err != nil {
		return "", "", err
	}
	return space.ModelID, embedding.Encode(v), nil
}

// Fleet lists the network's nodes by their Logic Containers, the ones that
// carry the topic label (architecture §3.11).
func (d *Driver) Fleet(ctx context.Context) ([]spawner.Running, error) {
	cs, err := d.Engine.Containers(ctx, map[string]string{labelNetwork: d.Network, labelTopic: ""})
	if err != nil {
		return nil, err
	}
	var out []spawner.Running
	for _, c := range cs {
		// The engine runs the artifact by digest (implementation §1.2.16).
		_, digest, ok := strings.Cut(c.Image, "@")
		if !ok {
			continue
		}
		floor, err := strconv.ParseFloat(c.Labels[labelSimilarityFloor], 64)
		if err != nil {
			return nil, fmt.Errorf("deploy: %s carries no %s: %w", c.Name, labelSimilarityFloor, err)
		}
		memory, err := strconv.ParseInt(c.Labels[labelMemory], 10, 64)
		if err != nil {
			return nil, fmt.Errorf("deploy: %s carries no %s: %w", c.Name, labelMemory, err)
		}
		var grants []signing.Grant
		if raw := c.Labels[labelEgressGrants]; raw != "" && raw != "[]" {
			if err := json.Unmarshal([]byte(raw), &grants); err != nil {
				return nil, fmt.Errorf("deploy: %s carries a %s that does not parse: %w", c.Name, labelEgressGrants, err)
			}
		}
		out = append(out, spawner.Running{
			NodeID: c.Labels[labelNode], Topic: c.Labels[labelTopic], ArtifactRef: digest,
			ModelID: c.Labels[labelModelID], SimilarityFloor: floor,
			MemoryMB: memory + sidecarMemory>>20, Provisioned: c.Created, EgressGrants: grants,
		})
	}
	return out, nil
}

// NodeTopic reads the topic of the network's node id from the Active Node
// Registry; ok is false if the network runs no such node (architecture §3.11).
func NodeTopic(ctx context.Context, e *Engine, network, id string) (topic string, ok bool, err error) {
	cs, err := e.Containers(ctx, map[string]string{labelNetwork: network, labelNode: id, labelTopic: ""})
	if err != nil || len(cs) == 0 {
		return "", false, err
	}
	return cs[0].Labels[labelTopic], true, nil
}

// sidecarStopTimeout is how long the Integration Sidecar has to close the
// node's tasks and publish its outbox when it stops (implementation §1.2.4).
const sidecarStopTimeout = 15 * time.Second

// Decommission stops the node's Integration Sidecar, which closes the tasks
// the node holds and publishes its outbox, and removes both halves, both
// volumes and the node's consumer (implementation §1.2.4).
func (d *Driver) Decommission(ctx context.Context, n spawner.Running) error {
	base := nodeBase(d.Network, n.NodeID)
	if err := d.Engine.Stop(ctx, base+"-sidecar", sidecarStopTimeout); err != nil {
		return err
	}
	return errors.Join(
		d.Engine.Remove(ctx, []string{base + "-logic", base + "-sidecar"}, []string{base + "-shared", base + "-private"}),
		bus.DeleteNodeConsumer(ctx, d.JS, n.NodeID))
}

// DeleteImage deletes the artifact's image the engine pulled; the engine keeps
// it while another container uses it (implementation §1.2.4).
func (d *Driver) DeleteImage(ctx context.Context, digest string) error {
	return d.Engine.RemoveImage(ctx, PullRef(d.Registry, digest))
}

// Renew writes the node's startup configuration again with a new user JWT;
// the Integration Sidecar reads it on each connection (implementation §1.2.4).
func (d *Driver) Renew(ctx context.Context, n spawner.Running) error {
	name := d.Engine.nodeSidecar(ctx, d.Network, n.NodeID)
	raw, err := d.Engine.ReadFile(ctx, name, sidecar.StartupPath)
	if err != nil {
		return err
	}
	var st sidecar.Startup
	if err := json.Unmarshal(raw, &st); err != nil {
		return fmt.Errorf("deploy: %s's startup configuration: %w", name, err)
	}
	lifetime := d.IdentityLifetime
	if lifetime <= 0 {
		lifetime = NodeIdentityLifetime
	}
	if st.BusJWT, err = bus.IssueUser(d.Issuer.SigningKey, d.Issuer.Account, n.NodeID, n.Topic, time.Now().Add(lifetime)); err != nil {
		return err
	}
	if raw, err = json.Marshal(st); err != nil {
		return err
	}
	return d.Engine.WriteFiles(ctx, name, []File{{Path: sidecar.StartupPath, Mode: 0o400, UID: nodeUID, Data: raw}})
}

// nodeSidecar names the Integration Sidecar of a node of network.
func (e *Engine) nodeSidecar(_ context.Context, network, id string) string {
	return nodeBase(network, id) + "-sidecar"
}

// nodeBase is the prefix of the names of a node's containers and volumes.
func nodeBase(network, id string) string {
	return names{network: network}.container("node-" + strings.ToLower(id[:12]))
}

// fleetMemory adds up the reservations the network's fleet carries in its
// labels, in MB: both halves of every node (implementation §1.2.4).
func (e *Engine) fleetMemory(ctx context.Context, network string) (int64, error) {
	cs, err := e.Containers(ctx, map[string]string{labelNetwork: network, labelNode: ""})
	if err != nil {
		return 0, err
	}
	var sum int64
	for _, c := range cs {
		mb, err := strconv.ParseInt(c.Labels[labelMemory], 10, 64)
		if err != nil {
			return 0, fmt.Errorf("deploy: %s carries no %s: %w", c.Name, labelMemory, err)
		}
		sum += mb
	}
	return sum, nil
}

// Close closes the issuer's connection to the secrets role.
func (iss *Issuer) Close() {
	if iss.close != nil {
		_ = iss.close()
	}
}
