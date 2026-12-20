//go:build e2e

package deploy

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/moby/moby/client"
)

// A Logic Container that exceeds its --memory dies by the kernel, and the
// engine's oom event reaches the watch of the Active Node Registry with its
// node; the Integration Sidecar's does not, because only the Logic Container
// carries the topic's label (implementation §1.2.4, §5.8).
func TestOOMWatched(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	e, err := NewEngine(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	if err := e.EnsureImage(ctx, testBase); err != nil {
		t.Fatal(err)
	}

	killed := make(chan string, 64)
	watching, stop := context.WithCancel(ctx)
	defer stop()
	go e.WatchRegistry(watching, func() {}, func(id string, at time.Time) {
		if time.Since(at) < time.Minute {
			killed <- id
		}
	})
	time.Sleep(time.Second) // the stream is open before the deaths

	logic, sidecar := "UOOM"+uuid.NewString()[:8], "USIDECAR"+uuid.NewString()[:8]
	for id, labels := range map[string]map[string]string{
		logic:   {labelNode: logic, labelTopic: "echo"},
		sidecar: {labelNode: sidecar},
	} {
		c, err := e.create(ctx, Spec{
			Image: testBase, Labels: labels, Memory: 16 << 20, Confined: true,
			// A child process takes 64 MB of the 16 the container has.
			Cmd: []string{"sh", "-c", "head -c 64m /dev/zero | tail; sleep 3600"},
		})
		if err != nil {
			t.Fatalf("%s: %v", id, err)
		}
		t.Cleanup(func() { e.discard(context.Background(), c) })
		if _, err := e.c.ContainerStart(ctx, c, client.ContainerStartOptions{}); err != nil {
			t.Fatalf("%s: %v", id, err)
		}
	}

	select {
	case id := <-killed:
		if id != logic {
			t.Fatalf("the death of %s", id)
		}
	case <-time.After(time.Minute):
		t.Fatal("no death reported")
	}
	// The engine may report the same death more than once; only another
	// container's death is wrong.
	quiet := time.After(3 * time.Second)
	for {
		select {
		case id := <-killed:
			if id != logic {
				t.Fatalf("another death reported: %s", id)
			}
		case <-quiet:
			return
		}
	}
}
