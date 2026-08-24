//go:build integration

package orchestrator

import (
	"bytes"
	"context"
	"log"
	"os"
	"testing"
)

func TestRunToCompletionRelaysLogsAndRemovesContainer(t *testing.T) {
	var logs bytes.Buffer
	rt := NewDockerRuntime(log.New(&logs, "[it] ", 0))
	if !rt.Available() {
		t.Skip("Docker not available")
	}

	const (
		containerName = "localgcp-it-run-to-completion-logs"
		stdoutMarker  = "localgcp-it-stdout-marker"
		stderrMarker  = "localgcp-it-stderr-marker"
	)
	code, err := rt.RunToCompletion(context.Background(), ContainerConfig{
		Name:  containerName,
		Image: "alpine:3.21",
		Cmd: []string{"/bin/sh", "-c",
			"printf '" + stdoutMarker + "\\n'; printf '" + stderrMarker + "\\n' >&2; exit 7"},
	})
	if err != nil {
		t.Fatalf("RunToCompletion: %v", err)
	}
	if code != 7 {
		t.Fatalf("exit code = %d, want 7", code)
	}
	if !bytes.Contains(logs.Bytes(), []byte(stdoutMarker)) {
		t.Errorf("parent logs missing stdout marker; logs=%q", logs.String())
	}
	if !bytes.Contains(logs.Bytes(), []byte(stderrMarker)) {
		t.Errorf("parent logs missing stderr marker; logs=%q", logs.String())
	}
	if _, found, err := rt.FindExisting(context.Background(), containerName); err != nil {
		t.Fatalf("find completed container: %v", err)
	} else if found {
		t.Fatal("completed container was not removed")
	}
}

// TestContainerNetworkAttachment verifies that, in container-network mode, a
// spawned container is attached to orchestratorNetwork and HostPort addresses it
// by container name. Run with: go test -tags integration ./internal/orchestrator/
func TestContainerNetworkAttachment(t *testing.T) {
	rt := NewDockerRuntime(log.New(os.Stderr, "[it] ", 0))
	if !rt.Available() {
		t.Skip("Docker not available")
	}
	ctx := context.Background()

	// Force container-network mode and ensure the shared network exists, so we
	// exercise the DNS-addressing path even though the test process runs on-host.
	rt.containerNet = true
	if err := rt.ensureNetwork(ctx); err != nil {
		t.Fatalf("ensureNetwork: %v", err)
	}
	t.Cleanup(func() { rt.cli.NetworkRemove(context.Background(), orchestratorNetwork) })

	// ensureNetwork must be idempotent.
	if err := rt.ensureNetwork(ctx); err != nil {
		t.Fatalf("ensureNetwork (2nd call): %v", err)
	}

	cfg := ContainerConfig{
		Name:         "localgcp-it-net",
		Image:        "alpine:3.21",
		InternalPort: "8085/tcp",
		Cmd:          []string{"sleep", "30"},
	}
	if err := rt.Pull(ctx, cfg.Image); err != nil {
		t.Fatalf("pull: %v", err)
	}
	id, err := rt.Create(ctx, cfg)
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	t.Cleanup(func() {
		rt.Stop(context.Background(), id)
		rt.Remove(context.Background(), id)
	})
	if err := rt.Start(ctx, id); err != nil {
		t.Fatalf("start: %v", err)
	}

	// The sibling must be a member of orchestratorNetwork.
	info, err := rt.cli.ContainerInspect(ctx, id)
	if err != nil {
		t.Fatalf("inspect: %v", err)
	}
	if _, ok := info.NetworkSettings.Networks[orchestratorNetwork]; !ok {
		t.Fatalf("container not attached to %q; networks=%v", orchestratorNetwork, info.NetworkSettings.Networks)
	}

	// HostPort must address it by container name + internal port.
	addr, err := rt.HostPort(ctx, id, cfg.InternalPort)
	if err != nil {
		t.Fatalf("HostPort: %v", err)
	}
	if want := cfg.Name + ":8085"; addr != want {
		t.Fatalf("HostPort = %q, want %q", addr, want)
	}

	// connectContainer must be idempotent (reuse path re-attaches).
	if err := rt.connectContainer(ctx, id, nil); err != nil {
		t.Fatalf("connectContainer (idempotent): %v", err)
	}
}
