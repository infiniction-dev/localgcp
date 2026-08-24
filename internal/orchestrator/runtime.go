// Package orchestrator manages Docker-based GCP emulators alongside
// localgcp's native Go services. It provides a lazy TCP proxy that binds
// ports instantly and only starts containers on first request.
package orchestrator

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"strings"
	"time"

	"github.com/docker/docker/api/types/container"
	"github.com/docker/docker/api/types/filters"
	"github.com/docker/docker/api/types/image"
	"github.com/docker/docker/api/types/network"
	"github.com/docker/docker/client"
	"github.com/docker/docker/pkg/stdcopy"
	"github.com/docker/go-connections/nat"
)

// orchestratorNetwork is the user-defined bridge network that localgcp and the
// sibling emulator/job containers it spawns all join, so they can reach each
// other by container name via Docker's embedded DNS. This is required when
// localgcp itself runs inside a container: the sibling's host-published port
// lives in the *host* network namespace, so dialing 127.0.0.1 from localgcp's
// own namespace never reaches it. A shared user-defined network (name DNS only
// works there, not on the default bridge) fixes that platform-independently.
const orchestratorNetwork = "localgcp"

// SelfNetworkAlias is the DNS name localgcp gives its own container on
// orchestratorNetwork, so spawned job containers can reach localgcp's services
// at e.g. localgcp:4443 without depending on host.docker.internal.
const SelfNetworkAlias = "localgcp"

// ContainerRuntime abstracts Docker operations for testability.
type ContainerRuntime interface {
	Available() bool
	Pull(ctx context.Context, img string) error
	Create(ctx context.Context, cfg ContainerConfig) (string, error)
	Start(ctx context.Context, id string) error
	Stop(ctx context.Context, id string) error
	Remove(ctx context.Context, id string) error
	HostPort(ctx context.Context, id string, containerPort string) (string, error)
	FindExisting(ctx context.Context, name string) (string, bool, error)
	CleanupOrphans(ctx context.Context, prefix string) error
	// RunToCompletion creates and starts a container, blocks until it exits,
	// and returns its exit code. The container is always removed before return.
	// Unlike Create/Start (used for long-running proxied services), this is for
	// run-to-completion workloads such as Cloud Run Jobs tasks.
	RunToCompletion(ctx context.Context, cfg ContainerConfig) (int, error)
}

// ContainerConfig holds the parameters for creating a container.
type ContainerConfig struct {
	Name         string            // container name (e.g. "localgcp-spanner")
	Image        string            // Docker image (e.g. "gcr.io/cloud-spanner-emulator/emulator:1.5.23")
	InternalPort string            // port inside container (e.g. "9010/tcp")
	Cmd          []string          // optional command override
	Env          []string          // environment variables
	Volumes      map[string]string // host path -> container path (for data persistence)
	DataPath     string            // container-internal data directory (for WithDataDir)
}

// DockerRuntime implements ContainerRuntime using the Docker Go SDK.
type DockerRuntime struct {
	cli    *client.Client
	logger *log.Logger
	avail  bool

	// containerNet is true when localgcp is running inside a container and has
	// successfully joined orchestratorNetwork. In that mode, spawned containers
	// are attached to that network and addressed by container name (Docker DNS)
	// instead of by host-published 127.0.0.1 ports.
	containerNet bool
	selfID       string // localgcp's own container ID (empty when on-host)
	netName      string // orchestratorNetwork once ensured
}

// NewDockerRuntime creates a Docker runtime. If Docker is unavailable, Available() returns false.
// Tries DOCKER_HOST env, then the active Docker context endpoint, then common socket paths.
func NewDockerRuntime(logger *log.Logger) *DockerRuntime {
	// Strategy: try multiple Docker host candidates until one responds to Ping.
	candidates := dockerHostCandidates()

	for _, host := range candidates {
		var opts []client.Opt
		if host == "" {
			opts = []client.Opt{client.FromEnv, client.WithAPIVersionNegotiation()}
		} else {
			opts = []client.Opt{client.WithHost(host), client.WithAPIVersionNegotiation()}
		}

		cli, err := client.NewClientWithOpts(opts...)
		if err != nil {
			continue
		}

		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		_, err = cli.Ping(ctx)
		cancel()
		if err == nil {
			if host != "" {
				logger.Printf("Docker available via %s", host)
			} else {
				logger.Printf("Docker available")
			}
			d := &DockerRuntime{cli: cli, logger: logger, avail: true}
			d.setupNetwork(context.Background())
			return d
		}
	}

	logger.Printf("Docker not available (tried %d endpoints)", len(candidates))
	return &DockerRuntime{logger: logger}
}

// dockerHostCandidates returns Docker host URIs to try, in order of preference.
func dockerHostCandidates() []string {
	var candidates []string

	// 1. DOCKER_HOST env / default socket (via client.FromEnv).
	candidates = append(candidates, "")

	// 2. Active Docker context endpoint (supports OrbStack, Colima, Rancher, etc).
	if endpoint := activeDockerContextEndpoint(); endpoint != "" {
		candidates = append(candidates, endpoint)
	}

	// 3. Common alternative socket paths.
	// Note: some runtimes (OrbStack) create virtual sockets that don't appear
	// on disk via stat but respond to connections. We try connecting, not stat.
	home, _ := os.UserHomeDir()
	for _, path := range []string{
		home + "/.orbstack/run/docker.sock",
		home + "/.colima/default/docker.sock",
		home + "/.docker/run/docker.sock",
		"/run/docker.sock",
	} {
		candidates = append(candidates, "unix://"+path)
	}

	return candidates
}

// activeDockerContextEndpoint reads the active Docker context's endpoint.
// This handles OrbStack, Colima, Rancher Desktop, etc. that register as Docker contexts.
func activeDockerContextEndpoint() string {
	home, err := os.UserHomeDir()
	if err != nil {
		return ""
	}

	// Read the active context name from ~/.docker/config.json.
	configPath := home + "/.docker/config.json"
	data, err := os.ReadFile(configPath)
	if err != nil {
		return ""
	}

	// Quick JSON parse for currentContext field.
	type dockerConfig struct {
		CurrentContext string `json:"currentContext"`
	}
	var cfg dockerConfig
	if err := json.Unmarshal(data, &cfg); err != nil || cfg.CurrentContext == "" || cfg.CurrentContext == "default" {
		return ""
	}

	// Hash the context name to find its metadata directory.
	// Docker uses SHA256 of the context name for the directory.
	h := sha256.Sum256([]byte(cfg.CurrentContext))
	metaDir := fmt.Sprintf("%s/.docker/contexts/meta/%x/meta.json", home, h)

	metaData, err := os.ReadFile(metaDir)
	if err != nil {
		return ""
	}

	// Parse the endpoint host from the context metadata.
	type contextMeta struct {
		Endpoints map[string]struct {
			Host string `json:"Host"`
		} `json:"Endpoints"`
	}
	var meta contextMeta
	if err := json.Unmarshal(metaData, &meta); err != nil {
		return ""
	}

	if docker, ok := meta.Endpoints["docker"]; ok && docker.Host != "" {
		return docker.Host
	}
	return ""
}

func (d *DockerRuntime) Available() bool { return d.avail }

// Containerized reports whether localgcp is running inside a container and has
// joined orchestratorNetwork. When true, spawned job containers can reach
// localgcp's own services at SelfNetworkAlias:<port> over that network.
func (d *DockerRuntime) Containerized() bool { return d.containerNet }

// setupNetwork detects whether localgcp is running inside a container and, if
// so, ensures the shared orchestratorNetwork exists and connects localgcp's own
// container to it (aliased as selfAlias). On success, containerNet is set and
// all spawned containers are addressed by name over that network. Best-effort:
// any failure leaves containerNet=false so addressing falls back to the legacy
// host-loopback path (correct when localgcp runs directly on the host).
func (d *DockerRuntime) setupNetwork(ctx context.Context) {
	host, err := os.Hostname()
	if err != nil {
		return
	}
	// Inside a container, the hostname is the container ID, which the daemon
	// (reached via the mounted socket) can inspect. On the host this fails,
	// which is exactly how we detect we are not containerized.
	info, err := d.cli.ContainerInspect(ctx, host)
	if err != nil {
		return // on-host: keep legacy 127.0.0.1 addressing
	}
	d.selfID = info.ID

	if err := d.ensureNetwork(ctx); err != nil {
		d.logger.Printf("warning: could not create Docker network %q: %v; "+
			"orchestrated services (Pub/Sub) may be unreachable from inside this container", orchestratorNetwork, err)
		return
	}
	if err := d.connectContainer(ctx, d.selfID, []string{SelfNetworkAlias}); err != nil {
		d.logger.Printf("warning: could not join Docker network %q: %v; "+
			"orchestrated services (Pub/Sub) may be unreachable from inside this container", orchestratorNetwork, err)
		return
	}
	d.containerNet = true
	d.logger.Printf("Running inside container %s; orchestrated services will use Docker network %q", shortID(info.ID), d.netName)
}

// ensureNetwork makes sure orchestratorNetwork exists (idempotent).
func (d *DockerRuntime) ensureNetwork(ctx context.Context) error {
	d.netName = orchestratorNetwork
	nets, err := d.cli.NetworkList(ctx, network.ListOptions{
		Filters: filters.NewArgs(filters.Arg("name", orchestratorNetwork)),
	})
	if err == nil {
		for _, n := range nets {
			if n.Name == orchestratorNetwork {
				return nil // already exists
			}
		}
	}
	_, err = d.cli.NetworkCreate(ctx, orchestratorNetwork, network.CreateOptions{Driver: "bridge"})
	if err != nil && !ignorableNetErr(err) {
		return err
	}
	return nil
}

// connectContainer attaches a container to orchestratorNetwork (idempotent).
func (d *DockerRuntime) connectContainer(ctx context.Context, id string, aliases []string) error {
	err := d.cli.NetworkConnect(ctx, d.netName, id, &network.EndpointSettings{Aliases: aliases})
	if err != nil && !ignorableNetErr(err) {
		return err
	}
	return nil
}

// networkingConfig returns the NetworkingConfig to attach a spawned container to
// orchestratorNetwork, or nil when localgcp is not containerized (legacy path).
func (d *DockerRuntime) networkingConfig() *network.NetworkingConfig {
	if !d.containerNet {
		return nil
	}
	return &network.NetworkingConfig{
		EndpointsConfig: map[string]*network.EndpointSettings{d.netName: {}},
	}
}

// dialTarget computes the address the lazy proxy should dial to reach a spawned
// container. In container-network mode it is the container's own name and
// internal port (resolved by Docker DNS); otherwise the host-published loopback
// address. Pure function for testability.
func dialTarget(containerNet bool, containerName, internalPort, hostPort string) string {
	if containerNet {
		return net.JoinHostPort(containerName, internalPort)
	}
	return net.JoinHostPort("127.0.0.1", hostPort)
}

// ignorableNetErr reports whether a network create/connect error is a benign
// "already there" race that can be treated as success.
func ignorableNetErr(err error) bool {
	s := err.Error()
	return strings.Contains(s, "already exists") ||
		strings.Contains(s, "already connected") ||
		strings.Contains(s, "endpoint with name")
}

func shortID(id string) string {
	if len(id) > 12 {
		return id[:12]
	}
	return id
}

func (d *DockerRuntime) Pull(ctx context.Context, img string) error {
	d.logger.Printf("Pulling %s (may take 30s on first run)...", img)
	reader, err := d.cli.ImagePull(ctx, img, image.PullOptions{})
	if err != nil {
		return fmt.Errorf("image pull %s: %w", img, err)
	}
	defer reader.Close()
	// Drain the pull output to completion.
	io.Copy(io.Discard, reader)
	d.logger.Printf("Pulled %s", img)
	return nil
}

func (d *DockerRuntime) Create(ctx context.Context, cfg ContainerConfig) (string, error) {
	port, err := nat.NewPort("tcp", strings.TrimSuffix(cfg.InternalPort, "/tcp"))
	if err != nil {
		return "", fmt.Errorf("parse port %s: %w", cfg.InternalPort, err)
	}

	containerCfg := &container.Config{
		Image: cfg.Image,
		ExposedPorts: nat.PortSet{
			port: struct{}{},
		},
		Env: cfg.Env,
	}
	if len(cfg.Cmd) > 0 {
		containerCfg.Cmd = cfg.Cmd
	}

	hostCfg := &container.HostConfig{
		PortBindings: nat.PortMap{
			port: []nat.PortBinding{{
				HostIP:   "127.0.0.1",
				HostPort: "0", // let Docker assign a free port
			}},
		},
	}

	// Mount volumes for data persistence.
	if len(cfg.Volumes) > 0 {
		var binds []string
		for hostPath, containerPath := range cfg.Volumes {
			binds = append(binds, hostPath+":"+containerPath)
		}
		hostCfg.Binds = binds
	}

	resp, err := d.cli.ContainerCreate(ctx, containerCfg, hostCfg, d.networkingConfig(), nil, cfg.Name)
	if err != nil {
		return "", fmt.Errorf("container create %s: %w", cfg.Name, err)
	}
	return resp.ID, nil
}

func (d *DockerRuntime) Start(ctx context.Context, id string) error {
	return d.cli.ContainerStart(ctx, id, container.StartOptions{})
}

func (d *DockerRuntime) RunToCompletion(ctx context.Context, cfg ContainerConfig) (int, error) {
	containerCfg := &container.Config{
		Image: cfg.Image,
		Cmd:   cfg.Cmd,
		Env:   cfg.Env,
	}
	hostCfg := &container.HostConfig{}
	if len(cfg.Volumes) > 0 {
		var binds []string
		for hostPath, containerPath := range cfg.Volumes {
			binds = append(binds, hostPath+":"+containerPath)
		}
		hostCfg.Binds = binds
	}

	create := func() (string, error) {
		resp, err := d.cli.ContainerCreate(ctx, containerCfg, hostCfg, d.networkingConfig(), nil, cfg.Name)
		return resp.ID, err
	}

	id, err := create()
	if err != nil {
		// The image may not be present locally; pull once and retry.
		if perr := d.Pull(ctx, cfg.Image); perr != nil {
			return -1, fmt.Errorf("container create %s: %w", cfg.Name, err)
		}
		if id, err = create(); err != nil {
			return -1, fmt.Errorf("container create %s: %w", cfg.Name, err)
		}
	}
	defer d.cli.ContainerRemove(context.WithoutCancel(ctx), id, container.RemoveOptions{Force: true})

	if err := d.cli.ContainerStart(ctx, id, container.StartOptions{}); err != nil {
		return -1, fmt.Errorf("container start %s: %w", cfg.Name, err)
	}

	statusCh, errCh := d.cli.ContainerWait(ctx, id, container.WaitConditionNotRunning)
	select {
	case err := <-errCh:
		return -1, fmt.Errorf("container wait %s: %w", cfg.Name, err)
	case status := <-statusCh:
		logs, err := d.cli.ContainerLogs(ctx, id, container.LogsOptions{
			ShowStdout: true,
			ShowStderr: true,
		})
		if err != nil {
			d.logger.Printf("warning: could not read container logs for %s: %v", cfg.Name, err)
		} else {
			defer logs.Close()
			if _, err := stdcopy.StdCopy(d.logger.Writer(), d.logger.Writer(), logs); err != nil {
				d.logger.Printf("warning: could not relay container logs for %s: %v", cfg.Name, err)
			}
		}
		return int(status.StatusCode), nil
	case <-ctx.Done():
		return -1, ctx.Err()
	}
}

func (d *DockerRuntime) Stop(ctx context.Context, id string) error {
	timeout := 2
	return d.cli.ContainerStop(ctx, id, container.StopOptions{Timeout: &timeout})
}

func (d *DockerRuntime) Remove(ctx context.Context, id string) error {
	return d.cli.ContainerRemove(ctx, id, container.RemoveOptions{Force: true})
}

func (d *DockerRuntime) HostPort(ctx context.Context, id string, containerPort string) (string, error) {
	info, err := d.cli.ContainerInspect(ctx, id)
	if err != nil {
		return "", fmt.Errorf("inspect %s: %w", id, err)
	}
	internalPort := strings.TrimSuffix(containerPort, "/tcp")

	// Container-network mode: reach the sibling by its container name over the
	// shared network. Ensure it is attached first — the reuse path (an existing
	// container from a prior run) skips Create, so it may not be on our network.
	if d.containerNet {
		if err := d.connectContainer(ctx, id, nil); err != nil {
			return "", fmt.Errorf("attach %s to network %s: %w", id, d.netName, err)
		}
		name := strings.TrimPrefix(info.Name, "/")
		return dialTarget(true, name, internalPort, ""), nil
	}

	// Host mode: dial the host-published loopback port.
	port, _ := nat.NewPort("tcp", internalPort)
	bindings, ok := info.NetworkSettings.Ports[port]
	if !ok || len(bindings) == 0 {
		return "", fmt.Errorf("no host port for %s", containerPort)
	}
	return dialTarget(false, "", internalPort, bindings[0].HostPort), nil
}

func (d *DockerRuntime) FindExisting(ctx context.Context, name string) (string, bool, error) {
	f := filters.NewArgs(filters.Arg("name", "^/"+name+"$"))
	containers, err := d.cli.ContainerList(ctx, container.ListOptions{All: true, Filters: f})
	if err != nil {
		return "", false, err
	}
	if len(containers) == 0 {
		return "", false, nil
	}
	c := containers[0]
	running := strings.HasPrefix(c.State, "running")
	return c.ID, running, nil
}

func (d *DockerRuntime) CleanupOrphans(ctx context.Context, prefix string) error {
	f := filters.NewArgs(filters.Arg("name", prefix))
	containers, err := d.cli.ContainerList(ctx, container.ListOptions{All: true, Filters: f})
	if err != nil {
		return err
	}
	for _, c := range containers {
		if c.State != "running" {
			d.logger.Printf("Removing orphaned container %s (%s)", c.Names[0], c.ID[:12])
			d.cli.ContainerRemove(ctx, c.ID, container.RemoveOptions{Force: true})
		}
	}
	return nil
}

// Suppress unused import warning.
var _ = os.Stderr
