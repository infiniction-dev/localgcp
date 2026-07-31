package job

import (
	"context"
	"strings"

	"github.com/slokam-ai/localgcp/internal/orchestrator"
)

// TaskSpec describes a single container run for one task of an execution.
type TaskSpec struct {
	Name    string   // unique container name (also used for orphan cleanup)
	Image   string   // container image to run
	Command []string // entrypoint + args (empty = image default)
	Env     []string // KEY=VALUE pairs, including CLOUD_RUN_TASK_* vars
}

// Runner runs a single task's container to completion and returns its exit code.
// A non-nil error means the task could not be run at all (as opposed to running
// and exiting non-zero, which is reported via exitCode).
type Runner interface {
	RunTask(ctx context.Context, spec TaskSpec) (exitCode int, err error)
}

// DockerRunner runs tasks as real containers via the orchestrator runtime.
type DockerRunner struct {
	rt orchestrator.ContainerRuntime
	// envDefaults are "KEY=VALUE" entries injected into every task's environment
	// unless the task already sets KEY (override-safe). localgcp uses this to
	// point jobs at its own emulator endpoints (e.g. STORAGE_EMULATOR_HOST) when
	// running containerized, so jobs reach localgcp without host.docker.internal.
	envDefaults []string
}

// NewDockerRunner creates a runner. envDefaults may be nil; when set, each entry
// is applied to a task's env only if that task does not already define the key.
func NewDockerRunner(rt orchestrator.ContainerRuntime, envDefaults []string) *DockerRunner {
	return &DockerRunner{rt: rt, envDefaults: envDefaults}
}

func (r *DockerRunner) RunTask(ctx context.Context, spec TaskSpec) (int, error) {
	return r.rt.RunToCompletion(ctx, orchestrator.ContainerConfig{
		Name:  spec.Name,
		Image: spec.Image,
		Cmd:   spec.Command,
		Env:   mergeEnvDefaults(spec.Env, r.envDefaults),
	})
}

// mergeEnvDefaults appends each default "KEY=VALUE" to env only when KEY is not
// already present (task-supplied values win, matching Docker's last-wins env
// semantics without relying on ordering).
func mergeEnvDefaults(env, defaults []string) []string {
	if len(defaults) == 0 {
		return env
	}
	present := make(map[string]struct{}, len(env))
	for _, e := range env {
		present[envKey(e)] = struct{}{}
	}
	out := env
	for _, d := range defaults {
		if _, ok := present[envKey(d)]; !ok {
			out = append(out, d)
		}
	}
	return out
}

// envKey returns the KEY of a "KEY=VALUE" entry (or the whole string if no '=').
func envKey(kv string) string {
	if i := strings.IndexByte(kv, '='); i >= 0 {
		return kv[:i]
	}
	return kv
}

// StubRunner reports every task as an immediate success. It is the fallback when
// Docker is unavailable, so the control-plane API still works without Docker.
type StubRunner struct{}

func (StubRunner) RunTask(context.Context, TaskSpec) (int, error) { return 0, nil }
