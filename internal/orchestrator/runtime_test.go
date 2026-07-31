package orchestrator

import (
	"errors"
	"testing"
)

func TestDialTarget(t *testing.T) {
	tests := []struct {
		name         string
		containerNet bool
		cName        string
		internalPort string
		hostPort     string
		want         string
	}{
		{
			name:         "container network dials by name and internal port",
			containerNet: true,
			cName:        "localgcp-pubsub",
			internalPort: "8085",
			hostPort:     "49201", // ignored in this mode
			want:         "localgcp-pubsub:8085",
		},
		{
			name:         "host mode dials loopback and published port",
			containerNet: false,
			cName:        "localgcp-pubsub", // ignored in this mode
			internalPort: "8085",            // ignored in this mode
			hostPort:     "49201",
			want:         "127.0.0.1:49201",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := dialTarget(tc.containerNet, tc.cName, tc.internalPort, tc.hostPort)
			if got != tc.want {
				t.Fatalf("dialTarget = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestIgnorableNetErr(t *testing.T) {
	ignorable := []string{
		"network with name localgcp already exists",
		"endpoint with name localgcp-pubsub already exists in network localgcp",
		"container abc123 is already connected to network localgcp",
	}
	for _, msg := range ignorable {
		if !ignorableNetErr(errors.New(msg)) {
			t.Errorf("expected ignorable: %q", msg)
		}
	}
	if ignorableNetErr(errors.New("no such network: localgcp")) {
		t.Error("did not expect 'no such network' to be ignorable")
	}
}

func TestShortID(t *testing.T) {
	if got := shortID("0123456789abcdef0123"); got != "0123456789ab" {
		t.Fatalf("shortID long = %q", got)
	}
	if got := shortID("abc"); got != "abc" {
		t.Fatalf("shortID short = %q", got)
	}
}
