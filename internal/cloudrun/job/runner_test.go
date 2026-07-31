package job

import (
	"reflect"
	"testing"
)

func TestMergeEnvDefaults(t *testing.T) {
	tests := []struct {
		name     string
		env      []string
		defaults []string
		want     []string
	}{
		{
			name:     "no defaults returns env unchanged",
			env:      []string{"A=1"},
			defaults: nil,
			want:     []string{"A=1"},
		},
		{
			name:     "absent keys are appended",
			env:      []string{"A=1"},
			defaults: []string{"STORAGE_EMULATOR_HOST=localgcp:4443", "PUBSUB_EMULATOR_HOST=localgcp:8085"},
			want:     []string{"A=1", "STORAGE_EMULATOR_HOST=localgcp:4443", "PUBSUB_EMULATOR_HOST=localgcp:8085"},
		},
		{
			name:     "task-set key wins (default skipped)",
			env:      []string{"STORAGE_EMULATOR_HOST=host.docker.internal:4443"},
			defaults: []string{"STORAGE_EMULATOR_HOST=localgcp:4443", "PUBSUB_EMULATOR_HOST=localgcp:8085"},
			want:     []string{"STORAGE_EMULATOR_HOST=host.docker.internal:4443", "PUBSUB_EMULATOR_HOST=localgcp:8085"},
		},
		{
			name:     "empty env gets all defaults",
			env:      nil,
			defaults: []string{"FIRESTORE_EMULATOR_HOST=localgcp:8088"},
			want:     []string{"FIRESTORE_EMULATOR_HOST=localgcp:8088"},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := mergeEnvDefaults(tc.env, tc.defaults)
			if !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("mergeEnvDefaults = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestEnvKey(t *testing.T) {
	cases := map[string]string{
		"KEY=VALUE":            "KEY",
		"KEY=":                 "KEY",
		"KEY=a=b":              "KEY",
		"NOEQUALS":             "NOEQUALS",
		"STORAGE_EMULATOR=x:1": "STORAGE_EMULATOR",
	}
	for in, want := range cases {
		if got := envKey(in); got != want {
			t.Errorf("envKey(%q) = %q, want %q", in, got, want)
		}
	}
}
