package main

import (
	"slices"
	"testing"

	"goncc/internal/runtimecaps"
)

// On Kubernetes a run started from the UI must skip preflight like the
// runner CronJob does; it failed with exit code 2 before.
func TestRunArgsSkipPreflightOnKubernetes(t *testing.T) {
	rec := &runRecord{cfgPath: "/data/config/config.yaml", clusters: []string{"c1"}}

	host := &apiServer{}
	if args := host.runArgs(rec, "/f", "/l"); slices.Contains(args, "--skip-preflight-check") {
		t.Fatalf("host run skips preflight: %v", args)
	}

	k8s := &apiServer{capabilities: runtimecaps.Capabilities{Kubernetes: true}}
	args := k8s.runArgs(rec, "/f", "/l")
	if !slices.Contains(args, "--skip-preflight-check") {
		t.Fatalf("kubernetes run does not skip preflight: %v", args)
	}

	rec.extraArgs = []string{"--skip-preflight-check=false"}
	args = k8s.runArgs(rec, "/f", "/l")
	if slices.Contains(args, "--skip-preflight-check") {
		t.Fatalf("caller's --skip-preflight-check=false was overridden: %v", args)
	}
}
