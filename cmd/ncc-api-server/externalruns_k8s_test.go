package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"goncc/internal/runtimecaps"
)

// On Kubernetes the runner pod's PID 1 is not this server's PID 1. A heartbeat
// a killed runner pod left on the shared volume used to match the API server's
// own process (its command line names the orchestrator and has --config-path)
// and showed as a running scheduled run for ever.
func TestForeignHeartbeatExpiresWhenNotTouched(t *testing.T) {
	origHost := localHostName
	localHostName = func() string { return "ncc-v2-api-7d9f" }
	defer func() { localHostName = origHost }()
	origCmd := processCmdline
	processCmdline = func(int) string {
		return "/usr/local/bin/ncc-api-server --orchestrator-bin /usr/local/bin/ncc-orchestrator --config-path /data/config/config.yaml"
	}
	defer func() { processCmdline = origCmd }()

	dir := t.TempDir()
	s := &apiServer{outputDir: dir, capabilities: runtimecaps.Capabilities{Kubernetes: true}}
	write := func(name string, hb runHeartbeat, age time.Duration) string {
		b, _ := json.Marshal(hb)
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, b, 0o644); err != nil {
			t.Fatal(err)
		}
		old := time.Now().Add(-age)
		_ = os.Chtimes(p, old, old)
		return p
	}
	start := time.Now().UTC().Format(time.RFC3339)
	fresh := write(".ncc-run-active-1.json", runHeartbeat{PID: 1, RunID: "r-fresh", StartedAt: start, Source: "scheduled", Host: "ncc-v2-runner-abc"}, 20*time.Second)
	stale := write(".ncc-run-active-7.json", runHeartbeat{PID: 7, RunID: "r-stale", StartedAt: start, Source: "scheduled", Host: "ncc-v2-runner-old"}, 10*time.Minute)
	legacy := write(".ncc-run-active-9.json", runHeartbeat{PID: 9, StartedAt: start, Source: "scheduled"}, 10*time.Minute)

	// PID 1 is "managed" here (this server's own), but the heartbeat is the
	// runner pod's, so it must still be listed.
	got := s.externalActiveRuns(map[int]bool{1: true})
	if len(got) != 1 || got[0]["id"] != "r-fresh" {
		t.Fatalf("active external runs = %v, want only r-fresh", got)
	}
	if _, err := os.Stat(fresh); err != nil {
		t.Fatalf("fresh heartbeat removed: %v", err)
	}
	for _, p := range []string{stale, legacy} {
		if _, err := os.Stat(p); !os.IsNotExist(err) {
			t.Fatalf("stale heartbeat %s kept", filepath.Base(p))
		}
	}
}

func TestOrchestratorCheckLooksAtTheProgramOnly(t *testing.T) {
	orig := processCmdline
	defer func() { processCmdline = orig }()
	cases := map[string]bool{
		"/usr/local/bin/ncc-orchestrator --config /data/config/config.yaml":                                true,
		"/usr/local/bin/ncc-api-server --orchestrator-bin /usr/local/bin/ncc-orchestrator --config-path x": false,
		"/usr/local/bin/ncc-orchestrator v2-supervise --config x":                                          false,
	}
	for cmd, want := range cases {
		processCmdline = func(int) string { return cmd }
		if got := processLooksLikeOrchestrator(42); got != want {
			t.Errorf("%q: got %v, want %v", cmd, got, want)
		}
	}
}
