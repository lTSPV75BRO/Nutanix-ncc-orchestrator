package main

import (
	"bytes"
	"encoding/json"
	"os"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/rs/zerolog"
)

func TestEnsureRunIDKeepsTheGivenID(t *testing.T) {
	t.Setenv("NCC_RUN_ID", "20261202T101500Z-007")
	if got := ensureRunID(time.Now()); got != "20261202T101500Z-007" {
		t.Fatalf("ensureRunID = %q", got)
	}
}

func TestEnsureRunIDMakesOneForScheduledRuns(t *testing.T) {
	t.Setenv("NCC_RUN_ID", "")
	t.Setenv("NCC_RUN_SOURCE", "scheduled")
	now := time.Date(2026, 12, 2, 10, 15, 0, 0, time.UTC)
	got := ensureRunID(now)
	if !regexp.MustCompile(`^20261202T101500Z-scheduled-\d+$`).MatchString(got) {
		t.Fatalf("generated id = %q", got)
	}
	if os.Getenv("NCC_RUN_ID") != got {
		t.Fatal("the generated id is not exported for child processes")
	}
	// Called again (or by a child), the same id is kept.
	if again := ensureRunID(now.Add(time.Minute)); again != got {
		t.Fatalf("second call = %q, want %q", again, got)
	}
}

func TestRunIDSourceTagIsSafeForPaths(t *testing.T) {
	for in, want := range map[string]string{"": "manual", "../x y": "xy", "Windows Task": "windowstask", "averyveryverylongsource": "averyveryver"} {
		if got := runIDSourceTag(in); got != want {
			t.Errorf("runIDSourceTag(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestEveryRunnerLogLineNamesTheRun(t *testing.T) {
	t.Setenv("NCC_RUN_ID", "")
	t.Setenv("NCC_RUN_SOURCE", "")
	id := ensureRunID(time.Now())
	var buf bytes.Buffer
	l := runLogContext(zerolog.New(&buf).With()).Logger()
	l.Info().Msg("one")
	l.Warn().Str("cluster", "c1").Msg("two")
	for _, line := range strings.Split(strings.TrimSpace(buf.String()), "\n") {
		var m map[string]interface{}
		if err := json.Unmarshal([]byte(line), &m); err != nil {
			t.Fatal(err)
		}
		if m["run_id"] != id {
			t.Fatalf("line without the run id: %s", line)
		}
	}
}

func TestCronRunsAreTaggedAsScheduled(t *testing.T) {
	for _, lock := range []bool{false, true} {
		line := buildCronScheduleLine("*/30 * * * *", "/opt/ncc/ncc-orchestrator --config /opt/ncc/config.yaml", "/opt/ncc/logs/scheduler.log", "# ncc", lock)
		if !strings.Contains(line, "NCC_RUN_SOURCE=scheduled /opt/ncc/ncc-orchestrator") {
			t.Fatalf("lock=%v: %s", lock, line)
		}
	}
}
