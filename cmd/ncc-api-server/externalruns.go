package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"time"

	"goncc/internal/procutil"
)

// This file lets the api-server surface orchestrator runs it did NOT spawn —
// chiefly systemd-timer / cron *scheduled* runs — in its Active Runs view.
// Those runs are launched directly by the OS scheduler, bypassing the run
// manager, so without this they were invisible while running (and only
// appeared in the Runs table afterward, once run-history archived them).
//
// The orchestrator writes a tiny per-pid heartbeat file
// (.ncc-run-active-<pid>.json) into the output dir for the lifetime of every
// run. We read those, drop any whose pid is dead (cleaning up the stale file)
// or that belong to a run the manager already tracks, and present the rest as
// synthetic "running" entries tagged with their source.

type runHeartbeat struct {
	PID       int      `json:"pid"`
	RunID     string   `json:"run_id,omitempty"` // 2.4.1+: the id in its log lines and run-summary.json
	StartedAt string   `json:"started_at"`
	Clusters  []string `json:"clusters"`
	Source    string   `json:"source"`
	Host      string   `json:"host,omitempty"` // 2.4.1+: the runner's host name (on Kubernetes, its pod)
}

// foreignHeartbeatStaleAfter is how long a heartbeat from another host may go
// untouched before it counts as gone. Runners touch theirs every 30 seconds
// (older runners never do, so theirs expire this long after they start).
const foreignHeartbeatStaleAfter = 3 * time.Minute

// localHostName is this machine's (pod's) host name; tests replace it.
var localHostName = func() string {
	h, _ := os.Hostname()
	return strings.TrimSpace(h)
}

// heartbeatForeign reports whether a heartbeat was written on another host,
// where its process ID cannot be looked up.
func heartbeatForeign(hb runHeartbeat, kubernetes bool) bool {
	host := strings.TrimSpace(hb.Host)
	if host == "" {
		return kubernetes
	}
	return !strings.EqualFold(host, localHostName())
}

// heartbeatAlive reports whether the run behind a heartbeat is still going.
// A process ID only means something on the host that wrote it: on Kubernetes
// the runner pod's PID 1 is this API server's PID 1. So a heartbeat from
// another host (or one without a host, written by a runner older than 2.4.1,
// while this server runs on Kubernetes) is alive while it is being touched.
func heartbeatAlive(hb runHeartbeat, modTime, now time.Time, kubernetes bool) bool {
	if heartbeatForeign(hb, kubernetes) {
		return now.Sub(modTime) < foreignHeartbeatStaleAfter
	}
	return processAlive(hb.PID) && processLooksLikeOrchestrator(hb.PID)
}

// processAlive reports whether pid refers to a live process; a permission
// error still means the process exists. The former signal-0 probe always
// failed on Windows, which deleted the heartbeat of every running scheduled
// run there and hid it from Active Runs.
func processAlive(pid int) bool {
	return procutil.Exists(pid)
}

// processCmdline reads the process command line for pid from /proc. It returns
// empty when unavailable (non-Linux or insufficient permissions).
var processCmdline = func(pid int) string {
	if pid <= 0 {
		return ""
	}
	b, err := os.ReadFile(filepath.Join("/proc", strconv.Itoa(pid), "cmdline"))
	if err != nil || len(b) == 0 {
		return ""
	}
	// cmdline is NUL-separated.
	return strings.ReplaceAll(string(b), "\x00", " ")
}

// processLooksLikeOrchestrator checks whether pid appears to be an
// ncc-orchestrator process. This avoids stale heartbeat false positives when a
// dead run's pid gets reused by an unrelated process.
func processLooksLikeOrchestrator(pid int) bool {
	cmd := strings.ToLower(strings.TrimSpace(processCmdline(pid)))
	if cmd == "" {
		// On Linux we expect /proc/<pid>/cmdline to exist for live processes.
		// If it is unreadable/empty, fail closed to avoid stale-heartbeat ghosts.
		if runtime.GOOS == "linux" {
			return false
		}
		return true // non-Linux compatibility fallback
	}
	// The program itself, not an argument: the API server's own command line
	// names the orchestrator (--orchestrator-bin) and has --config-path.
	fields := strings.Fields(cmd)
	if len(fields) == 0 || !strings.Contains(filepath.Base(strings.ReplaceAll(fields[0], "\\", "/")), "ncc-orchestrator") {
		return false
	}
	// Exclude the long-lived stack supervisor process. A stale heartbeat pid
	// reused by supervisor would otherwise look "alive" forever in Active Runs.
	if strings.Contains(cmd, "v2-supervise") {
		return false
	}
	// Real run invocations include run-oriented flags such as --config.
	return strings.Contains(cmd, "--config")
}

// externalActiveRuns returns synthetic active-run entries for orchestrator runs
// not managed by this api-server (managedPIDs are the pids it owns). Entry shape
// matches activeRunsSnapshot so the UI renders them uniformly.
func (s *apiServer) externalActiveRuns(managedPIDs map[int]bool) []map[string]interface{} {
	dir := s.absPath(s.outputDir)
	matches, _ := filepath.Glob(filepath.Join(dir, ".ncc-run-active-*.json"))
	var out []map[string]interface{}
	for _, m := range matches {
		info, err := os.Stat(m)
		if err != nil {
			continue
		}
		b, err := os.ReadFile(m)
		if err != nil {
			continue
		}
		var hb runHeartbeat
		if err := json.Unmarshal(b, &hb); err != nil || hb.PID <= 0 {
			continue
		}
		if !heartbeatAlive(hb, info.ModTime(), time.Now(), s.capabilities.Kubernetes) {
			_ = os.Remove(m) // a crashed run, or its pid reused by another process
			continue
		}
		if managedPIDs[hb.PID] && !heartbeatForeign(hb, s.capabilities.Kubernetes) {
			continue // already shown as a manager-owned run
		}
		started, _ := time.Parse(time.RFC3339, hb.StartedAt)
		elapsed := 0
		if !started.IsZero() {
			elapsed = int(time.Since(started).Round(time.Second).Seconds())
		}
		source := strings.TrimSpace(hb.Source)
		if source == "" {
			source = "external"
		}
		stamp := hb.StartedAt
		if !started.IsZero() {
			stamp = started.UTC().Format("20060102T150405Z")
		}
		id := strings.TrimSpace(hb.RunID)
		if id == "" {
			id = source + "-" + stamp
		}
		entry := map[string]interface{}{
			"id":           id,
			"status":       "running",
			"source":       source,
			"started_at":   hb.StartedAt,
			"elapsed_sec":  elapsed,
			"clusters":     hb.Clusters,
			"all_clusters": len(hb.Clusters) == 0,
			"live_output":  s.schedulerLogTail(),
			"external":     true,
		}
		out = append(out, entry)
	}
	return out
}

// schedulerLogTail returns the last few KB of the scheduler log so the Active
// Runs view can show recent output for an in-progress scheduled run (which has
// no live stdout pipe into the api-server).
func (s *apiServer) schedulerLogTail() string {
	logPath := ""
	if st, err := s.loadSchedule(); err == nil {
		logPath = strings.TrimSpace(st.LogPath)
	}
	if logPath == "" {
		logPath = filepath.Join("logs", "ncc-scheduler.log")
	}
	abs := s.absPath(logPath)
	f, err := os.Open(abs)
	if err != nil {
		return "Scheduled run in progress (no scheduler log yet at " + abs + ")."
	}
	defer f.Close()
	const tailBytes = 8000
	info, err := f.Stat()
	if err != nil {
		return "Scheduled run in progress."
	}
	start := int64(0)
	if info.Size() > tailBytes {
		start = info.Size() - tailBytes
	}
	buf := make([]byte, info.Size()-start)
	if _, err := f.ReadAt(buf, start); err != nil && len(buf) == 0 {
		return "Scheduled run in progress."
	}
	text := string(buf)
	// Drop a partial first line when we seeked into the middle of the file.
	if start > 0 {
		if i := strings.IndexByte(text, '\n'); i >= 0 {
			text = text[i+1:]
		}
	}
	return strings.TrimSpace(text)
}
