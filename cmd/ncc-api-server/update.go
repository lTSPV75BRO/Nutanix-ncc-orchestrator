package main

import (
	"encoding/json"
	"net/http"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"
)

// targetVersionPattern bounds the optional target-version hint the UI may pass
// for an in-app update. We accept a semver-ish tag (digits/dots, optional
// pre-release/build suffix) and reject anything else before shelling out, so
// the value can never be mistaken for a flag or smuggle extra arguments.
var targetVersionPattern = regexp.MustCompile(`^v?[0-9]+(\.[0-9]+){0,2}([-+][0-9A-Za-z.\-]+)?$`)

// Software-update phases reported to the UI while an in-app update runs.
const (
	updPhaseIdle      = "idle"
	updPhaseBackingUp = "backing_up"
	updPhaseUpdating  = "updating"
	updPhaseRestart   = "restarting"
	updPhaseDone      = "done"
	updPhaseError     = "error"
	// updPhaseSupervised: the backup is done and the supervisor carries out
	// the rest (install, restart, health checks, automatic rollback); its
	// progress is in run/v2-upgrade-state.json, reported as "upgrade".
	updPhaseSupervised = "supervised"
)

// updateJobState tracks a single in-flight in-app update across requests. The
// api-server is a singleton process, so package-level state guarded by a mutex
// is sufficient and avoids threading new fields through apiServer. The state is
// intentionally in-memory: once the update reaches the restart phase this very
// process is replaced, by which point the UI is already in "reconnecting" mode.
type updateJobState struct {
	mu         sync.Mutex
	inProgress bool
	phase      string
	message    string
	errMsg     string
	target     string
	backupPath string
	// requestID is the id of the upgrade handed over to the supervisor or
	// the update helper (its job in run/v2-upgrade-state.json has the same
	// id), so the dashboard knows when that job has taken over.
	requestID  string
	startedAt  time.Time
	finishedAt time.Time
}

var updateJob = &updateJobState{phase: updPhaseIdle}

func (j *updateJobState) snapshot() map[string]interface{} {
	j.mu.Lock()
	defer j.mu.Unlock()
	m := map[string]interface{}{
		"in_progress": j.inProgress,
		"phase":       j.phase,
		"message":     j.message,
	}
	if j.errMsg != "" {
		m["error"] = j.errMsg
	}
	if j.target != "" {
		m["target_version"] = j.target
	}
	if j.backupPath != "" {
		m["backup_path"] = j.backupPath
	}
	if j.requestID != "" {
		m["request_id"] = j.requestID
	}
	if !j.startedAt.IsZero() {
		m["started_at"] = j.startedAt.UTC().Format(time.RFC3339)
	}
	if !j.finishedAt.IsZero() {
		m["finished_at"] = j.finishedAt.UTC().Format(time.RFC3339)
	}
	return m
}

func (j *updateJobState) set(phase, message string) {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.phase = phase
	j.message = message
}

func (j *updateJobState) fail(message string) {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.inProgress = false
	j.phase = updPhaseError
	j.errMsg = message
	j.finishedAt = time.Now()
}

// tryBegin claims the job for a new run, returning false if one is already
// running.
func (j *updateJobState) tryBegin(target string) bool {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.inProgress {
		return false
	}
	j.inProgress = true
	j.phase = updPhaseBackingUp
	j.message = "Taking a pre-update backup…"
	j.errMsg = ""
	j.target = target
	j.backupPath = ""
	j.requestID = ""
	j.startedAt = time.Now()
	j.finishedAt = time.Time{}
	return true
}

// updateApplyRequest is the optional JSON body for POST .../update/apply.
//
// Checksum verification is intentionally NOT exposable over the network: the
// orchestrator always verifies downloaded assets against the release
// checksums.txt. The air-gapped/mirrored bypass remains a local CLI-only flag
// so a compromised admin session can't install an unverified release.
type updateApplyRequest struct {
	TargetVersion string `json:"target_version,omitempty"`
	// ReplaceEdited: replace service definitions edited on this host instead
	// of keeping them (the update helper only).
	ReplaceEdited bool `json:"replace_edited,omitempty"`
}

// handleUpdateCheck (GET /api/v1/settings/update) reports the current version,
// the latest available release in the supported track, and whether an update is
// available — by shelling out to the orchestrator's `update --check`. While an
// in-app update is running it skips the (networked) check and returns the live
// job status so the UI can poll progress. Admin-only via the /settings/ prefix.
func (s *apiServer) handleUpdateCheck(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeJSON(w, http.StatusMethodNotAllowed, envelope{Success: false, Error: "method not allowed"})
		return
	}
	// Turned off: answer without contacting the release server at all.
	if !s.loadFeatureFlags().UpdateChecks {
		writeJSON(w, http.StatusOK, envelope{Success: true, Data: map[string]interface{}{
			"current_version": Version,
			"supported":       false,
			"disabled":        true,
			"job":             updateJob.snapshot(),
		}})
		return
	}
	// A self-update requires a real built orchestrator binary; the `go run`
	// dev fallback can't replace itself.
	supported := true
	if base := s.orchestratorBaseCommand(); len(base) == 0 || base[0] == "go" {
		supported = false
	}
	data := map[string]interface{}{
		"current_version":     Version,
		"supported":           supported,
		"job":                 updateJob.snapshot(),
		"supervised_upgrades": s.supervisorSupports("upgrade") || s.handStartedStack(),
	}
	if up := s.readUpgradeJob(); up != nil {
		data["upgrade"] = up
	}
	if offer := s.readRollbackOffer(time.Now()); offer != nil {
		data["rollback"] = offer
	}

	updateJob.mu.Lock()
	busy := updateJob.inProgress
	updateJob.mu.Unlock()
	if up := s.readUpgradeJob(); up != nil && upgradeJobActive(up) {
		busy = true
	}

	// The networked release check only runs when explicitly requested
	// (?check=1) and no update is in progress. Plain GETs are a cheap status
	// poll the UI can call frequently without hitting GitHub on every render.
	q := r.URL.Query().Get("check")
	wantCheck := q != "" && q != "0" && q != "false"
	if !wantCheck {
		// The last daily lookup (the update banner's), so the page shows a
		// newer version without a new request to the release server.
		if res := s.cachedUpdateLookup(); res != nil {
			data["latest_version"] = strings.TrimPrefix(strings.TrimSpace(res.Latest), "v")
			data["update_available"] = res.Available
			data["checked_at"] = res.CheckedAt.UTC().Format(time.RFC3339)
		}
	}
	if busy {
		data["check_skipped"] = "update in progress"
	} else if wantCheck && !supported {
		data["check_error"] = "in-app update requires a built ncc-orchestrator binary (not the dev `go run` fallback)"
	} else if wantCheck {
		out, err := s.runOrchestrator([]string{"update", "--check", "--json"}, 40*time.Second)
		// Prefer the machine-readable sentinel line; fall back to scraping the
		// human-readable output for older orchestrator binaries that predate
		// `--json`.
		if !parseUpdateCheckJSON(out, data) {
			parseUpdateCheck(out, data)
		}
		if err != nil {
			data["check_error"] = "could not check for updates: " + firstNonEmptyLine(out, err.Error())
		} else {
			// Cache the result so /metrics can expose update-availability
			// without re-running the slow subprocess at scrape time.
			avail, _ := data["update_available"].(bool)
			latest, _ := data["latest_version"].(string)
			s.setUpdateCheck(avail, latest)
			// A manual check also counts as the banner's daily lookup.
			s.recordUpdateNotice(updateNoticeFromCheck(data))
		}
	}
	writeJSON(w, http.StatusOK, envelope{Success: true, Data: data})
}

// setUpdateCheck caches the most recent update-availability result for /metrics.
func (s *apiServer) setUpdateCheck(available bool, latest string) {
	s.updateCheckMu.Lock()
	s.updateCheckAt = time.Now().UTC()
	s.updateCheckAvailable = available
	s.updateLatestVersion = strings.TrimSpace(latest)
	s.updateCheckMu.Unlock()
}

// updateCheckSnapshot returns the cached update-check result and the time it was
// taken (zero time when no check has run yet).
func (s *apiServer) updateCheckSnapshot() (available bool, latest string, at time.Time) {
	s.updateCheckMu.RLock()
	defer s.updateCheckMu.RUnlock()
	return s.updateCheckAvailable, s.updateLatestVersion, s.updateCheckAt
}

// updateCheckJSONPrefix mirrors the orchestrator's sentinel for the
// machine-readable `update --check --json` result line.
const updateCheckJSONPrefix = "NCC_UPDATE_JSON "

// parseUpdateCheckJSON looks for the sentinel-prefixed JSON line emitted by
// `update --check --json` in the (combined stdout+stderr) output and folds it
// into data. It returns true when a well-formed result was found, so the
// caller can skip the brittle text-scraping fallback.
func parseUpdateCheckJSON(out string, data map[string]interface{}) bool {
	for _, line := range strings.Split(out, "\n") {
		line = strings.TrimSpace(line)
		if !strings.HasPrefix(line, updateCheckJSONPrefix) {
			continue
		}
		payload := strings.TrimSpace(strings.TrimPrefix(line, updateCheckJSONPrefix))
		var parsed struct {
			CurrentVersion  string `json:"current_version"`
			LatestVersion   string `json:"latest_version"`
			LatestOverall   string `json:"latest_overall"`
			UpdateAvailable bool   `json:"update_available"`
			HasPackage      bool   `json:"has_package"`
			CheckDegraded   bool   `json:"check_degraded"`
			CheckError      string `json:"check_error"`
		}
		if err := json.Unmarshal([]byte(payload), &parsed); err != nil {
			return false
		}
		if parsed.CurrentVersion != "" {
			data["current_version"] = parsed.CurrentVersion
		}
		if parsed.LatestVersion != "" {
			data["latest_version"] = parsed.LatestVersion
		}
		if parsed.LatestOverall != "" {
			data["latest_overall"] = parsed.LatestOverall
		}
		data["update_available"] = parsed.UpdateAvailable
		data["has_package"] = parsed.HasPackage
		if parsed.CheckDegraded {
			data["check_degraded"] = true
		}
		if parsed.CheckError != "" {
			data["check_error"] = parsed.CheckError
		}
		return true
	}
	return false
}

// parseUpdateCheck extracts version/availability info from `update --check`
// human-readable output into data (best-effort; the raw text is also included).
func parseUpdateCheck(out string, data map[string]interface{}) {
	data["raw"] = strings.TrimSpace(out)
	available := strings.Contains(out, "Update available")
	data["update_available"] = available
	for _, line := range strings.Split(out, "\n") {
		line = strings.TrimSpace(line)
		switch {
		case strings.HasPrefix(line, "Current version:"):
			data["current_version"] = strings.TrimSpace(strings.TrimPrefix(line, "Current version:"))
		case strings.HasPrefix(line, "Selected release:"):
			v := strings.TrimSpace(strings.TrimPrefix(line, "Selected release:"))
			data["latest_version"] = strings.TrimPrefix(v, "v")
		case strings.HasPrefix(line, "Update available in track:"):
			// "Update available in track: X -> Y"
			if idx := strings.LastIndex(line, "->"); idx != -1 {
				data["latest_version"] = strings.TrimPrefix(strings.TrimSpace(line[idx+2:]), "v")
			}
		}
	}
	if !available {
		if _, ok := data["latest_version"]; !ok {
			if cv, ok := data["current_version"]; ok {
				data["latest_version"] = cv
			}
		}
	}
}

func firstNonEmptyLine(primary, fallback string) string {
	for _, line := range strings.Split(primary, "\n") {
		if t := strings.TrimSpace(line); t != "" {
			return t
		}
	}
	return fallback
}

// handleUpdateApply (POST /api/v1/settings/update/apply) starts an in-app
// update: it takes a pre-update backup, applies the package update (orchestrator
// + api + ui binaries + frontend, checksum-verified), and then restarts the
// stack so the new versions load. The work runs in the background and the UI
// polls GET /api/v1/settings/update for phase transitions; this handler returns
// 202 once the job is accepted. Admin-only via the /settings/ prefix.
func (s *apiServer) handleUpdateApply(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, envelope{Success: false, Error: "method not allowed"})
		return
	}
	if !s.loadFeatureFlags().UpdateChecks {
		writeFeatureDisabled(w, "Checking for updates")
		return
	}
	if err := s.capabilities.RejectHostOperation("in-place software updates"); err != nil {
		writeJSON(w, http.StatusConflict, envelope{
			Success:   false,
			Error:     err.Error() + "; update the container image and roll out the Deployment",
			ErrorCode: "NCC_KUBERNETES_IMMUTABLE_UPDATE",
		})
		return
	}

	// A self-update needs a real built binary; reject the dev `go run` fallback
	// up front so we never half-apply.
	if base := s.orchestratorBaseCommand(); len(base) == 0 || base[0] == "go" {
		writeJSON(w, http.StatusNotImplemented, envelope{Success: false, Error: "in-app update requires a built ncc-orchestrator binary"})
		return
	}

	var req updateApplyRequest
	if r.Body != nil {
		// Body is optional; ignore decode errors for an empty/whitespace body.
		_ = json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096)).Decode(&req)
	}
	req.TargetVersion = strings.TrimSpace(req.TargetVersion)
	if req.TargetVersion != "" && !targetVersionPattern.MatchString(req.TargetVersion) {
		writeJSON(w, http.StatusBadRequest, envelope{Success: false, Error: "invalid target_version (expected a version like 2.1.0)", ErrorCode: "NCC_API_INVALID_INPUT"})
		return
	}

	// Restarting the API ends the runs it is driving.
	if s.hasInFlightRuns() {
		writeJSON(w, http.StatusConflict, envelope{Success: false, Error: "a run is in progress; update when it finishes"})
		return
	}
	if up := s.readUpgradeJob(); up != nil && upgradeJobActive(up) {
		writeJSON(w, http.StatusConflict, envelope{Success: false, Error: "an upgrade is still in progress (" + up.Phase + ")"})
		return
	}

	if !updateJob.tryBegin(req.TargetVersion) {
		writeJSON(w, http.StatusConflict, envelope{Success: false, Error: "an update is already in progress", Data: updateJob.snapshot()})
		return
	}

	supervised := s.supervisorSupports("upgrade") || s.handStartedStack()
	requestedBy := ""
	if p, ok := principalFromContext(r.Context()); ok {
		requestedBy = p.subject
	}
	s.audit(r, "settings.update", true, map[string]interface{}{
		"target_version": req.TargetVersion,
		"supervised":     supervised,
	})

	go s.runUpdateJob(req, supervised, requestedBy)

	msg := "Update started: taking a backup, applying the update, then restarting the stack. This page will reconnect when the new version is live."
	if supervised {
		msg = "Update started: a backup is taken, the new version is installed and the services are checked. If they do not come back healthy, the previous version is put back automatically."
	}
	writeJSON(w, http.StatusAccepted, envelope{Success: true, Message: msg, Data: updateJob.snapshot()})
}

// runUpdateJob performs backup -> update -> detached restart, advancing the
// shared job state through each phase. It is launched in its own goroutine.
func (s *apiServer) runUpdateJob(req updateApplyRequest, supervised bool, requestedBy string) {
	installDir := s.maintenanceInstallDir()

	// 1. Pre-update backup. We refuse to apply the update if the backup fails,
	//    since the whole point is to have a rollback point first.
	backupDir := filepath.Join(installDir, "backups")
	if err := mkdirPrivate(backupDir); err != nil {
		s.updateFailedTotal.Add(1)
		updateJob.fail("could not create backup directory: " + err.Error())
		return
	}
	stamp := time.Now().UTC().Format("20060102T150405Z")
	// Seal the rollback point at rest when a backup key is configured, so the
	// pre-update secrets bundle isn't left plaintext on disk. v2-backup reads the
	// key from the inherited NCC_BACKUP_* environment; rollback (v2-restore) picks
	// up the same key the same way, so the auto-restore stays transparent.
	encrypt := backupKeyConfigured()
	if !encrypt && backupEncryptionRequired() {
		s.updateFailedTotal.Add(1)
		updateJob.fail("pre-update backup must be encrypted but no server-side backup key is configured (set NCC_BACKUP_KEY_FILE, NCC_BACKUP_KEY, or NCC_BACKUP_PASSPHRASE on the API server; rollback uses the same key). The update was not applied.")
		return
	}
	backupName := "pre-update-" + stamp + backupFileSuffix
	if encrypt {
		backupName = "pre-update-" + stamp + backupEncSuffix
	}
	backupPath := filepath.Join(backupDir, backupName)
	updateJob.set(updPhaseBackingUp, "Taking a pre-update backup of configuration and the current software version…")
	backupArgs := []string{"v2-backup", "--install-dir", installDir, "--output-file", backupPath, "--include-stack"}
	if encrypt {
		backupArgs = append(backupArgs, "--encrypt")
	}
	if out, err := s.runOrchestrator(backupArgs, 5*time.Minute); err != nil {
		s.updateFailedTotal.Add(1)
		s.notifyOperationalFailure("backup_failure", "NCC pre-update backup failed — update aborted", map[string]interface{}{
			"error":   firstNonEmptyLine(out, err.Error()),
			"encrypt": encrypt,
		})
		updateJob.fail("pre-update backup failed (update not applied): " + firstNonEmptyLine(out, err.Error()))
		return
	}
	updateJob.mu.Lock()
	updateJob.backupPath = backupPath
	updateJob.mu.Unlock()

	if supervised {
		// 2'. Hand over to the supervisor, or (no supervisor) to a process of its
		// own. Either outlives this server and brings in the update helper.
		handOver := s.requestSupervisedUpgrade
		if !s.supervisorSupports("upgrade") {
			handOver = s.startHandStartedUpgrade
		}
		updateJob.mu.Lock()
		updateJob.requestID = stamp
		updateJob.message = "Backup saved. Handing the update over…"
		updateJob.mu.Unlock()
		if err := handOver(upgradeRequest{
			ID:            stamp,
			TargetVersion: req.TargetVersion,
			BackupPath:    backupPath,
			RequestedBy:   requestedBy,
			RequestedAt:   time.Now().UTC().Format(time.RFC3339),
			ReplaceEdited: req.ReplaceEdited,
		}); err != nil {
			s.updateFailedTotal.Add(1)
			updateJob.fail("could not hand the update over (a pre-update backup was saved as " + filepath.Base(backupPath) + "): " + err.Error())
			return
		}
		updateJob.mu.Lock()
		updateJob.inProgress = false
		updateJob.phase = updPhaseSupervised
		updateJob.message = "Backup saved. The update is being installed."
		updateJob.finishedAt = time.Now()
		updateJob.mu.Unlock()
		return
	}

	// 2. Apply the package update (downloads, checksum-verifies, installs all
	//    stack binaries + frontend, and self-replaces the orchestrator).
	updateJob.set(updPhaseUpdating, "Downloading and installing the update…")
	args := []string{"update"}
	if req.TargetVersion != "" {
		args = append(args, "--target-version", req.TargetVersion)
	}
	// Programs only: this server restarts the stack itself below.
	out, err := s.runOrchestratorEnv(args, 12*time.Minute, []string{"NCC_UPDATE_PROGRAMS_ONLY=1"})
	if err != nil {
		s.updateFailedTotal.Add(1)
		updateJob.fail("update failed and was not applied (a pre-update backup was saved as " + filepath.Base(backupPath) + "): " + redactPaths(firstNonEmptyLine(lastErrorLine(out), err.Error())))
		return
	}
	// "Already on the latest version" is a success with nothing to restart.
	if strings.Contains(out, "already on the latest version") || strings.Contains(out, "No upgrade needed") {
		updateJob.mu.Lock()
		updateJob.inProgress = false
		updateJob.phase = updPhaseDone
		updateJob.message = "Already on the latest version — nothing to update."
		updateJob.finishedAt = time.Now()
		updateJob.mu.Unlock()
		return
	}

	// An update was actually installed at this point (the "already latest" and
	// error paths returned above), so count it before the restart replaces us.
	s.updateAppliedTotal.Add(1)

	// 3. Restart the stack (detached) so the freshly-installed api/ui binaries
	//    and frontend take effect. This kills and re-launches this process.
	updateJob.set(updPhaseRestart, "Update installed. Restarting the stack to load the new version…")
	if !s.spawnDetachedRestart(installDir) {
		updateJob.mu.Lock()
		updateJob.inProgress = false
		updateJob.phase = updPhaseDone
		updateJob.message = "Update installed, but an automatic restart is unavailable. Restart the stack (v2-restart) to load the new version."
		updateJob.finishedAt = time.Now()
		updateJob.mu.Unlock()
		return
	}
	// Leave inProgress true: the restart will replace this process shortly.
}

// lastErrorLine returns the most relevant line of orchestrator output for an
// error message: the last line mentioning an error, else the last non-empty
// line. (The first line is usually a progress message such as "Downloading…".)
func lastErrorLine(out string) string {
	lines := strings.Split(out, "\n")
	for i := len(lines) - 1; i >= 0; i-- {
		l := strings.TrimSpace(lines[i])
		low := strings.ToLower(l)
		if l != "" && (strings.Contains(low, "error") || strings.Contains(low, "failed") || strings.Contains(low, "denied") || strings.Contains(low, "refus")) {
			return l
		}
	}
	for i := len(lines) - 1; i >= 0; i-- {
		if l := strings.TrimSpace(lines[i]); l != "" {
			return l
		}
	}
	return ""
}
