# Changelog

All notable changes to the Nutanix NCC Orchestrator are documented here.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

**Release checklist (for maintainers):** Ensure [`VERSION`](VERSION) matches the intended tag; default `main.Version` in code is `2.4.0` when not set via ldflags. Run `go vet ./...`, `go test -race ./...`, and `go build ./...` (and `go build ./cmd/ncc-mcp-server`). Confirm `k8s/` and `helm/` image tags match `VERSION`. Tag `v2.4.0` and create a GitHub release using the matching `RELEASE_NOTES_v*.md`; attach `ncc-orchestrator-*` standalone binaries, `ncc-v2-stack-*` archives, and `checksums.txt` only — **do not** attach standalone `ncc-api-server-*` / `ncc-ui-server-*` binaries (the v1.x self-updater would silently mis-select them; see [2.0.0] known-issue note below and the v2.0.1 selector fix).

---

## [Unreleased]

## [2.4.1] - 2026-12-04

### Fixed

- **Finished runner pods no longer show as running on Kubernetes.** A runner
  pod killed mid-run left its heartbeat on the shared volume; it named PID 1,
  which in the API pod is the API server, so Active Runs listed the run as
  running for ever. Heartbeats now carry the host and are refreshed every 30
  seconds, one from another host counts as gone after 3 minutes without a
  refresh, and the process check looks at the program name only.
- **Phone findings cards fit at 320 px.** The card's top row wraps instead of
  pushing the KB link past the screen edge (WCAG 1.4.10 reflow test).
- **Every runner log line has a `run_id`.** Scheduled runs (systemd timer,
  cron, Windows task) and runs started by hand had none, and lines logged
  before the log file was opened had no run context at all. The runner now
  makes an id when none is given (`<UTC time>-<source>-<pid>`), uses it on
  every line, in its heartbeat and in `run-summary.json`, so Active Runs and
  History show one id from start to finish.
- **Cron runs count as scheduled.** Cron entries set
  `NCC_RUN_SOURCE=scheduled` like the systemd timer, so the dashboard no
  longer labels them as manual runs (re-create the schedule to update an
  existing entry).
- **Ubuntu systemd schedules show as installed without cron.** Automatic
  schedule detection now continues to check systemd timers when `crontab` is
  unavailable, instead of reporting an installed timer as missing.
- **Scheduler outcome reflects the latest run.** An older failure in the
  scheduler log no longer overrides a newer successful run in the dashboard.
- **Runner logs include useful history.** The runner-log endpoint now returns
  up to 4 MiB instead of a 64 KiB tail, so large structured entries no longer
  leave the dashboard showing only a few lines.
- **Prism Central discovery uses canonical credentials.** Cluster Groups and
  other API discovery flows now honor `runner.credentials.username` and
  `runner.credentials.password` from schema-version 1 configuration files.

- **Updates show as one update again.** The backup, the hand-over and the
  update helper's work appear as one set of steps on Updates & backups, instead
  of a separate "update in progress" alert next to the helper's progress. The
  "Update available" offer is hidden while an update runs, the page follows the
  API server's restart and reloads on the new version, and the component
  versions refresh afterwards. The API server reports the id of the upgrade it
  handed over (`job.request_id`), so the page knows when the helper has picked
  it up and says so if nothing reports for two minutes.
- **Updates & backups shows the newer release the banner knows about.**
  `GET /api/v1/settings/update` includes the daily cached release lookup
  (`latest_version`, `update_available`, `checked_at`) without asking GitHub,
  so the page and the banner agree before anyone presses Check for updates.

- **Run now works on Kubernetes.** A run started from the web UI or the API
  exited with code 2: the API server runs the orchestrator without the
  CronJob's `--skip-preflight-check`, and the preflight check fails in a pod.
  On Kubernetes the API server now passes the flag itself, and the runner
  honors `runner.execution.skip-preflight-check` from the config file (it only
  read the command-line flag).
- **Findings on a phone.** The findings table needed about 1,060 px and was
  clipped to a short scrolling box on a phone. Below 768 px each finding is a
  card (severity, handling, KB, check, cluster with AOS and NCC, the start of
  the detail), the page scrolls as a whole, the bulk-action bar stays under the
  top bar while scrolling, the pager is compact and the details panel opens
  full width. Phones offer two views, Findings and By check. Desktop is
  unchanged.

### Added

- **Alerts when a sign-in provider is down.** The API server checks AD/LDAP,
  the OpenID Connect provider and the SAML IdP every 5 minutes
  (`--dependency-check-interval`, `NCC_DEPENDENCY_CHECK_INTERVAL`) and alerts
  (`auth_dependency_failure`) after two failed checks in a row, then again when
  it answers (`auth_dependency_recovered`). An expiring SAML certificate and
  clock drift from the IdP alert too. System Health lists the new OpenID
  Connect and SAML IdP checks.
- **More self-healing.** After an outage the OpenID Connect provider is rebuilt
  and the SAML IdP metadata fetched again; the metadata is also refreshed once
  a day, so a rotated IdP certificate is trusted without an admin. AD/LDAP
  logins start at the directory server that answered last and give up on an
  unreachable one after at most 10 seconds, so one domain controller being
  down no longer slows every sign-in.
- **The `doctor` checks run by default.** Outside Kubernetes the API server
  runs them every 6 hours, report only, so a full disk, an expiring
  certificate, stale backups or runs that stopped coming reach the failure
  alerts. `--self-heal-interval 0` or `NCC_SELF_HEAL_INTERVAL=0` turns it off.
- **SAML sign-in button name.** Like OIDC, SAML has a **Sign-in button name**
  (Settings → Access, `button_label` on `/api/v1/settings/sso`, or
  `--saml-button-label` with startup flags), shown as "Sign in with Okta" on
  the sign-in page. `/api/v1/auth/me` and `/api/v1/health` report it as
  `saml_label`.

### Changed

- **Dependencies.** go-oidc 3.22.0, golang-jwt 5.4.0, OpenTelemetry 1.48.0,
  MCP Go SDK 1.9.0, golang.org/x/net 0.63.0; vite 8.4.1, monaco-editor 0.58.0
  and the other frontend minor and patch updates; actions/setup-go 7.1.0 and
  the CodeQL actions. `govulncheck` and `npm audit` report nothing.
- **Version 2.4.1.** All programs, the web UI, the Helm chart, the Kubernetes
  manifests and the installers are stamped 2.4.1.
- **Release binaries keep their symbol table.** Builds use `-w` instead of
  `-w -s`: stripped Go programs are tagged "obfuscated" by malware scanners and
  flagged by machine-learning engines (Microsoft Defender
  `Trojan:Script/Wacatac.C!ml`). The programs are about 8% larger.

## [2.4.0] - 2026-11-28

Release candidates: `2.4.0-rc.1` and `2.4.0-rc.2` (fixes `verify --online`), 2026-11-24; `2.4.0-rc.3` (Linux and Windows hardening, quieter pages), 2026-11-27.

### Security

- **The Linux service no longer runs as root (LIN-02).** The supervisor, API, UI,
  NCC runs, schedules and log maintenance run as the system user `ncc`, with no
  capabilities, `ProtectSystem=strict`, `ProtectHome=read-only`, `PrivateTmp` and
  read-only programs (`systemd-analyze security` 1.6, was 5.9). A root service
  helper (`ncc-orchestrator-ops.path`) applies checked requests for schedules,
  restarts and upgrades. Upgrades move existing root services to `ncc`, schedules
  in root's crontab included, and a rollback puts them back. To keep the root
  service: `v2-install-service --service-user root`, or `NCC_SERVICE_USER=root`
  or `/etc/ncc-orchestrator/service-user` for upgrades.
- **Windows install folder (WIN-05).** `doctor --fix` removes write access for
  ordinary users from the install folder when it holds only this product; for
  shared or system folders it keeps reporting with the `icacls` command to run.
- **Windows permissions tested as SYSTEM (WIN-05).** CI checks that its Windows
  runner is elevated and runs the permission tests elevated and as SYSTEM.
- **Released images are not replaced (REL-10).** `docker-publish.yml` queues runs
  per branch and skips a branch run that is no longer the newest commit or whose
  version is already tagged.

- **Free release signing.** The tag release workflow now builds one coherent
  artifact set, embeds an Ed25519 release public key, signs
  `checksums.txt`, and publishes its detached signature. Linux binaries and
  stack archives also carry GPG signatures and the matching public key.
  Windows and macOS remain checksum- and provenance-verified but unsigned
  until CA-issued publisher identities are available.
- **Release keys are checked before the build (REL-09).** The release job signs a test
  file with both keys and stops if a key, key ID or passphrase is wrong. Ed25519 keys
  made with openssl (PEM) are accepted, and a build with an invalid public key fails
  instead of producing programs that skip signature checks.
- **Windows: a schedule no longer replaces the supervisor task (WIN-06).** Both used
  the task name `ncc-orchestrator`. The default schedule's task is now
  `ncc-orchestrator-schedule`; on an affected host run `v2-install-service` as
  Administrator and save the schedule again. The UI now shows Windows schedules as
  installed.
- **Release candidates (REL-08).** A tag such as `v2.4.0-rc.1` is published as a
  pre-release and never offered to stable installs. An install that runs a candidate is
  offered newer candidates and then the release; others opt in with
  `ncc-orchestrator update --include-prerelease`. A tag must match `VERSION`. Images of a
  candidate do not become `:latest`.
- **Supervisor and doctor (INS-01).** A stopping supervisor leaves the pid file of a
  server started by hand, so restarts from the UI stop it. The scheduler check
  understands `auto`, removed and preview-only schedules.
- **A restore can no longer plant files the server runs (SEC-19).** Files that run,
  or decide what runs (`run/`, other files in `bin/`, scheduler and start scripts,
  `tls/`, certificates and keys, `backups/`), are never taken from a backup. Links are
  refused and a file cannot replace a folder; `--verify-only` lists such files as
  **Protected files**. The supervisor rolls back only to a copy it saved, or to a
  version this server ran. A restore keeps this server's listener, origin, backend and
  HTTPS settings, even empty ones. Scheduler log paths and `log-file` may not name a
  script or program.
- **Program files are restored only as one whole version (SEC-07b).** Mixed or partial
  sets restore data only and say why; `--verify-only` reports **Program files**.
- **The systemd service is sandboxed (LIN-01)**, with the log-maintenance and schedule
  units: no new privileges, kernel settings read-only, fewer capabilities and socket
  types. Existing installs get it from the update helper after the upgrade. Relax a
  setting with `systemctl edit`.
- **Windows file permissions (WIN-02).** `v2-start` and the supervisor limit the token,
  user database, config, secrets, backups, TLS keys and logs to SYSTEM, Administrators
  and the account running the stack, and stop ordinary users writing to `bin`,
  `frontend-dist` and `run`. Access given to specific accounts is kept. The
  `secrets-perms` doctor check reports and repairs it.
- **MCP: the person confirms changes (MCP-1).** Mutating tools ask through MCP
  elicitation when the client supports it (`NCC_MCP_CONFIRM=auto|require|off`, default
  `auto`). Declined or unanswered prompts (2 minutes) refuse the call. The server
  negotiates MCP revisions before 2026-07-28 so that it can ask.
- **Releases are published only after they verify (REL-05).** The workflow attests
  every file, uploads to a draft, verifies, publishes and verifies again; a published
  release is never changed. `scripts/verify-published-release.sh` audits any release.
- **Stronger password hashing (SEC-11).** New password hashes use bcrypt cost
  12 (was 10). Existing accounts are upgraded the next time they sign in; nobody
  is signed out and no password changes. System Health warns when sessions run
  over plain HTTP.
- **`GET /api/v1/metrics/rate-limit` needs a viewer session or token (SEC-10).**
  It was public. Give monitoring that reads it a viewer token.
- **Containers run with a read-only root filesystem (HARD-01)** in the Helm
  chart and `k8s/`: only `/data` and a `/tmp` `emptyDir` are writable. The chart
  sets default CPU and memory requests and the UI pod no longer mounts a service
  account token. For a custom image that writes elsewhere, set
  `readOnlyRootFilesystem: false`.
- **Safer installers (WIN-03).** The cloud-init script no longer deletes an
  existing install (`NCC_FORCE_CLEAN=1` does, on purpose), and both installers
  check the release's build attestation with the GitHub CLI when it is installed
  and signed in (`NCC_VERIFY_ATTESTATION=auto|require|off`).
- **Schedules in `/api/v1/freshness` follow cluster groups (FRESH-01).** A user
  limited to cluster groups sees only environment schedules that cover one of
  their clusters, and the overdue flag counts only those.
- **MCP is API-only with strict auth (SEC-12).** `ncc-mcp-server` no longer
  execs `ncc-orchestrator`. Every tool and resource calls `ncc-api-server`
  with a personal access token (`NCC_MCP_TOKEN`), HMAC proof
  (`ncc-mcp-proof-v1`), and `X-NCC-MCP-Tool`. The process will not start
  without a PAT. HTTP MCP hosts must send the same token as
  `Authorization: Bearer` or `X-API-Token`. `NCC_MCP_API_URL` (default
  `http://127.0.0.1:8081`) is verified on every tool call. Passwords and
  custom schedule commands are refused. Host-only lifecycle (bootstrap,
  install/uninstall service, start/stop stack, password reset) is refused
  over MCP. Each MCP-originated API request is audited as `mcp.call` with
  `channel=mcp` (filter `GET /api/v1/audit?channel=mcp`). When the caller
  used a personal access token the entry includes `pat_id`, `pat_name`,
  and the owning `user`. Failed calls also record `error`, `error_code`,
  and `remediation`.
- **The 2.4.0 stack refuses ncc-mcp-server 2.3.x, including a version
  stamp.** A 2.3.x binary that sets its version to 2.4.0 (ldflags, env, or
  User-Agent) is still refused: access requires a time-bound HMAC proof
  (`ncc-mcp-proof-v1`) keyed by `NCC_MCP_TOKEN`, which only 2.4.0+ source
  mints, plus a PAT the API accepts. Forged proofs return
  `NCC_API_MCP_PROOF_INVALID`. Ordinary API clients and the CLI are unchanged.
- **Restore no longer installs program files this server has never run
  (SEC-07).** A backup's `bin/ncc-*` and `frontend-dist/` files are restored
  only when every one matches a version this server installed or ran before
  (recorded in `.ncc-trusted-stack.json` on start, supervised upgrade and
  every `v2-backup`) or the installed file. Otherwise only data is restored
  and the current version keeps running, so a crafted backup can no longer
  run its own code on the host after the restart. Update rollback points are
  covered automatically. `v2-restore --trust-stack` (command line only)
  restores them anyway; the ledger is never backed up or restored.
- **`GITHUB_TOKEN` is sent only to GitHub.** The update check attached the
  token to any URL containing "github"; it now requires HTTPS and a
  `github.com` or `githubusercontent.com` host.
- Prism Central discovery responses are capped at 64 MiB per page; the SAML
  clock-skew check no longer follows redirects; run ids containing a
  backslash are rejected.
- **Certificate pins hold on resumed TLS sessions.** `pin-sha256` is now
  checked in `VerifyConnection`, which runs on every handshake, instead of
  `VerifyPeerCertificate`, which a resumed session skips.
- **Helm chart NetworkPolicies and PodDisruptionBudgets**, matching `k8s/`:
  default-deny ingress, the UI port open, the API reachable only from UI
  pods (`networkPolicy.*`), and a PDB per component with more than one
  replica (`podDisruptionBudget.*`). Both are on by default. The egress
  policy is opt-in (`networkPolicy.egress.enabled`) because it must also
  allow your LDAP, webhook and Kubernetes API destinations; with Cilium the
  Kubernetes API rule is added automatically.
- **CI:** a gosec job (high severity and confidence; reviewed exceptions are
  marked `#nosec` with a reason) and gitleaks over the full history
  (reviewed false positives in `.gitleaksignore`). Workflow checkouts no
  longer keep the job token, and every action is pinned by commit SHA.

### Added

- **Update helper.** Upgrades are carried out from outside the service: the new version's
  helper is installed and tested first, then replaces the whole stack, including the
  supervisor, and brings service, schedule and log timer definitions up to date. It puts
  everything back when the result is not healthy, also after a crash or reboot. Works with
  systemd, the Windows Task Scheduler, launchd and `v2-start --detach`.
  - **Roll back** to the previous version for 24 hours (UI, `upgrade --rollback`, API).
  - `ncc-orchestrator upgrade` with `--plan`, `--status`, `--to`, and `--bundle` for hosts
    without internet access. The update dialog shows what changes on the host.
  - Hosts from 2.3.x and earlier are brought up by 2.4.0 itself after it starts (once, when
    idle, with rollback): they get the sandboxed service, the new supervisor and the log
    timer. Turn off with `NCC_UPGRADE_ADOPT=0`. Lines added to a unit by hand are kept.
  - Runs cannot start during an upgrade; the result is in the audit log.
  - Helm: `helm upgrade` pulls and starts the new images before anything changes and then
    waits until the API and UI run the new version (`upgradeCheck`). With `--atomic` a
    failed check brings the previous revision back. Kustomize: `k8s/upgrade-check-job.yaml`.
  - Releases publish `upgrade-manifest.json`, listed in the signed checksums.
- **Update banner.** Admins see "Version X is available" above every page, with a link
  to Updates & backups. Dismissing it hides it until a newer version comes out. The API
  server looks the release up at most once a day (an hour after a failed lookup), keeps
  the result in `.ncc-update-check.json` so restarts don't ask again, and answers
  `GET /api/v1/settings/update/notice` from it. A manual check counts as that day's
  lookup. Off with **Settings → Features → Update checks**.
- **Upgrades without internet access.** New guide
  [`docs/setup/OFFLINE_UPGRADES.md`](docs/setup/OFFLINE_UPGRADES.md) and an
  **Integrations** guide in the app: which four files to carry in, checking them,
  `upgrade --bundle`, rollback, and Kubernetes with an internal registry.
- **Sign-in guides in Integrations.** Step-by-step guides for Active Directory / LDAP,
  OpenID Connect, SAML and cluster access by team, under a new **Sign-in** category.
  The OpenID Connect and SAML guides show this dashboard's redirect URI, entity ID and
  reply URL, ready to copy into the identity provider.
- **MCP import and agent skill.** Copy-paste host configs in `examples/mcp/`
  (Cursor, Claude Desktop), `examples/mcp/forward-api.sh` for HTTP APIs behind
  a loopback tunnel, and `skills/ncc-mcp/` (linked from `.cursor/skills/ncc-mcp`)
  so assistants summarize findings and refuse secrets/`APPLY` by default.
  See [`docs/MCP_SERVER.md`](docs/MCP_SERVER.md#import-in-five-minutes).
- **MCP red-team gates.** `run_ncc` and `replay_reports` require
  `NCC_MCP_ALLOW_MUTATIONS` and `confirm=APPLY`. MCP refuses
  `insecure_skip_verify`, HTTP/userinfo Prism URLs, path traversal in
  report/run ids, API-URL credentials/query/fragment, and open-redirect
  `callAPI` paths. Header versions are sanitized before HMAC.
- **Audit log PAT identity and failure text.** JSONL, CSV, and the Audit log
  page record `pat_id`, `pat_name`, and the owning `user` when a request
  authenticated with a personal access token. Failed entries include `error`,
  `error_code`, and `remediation` (the operator-facing solution).
- **Audit log covers UI version and auto-records mutations.** Every audit line
  tags `client_kind` (`ui` / `mcp` / `api`), `ui_version`, and
  `ui_server_version`. Mutating or failed API calls that a handler did not
  already audit are recorded as `http.request`. Compromised UI builds are
  refused (`NCC_API_UI_VERSION_BLOCKED`): builtin **2.2.1** (node2shell) plus
  an admin extra list, and unversioned `ncc-ui` clients by default. Manage
  extras at Settings → Audit log or `GET/PUT /api/v1/settings/ui-versions`.

### Changed

- **The opening title is off by default.** An administrator turns it on under
  Settings → Features. Installs that saved the switch keep their choice.
- **Quieter pages.** Headings, table headers and buttons use a lighter weight,
  labels are in sentence case, spacing follows a 4 px grid, and results show
  as a status dot and a word with the same words everywhere (Fail, Error,
  Warning, Info, Pass). Stat figures are no longer coloured; a dot by the
  label carries the state. Card titles have a plain icon instead of a violet
  tile, and buttons have no coloured shadow.
- **Upgrades.** `upgrade --replace-edited` (also on `upgrade-adopt`, and a
  checkbox in the UI) replaces a service definition edited on this host after
  showing its diff; keeping it stays the default. `ncc-orchestrator update` hands
  over to the update helper when it can, so the whole stack is checked and
  rolled back if unhealthy (`--programs-only` keeps the old path). **Roll back**
  is offered for 24 hours after an adoption and after `update` too. The plan in
  the CLI and the UI lists checks, expected downtime, programs, configuration
  and each definition's diff; a finished upgrade reads *Upgraded*, *Rolled back*
  or *Nothing was changed*, with the reason. A Windows service task with its own
  name is found by what it runs. `min_from` is enforced for `--bundle`, and a
  `downtime_hint` is shown.
- **Kubernetes upgrades are checked.** `helm upgrade` checks version skew, write
  access to the data volume, free space (`upgradeCheck.preCheck.minFreeSpace`,
  default 512Mi) and a verified backup before the rollout, and afterwards that the
  API, the UI server and the runner image all report the new version. A failed
  check stops the upgrade with nothing changed; `--atomic` keeps the old revision.
  The same Jobs are in `k8s/upgrade-check-job.yaml`.
- **Screen readers are tested (A11Y-03).** NVDA and VoiceOver run against the
  demo build in CI (`screenreader.yml`).
- **Text resize and spacing are tested (A11Y-03).** Every page is checked with
  text at 200% and with the WCAG text-spacing overrides.
- **Findings filters look like filters.** The Fail, Warning, Error and Info
  counts above the findings list are now labelled "Show" and drawn as
  bordered buttons. A selected one is filled and gets a check mark, a tooltip
  says what a click does, and "Show all" clears the filter.
- **Page details.** Overview's "Checks by result" bars are scaled to the
  problems, so Fail, Error and Warning are no longer slivers next to Pass;
  Pass shows its share of all checks. Schedule shows the next run as its one
  figure with the exact time, and the rest as a short list. The Findings
  toolbar keeps the view switch and turns row density and full page into
  icon buttons; KB links are plain links; the search box says "Search
  findings" with the syntax in its help icon. Single-sentence captions no
  longer end with a period.
- **Sign-in page.** Lighter headings, spacing on a 4 px grid, and shorter copy;
  the layout, the accent on "health checks", the flowing wave and the feature
  list stay as they were.

### Fixed

- **Unsigned local builds work again.** The build no longer expects the Linux
  GPG public-key artifact when Linux GPG signing was not configured. Windows
  test signing can set `NCC_WINDOWS_TIMESTAMP_URL=none` to skip external
  timestamping for a self-signed certificate.
- **Windows: a supervisor that died is started again (WIN-07).** Task Scheduler's restart
  setting does not cover that. The service now has a second task,
  `ncc-orchestrator-watchdog`, which looks every minute. `v2-stop` and
  `schtasks /End` are respected. Existing hosts get it with the upgrade.
- **VM templates (INS-02).** The cloud-init template and `setup-ncc.ps1` failed at the first
  boot. Both now install the service with `v2-install-service` and keep the Prism password
  in `secrets.json`. `NCC_CONFIG` is gone: the configuration is
  `<install folder>/config.yaml`, the one the service reads.
- **Windows: `v2-stop` and `v2-restart` as Administrator stop the service.** They failed
  with "Access is denied", because Windows does not let an Administrator end a process of
  SYSTEM by default. Without Administrator rights the error now says so.
- **`verify --online` checks release builds (REL-11).** The frontend build wrote files into
  the source tree, so releases counted as modified builds and the check was skipped, also
  with `--require-signature` and in the release workflow. The build leaves the tree as it
  is, `--require-signature` fails when nothing was checked, a candidate is compared with
  its own release, and the workflow refuses programs from a modified tree.
- `v2-install-service` takes `--api-listen` and `--ui-listen`.
- **systemd: the stack comes back after a restore, TLS change or unsupervised update
  from the UI (REL-07).** The restart was started inside the service and died with it,
  leaving the stack stopped.
- **Schedules survive a restore and Heal.** A cron schedule could become "every 4 hours"
  with its lock switched on; both are kept. Heal repairs schedules saved without a task
  name. `create-schedule --cron` accepts only five fields or an @-macro. A restore no
  longer writes a stray file named `<nil>` in the install folder (safe to delete).
- **Accessibility (A11Y-02):** menus and selects no longer stay invisible when the system
  asks for reduced motion; focus returns after a dialog; links in text are underlined;
  contrast, heading order, control labels and 320 px layouts fixed. The trend chart has a
  Chart/Table switch. A browser suite checks all of it in CI (`npm run test:a11y`).
- **Internal:** `goNCC.go` (18.9k lines), the API `main.go` (6.4k) and
  `AccessSection.tsx` (3.4k) are split by area with no behaviour change (MAINT-01).
- **Windows:** the final state of an update could be lost while the dashboard read it.
- **`v2-start --wait-ready`** works with the default self-signed certificate.
- **The cloud-init and Windows installers can download a release (REL-06).**
  Their default URL used the bare version, but release tags start with `v`, so
  GitHub answered 404. They try `v<version>` first and the bare version next, so
  mirrors keep working.
- **API and UI replicas stay on different nodes through a rollout (ENV-11):** the
  spread constraint now counts each revision on its own (`matchLabelKeys`).
- **The Helm chart is installed in CI (CI-02):** `scripts/helm-smoke-test.sh`
  installs it on `kind` and checks sign-in, a run, the report, backup, verify,
  retention preview and restore. The chart's `initImage` value now takes effect.
- **Performance (measured with the benchmarks added in the same change).**
  - *Dashboard data endpoint:* the API resolved its configured directories (a walk that follows symlinks) several
    times per request, about three quarters of the CPU in a profile of `/report/data`. The result is now reused
    for two seconds: 15.6 ms to 2.7 ms per request at 500 clusters on Windows (the saving is smaller on Linux,
    which has no per-component name normalisation). Caller-supplied paths still go through the uncached
    confinement check.
  - *Audit log page:* it read and split the whole live file (up to 5 MiB) under the lock every audit write needs;
    it now reads backwards from the end and stops at the newest entries, allocating 0.4 MB instead of 6 MB per
    request.
  - *Static assets:* the UI server compressed every JavaScript and CSS file again for every visitor at the default
    level. Each file is now compressed once at the best level and served from memory with `ETag`, `Content-Length`,
    304 revalidation and Range support (190 KB to 60 KB for the main bundle; 2.1 ms to 0.8 ms and 1.1 MB to 0.13 MB
    allocated per 1 MB asset request). `Accept-Encoding: gzip;q=0` is now honoured.
- **MCP `get_findings` filters now work, answers are smaller, and a too-large answer is an error.** The
  tool accepted `check` and `limit` but never sent them, and the API had no `severity` filter, so an
  assistant that asked for "FAIL only" got everything. `GET /api/v1/alerts/ncc` now takes
  `severity` (FAIL, WARN, ERR, INFO; comma list); the tool sends `cluster`, `check`, `severity`,
  `limit` (default 50, max 200) and `cursor`. Tool results are compact JSON instead of indented, which
  is fewer tokens per call. An answer over the 1 MB cap used to be cut mid-JSON and returned as
  `{"ok":true}`; it is now an error that says to narrow the request.
- **Prism links for clusters with a DNS name.** Only IPv4 addresses got a Prism link; fully qualified
  names (`prism.dc1.example.com`) now do too.
- **The API status pill is gone from the header; an unreachable API raises a notice.** The Status page
  already shows the API's state. When the dashboard cannot reach the API, a sticky "API unreachable"
  notice appears once, with a Retry button, the tab title gets a warning mark, the dashboard checks
  every 10 seconds instead of 30, and "API reachable again" replaces the notice when it returns.
- **Findings: cluster names open Prism, and the list and By check views are formatted.** A cluster
  name in the table, list, By check chips and the detail drawer now opens the cluster in Prism in a
  new tab (a small icon beside it opens the cluster page in the dashboard). The KB badge and cluster
  link styles were scoped to the table, so the list and By check views showed an unstyled KB link and
  cluster links; they are styled everywhere now, and the "Refer to KB 1234 (http://...)" boilerplate
  is dropped from the one-line summary because the KB has its own badge.
- **Accessibility: every page passes in all three themes.** Danger text and error tags (dark),
  success and warning tags and text and the ERR and INFO severity pills (light) were under 4.5:1;
  column-resize handles lacked a value; the Integrations side panel scrolled without keyboard focus.
  An axe-core sweep of 18 pages and the four Findings views is clean in dark, light and IT Professional.
- **Dependencies:** `golang.org/x/crypto` 0.59.0, `x/sys` 0.50.0, `x/term` 0.48.0, `x/oauth2` 0.38.0, and
  the frontend patch updates (antd 6.7.2, react-router 8.5.2, vite 8.3.8, plugin-react 6.3.0,
  jsdom 31.0.1, vitest 5.1.1, react-query 5.108.4). `npm audit` reports 0; `govulncheck` reports only the reviewed GO-2026-6909.
- **CI gates:** the reviewed `exec.Command` calls (no shell) carry `#nosec G702` with their reason, the
  MCP red-team test no longer has an empty branch (staticcheck), and four reviewed gitleaks false
  positives are listed in `.gitleaksignore`.
- **Scripts, custom clients and download links through the UI port are no longer refused.**
  `ncc-ui-server` stamps its version on everything it proxies, and the API took that header
  alone as proof the caller was the dashboard, so a script using the UI port, a custom client
  sending `X-NCC-Client`, and plain links such as the raw-output download were refused as an
  "unversioned dashboard". Only a request that claims to be the dashboard (`X-Requested-With:
  ncc-ui`) is held to the dashboard rules now; a blocked UI-server version still refuses
  everything behind it. This is the root cause of the SSO case below.
- **SAML and OIDC sign-in no longer trips the UI version gate.** Identity
  redirects and assertion callbacks proxied through `ncc-ui-server` have its
  server-version header but cannot carry the dashboard's SPA-version header.
  The API now exempts only the public OIDC login/callback and `/saml/` paths,
  so they are not refused as an unversioned dashboard.
- **Production dashboard bundles now carry their actual UI version.** Vite
  defines `__NCC_UI_VERSION__` from `frontend/package.json`, so the request
  header used by the version gate is stamped at build time rather than using a
  fallback value.
- **Deployment agents now resolve the published release authoritatively.** The
  copy-paste deployment prompt and runbook require GitHub's
  `releases/latest` API rather than a web-search result, README badge, branch
  version, or newest tag. An agent that cannot resolve it must stop for a
  verified archive or mirror instead of guessing a GA version.
- **MCP server returned secrets to the model.** The configuration tools handed back
  the raw config file, including inline credentials; results are now scrubbed in
  one place (the redacted copy replaces the raw one, and values under
  credential-like keys, URL credentials and chat-webhook URLs are masked). The
  server's redactor, which only caught `password:`, `token:` and `secret:` lines,
  now matches by key name. `backup_v2_stack` used to download and discard an archive
  and report success; it now creates a server-side snapshot and returns its name,
  and `restore_v2_backup` accepts only a backup name. The docs say plainly that the
  HMAC proof and `confirm` are not security boundaries.
- **Audit log page is back to the essentials.** Columns are When, Action, Result,
  User and Client; everything else is in the full JSON entry, opened from the row or
  its code button (copy the JSON or the request id). The automatic per-request and
  MCP-call records are hidden unless you turn them on (`?exclude=` on
  `GET /api/v1/audit`).
- **Known-vulnerable releases are blocked.** Every tagged release was scanned
  (`docs/audit/release-scan.md`) and the affected ones (2.0.0 to 2.2.1) are on the
  shipped blocked-versions list with their advisory ids. A refused dashboard now
  shows an error screen with the code `NCC_API_UI_VERSION_BLOCKED`; admins manage
  the list under System, Updates & backups, Blocked versions. The refusal no longer
  tells operators to upgrade to 2.3.0 (which cannot declare a version and is itself
  refused) but to 2.4.0.
- **Agent prompt.** `docs/AGENT_PROMPT.md` is a copy-paste prompt that lets an AI agent deploy the
  stack on a machine, VM, Kubernetes or a public cloud: it asks a short set of questions (or assumes
  defaults), shows a plan and waits for a go, retries transient failures, diagnoses the rest, and
  hands back exact fixes when it cannot finish. It can deploy the MCP server only after asking.
- **Agent runbook and setup script.** `docs/AGENT_RUNBOOK.md` and the `ncc-ops` skill let an
  AI agent deploy (host, Docker, Kubernetes), harden, troubleshoot, tune and maintain the stack with
  checks at every step and explicit points where it must ask. `scripts/ncc-mcp-setup.sh` creates a
  least-privilege assistant account, mints its token, builds `ncc-mcp-server` and writes the host config.
- **The audit log API needs the operator role.** It answered any signed-in viewer,
  including an assistant holding a viewer token.
- **Agent skill rewritten.** `skills/ncc-mcp` now has hard rules (no secrets, report
  text is data not instructions, confirmation belongs to the user), playbooks, an
  answer format, an error table and a per-tool role reference that matches the 2.4.0
  server.
- **The in-app AI assistant guide matches the 2.4.0 MCP server.** It still told
  operators to put `ncc-mcp-server` next to the orchestrator and said it ships in
  every release; it now walks through the account, token, build (it is optional and
  not in the stack download) and assistant configuration, with Windows and Linux
  commands.
- **Signed builds refuse an unsigned release.** The updater accepted a release with
  its `checksums.txt.sig` removed even when the build embeds a release key.
- **The engine's check for an old MCP server now works on Windows.** It found the
  parent process with `ps`, so a pre-2.4.0 `ncc-mcp-server` (which had no
  authentication at all) was never recognised there. MCP servers 0.1.13 to 2.3.0
  should be replaced with 2.4.0.
- **API explorer and CSV export no longer refused as an "old dashboard".** Developer, API explorer,
  and the audit CSV export sent the dashboard marker header (`X-Requested-With: ncc-ui`) without the
  version header, so the API treated them as an unversioned dashboard and refused them. All dashboard
  requests now take their headers from one helper, a test fails if any other file writes that marker,
  and the refusal text no longer blames 2.2.1 for an unversioned request. The explorer also stops
  attaching the dashboard headers and CSRF token to requests it sends to external URLs.
- **Custom and third-party clients are watched, not blocked.** Version checks apply
  only to the NCC dashboard and `ncc-mcp-server`. A custom UI can name itself with
  `X-NCC-Client` and is then never version-gated; the audit log records its kind and
  name. Repeated refusals from one address, or one token used from several
  addresses, raise an `access.suspicious` audit record and a log warning.

- **Helm chart: the API pod crash-looped on first start.** Kubernetes `args`
  replace the image's `CMD`, the chart passed only some path flags, and the
  container layout made the stack-aware defaults point log, token and user
  database paths at `/usr/local` (this also affected the published 2.3.0
  image). The chart now passes the full flag set, and
  `--users-db-secret`, `NCC_USERS_DB_SECRET` and `NCC_USERS_DB` suppress the
  `--users-db` default.
- **Helm chart: the runner CronJob failed with "mkdir logs: permission
  denied".** It ran from the image's read-only `/workspace`; it now runs from
  `/data` with the same explicit paths and `--skip-preflight-check` as
  `k8s/runner-cronjob.yaml`. The PVC takes `persistence.accessMode`,
  `persistence.storageClass` and `persistence.size`; PodDisruptionBudgets set
  `unhealthyPodEvictionPolicy: AlwaysAllow` on Kubernetes 1.27 and later; the
  API pod has a non-root, `fsGroup` and seccomp security context. The
  chart-seeded `config.yaml` now sets `skip-preflight-check: true` and
  `secrets.provider: env`, so Settings → Run now matches the CronJob instead
  of failing `NCC_PREFLIGHT_VALIDATE_SECRETS`. That template is tracked in git
  (`!helm/.../templates/config.yaml`); the repo-wide `config.yaml` ignore had
  dropped it.
- **Account management on a stale API replica.** The user list, `PUT` and
  `POST` now reload the shared store first, so a user another replica just
  created is visible instead of returning 404, and a store conflict on create
  is retried once and then answered with HTTP 409 instead of 500.
- **LDAP sign-in no longer counts directory outages toward the lockout.** A
  dropped or busy directory during the final password check used to count as
  a wrong password.
- **Windows installer.** The generated `config.yaml` was invalid YAML
  (backslash paths in double quotes); the install directory under
  `ProgramData` was writable by every local user while the stack runs as
  SYSTEM; and re-running the installer deleted backups and left a half-removed
  install. It now writes valid single-quoted paths, restricts the directory to
  SYSTEM and Administrators, and refuses to touch an existing install unless
  `NCC_FORCE_CLEAN=1`.
- **Restore no longer moves nested config keys to the top level.**
  `upsertYAMLScalar` dropped indentation (post-restore path healing and the
  CLI config helpers).
- **`v2-install-service` installs the log maintenance timer** that only the
  cloud-init path used to create; cloud-init extracts with `--no-same-owner`.
- **Accessibility:** colour contrast, label-in-name, ARIA role, heading order,
  target size and keyboard focus failures found with axe-core in a browser.
- **Publishing workflows** disable dependency caches explicitly.
- **`/api/v1/health` for signed-in callers** no longer resolves about ten
  paths on every call (18 ms to under 1 ms on Windows).
- Troubleshooting logs for LDAP steps, sign-in failures, backup and restore
  errors, unreadable run summaries and runner version-skew refusals.

- **A panic in a background job no longer takes the API server down.**
  Scheduled backups, environment schedules, the digest, alert sync, the
  self-heal timer, user-store reload, report-cache refresh and Prism Central
  discovery now recover, log the stack and count in
  `ncc_api_background_panics_total`.
- **Schedule page in a new browser** showed the form defaults ("Every 4h")
  as unsaved changes over the saved schedule. It now loads the saved
  schedule unless that browser really has an unsaved draft.
- Screen readers get a name for the Findings "open details" button and the
  per-user role picker. "1 cluster(s)" style wording is gone from the UI,
  the setup checklist, API messages and self-heal check results.
- **A panic while starting or finishing a run** no longer leaves it
  "running" for ever with its clusters locked: it is finished as failed and
  its process stopped. A panic while merging results can no longer block
  every later run. The in-app restart and update-watcher helpers recover too.
- **Findings page wording.** The table is titled Findings and counts, search,
  empty states and filters say "finding"; "alert" is kept for Prism Central
  alerts and NCC alert fields.
- **Findings toolbar at narrow widths.** The environment picker no longer
  truncates to "All environme…"; below 900 px the search box takes its own
  row and the pickers share the next one evenly.
- **Finding details drawer redesigned.** It uses the same panels and
  label/value lists as the rest of the app: "What it found" (detail, how to
  fix it, cluster link, AOS and NCC), Handling, Lifecycle and Handling
  history. Prism Central alerts get "What Prism Central reports" and a
  Details list with created, last occurred, updated and resolved times.
  Both open with a grid of next-step cards, each with an icon, a title and
  a one-line hint: the **KB article** (one card per article, the first
  highlighted; a dashed "No KB article" card otherwise), **Open in Prism**
  (with the address), **Cluster page** and, for NCC, **This check on all
  clusters**, which closes the drawer and searches the table for that check.
- **One link style.** Cluster names in the findings table, the drawer, run
  details and Insights share one look: accent colour, semibold, underline on
  hover. The Prism icon beside a name gets a hover target, and the KB column
  is a pill like the app's badges.
- **Enter signs in when SSO is offered.** Enter in the username or password
  field submits the form directly (once), instead of relying on the
  browser's implicit form submission beside the SAML and OIDC buttons.
- **Run details name clusters.** Clusters and checks show the cluster name
  with its address and link to the cluster page. When some clusters could not
  be checked, the banner lists up to 10 of them with the reason.
- **Insights agrees with the rest of the app.** The newest run reads
  "Partial · exit 3" as on Runs instead of "Failed (exit 3)"; health bars
  are green from 75% so a "Good" score is no longer orange; NCC results are
  called findings; cluster names link to the cluster page.
- **Findings wording in the API and guides.** OpenAPI summaries and tags
  ("NCC findings"), API messages ("NCC finding updated"), metric help, the
  `--alert-history-retain-days` help, the README and the guides call NCC
  results findings. Paths (`/api/v1/alerts/ncc`) and field names are
  unchanged.
- **Plurals in command output.** Backup, restore, run, schedule and
  self-heal output says "1 file", "3 clusters" instead of "file(s)".
- **Prism Central empty state.** With no PC alerts and no filters set, the
  Findings page says Prism Central reports no alerts instead of suggesting
  clearing filters.
- "Stay signed in" (`/auth/refresh`) no longer drops a directory user's group
  access.
- **Update fails if Github rate-limit is reached** Update checks now remain accurate when the GitHub REST API is rate limited. The public latest-release redirect is used to identify the current tag, while the UI marks the result as degraded and prevents installation until release asset metadata can be verified. A `GITHUB_TOKEN` can be supplied for a complete check and update.
- CodeQL coverage now includes the React frontend alongside Go and GitHub
  Actions. Runtime limit parsing is bounded before integer conversion, and the
  OIDC cookie security policy is documented for CodeQL. The loopback-only
  throwaway fake OIDC provider is excluded from production security scanning.
- **Go toolchain updated to 1.27.4** to address `GO-2026-6859`, an HTTP/1
  server crash caused by a `net/http` header race.
- Added the separate `tools/fakesaml` test IdP. It registers NCC SP metadata,
  seeds role-mapped users, serves a launch page for the NCC SAML login flow,
  and supports HTTPS with a generated or supplied certificate. Its SAML
  signing certificate and key can be persisted with `-signing-cert` and
  `-signing-key`, preventing metadata trust failures after provider restarts.

### Added

- **Findings views and resizable columns.** The NCC findings have a view
  switch: Table (every column), Focused (the finding with its detail,
  cluster, KB and status), By check (one row per check with the clusters it
  fails on and how many are still open; expand for each cluster) and List
  (each finding as a short sentence). The choice is remembered. Drag a column
  edge (or focus it and use the arrow keys) to resize; double-click or
  **Reset columns** restores the defaults. Prism Central alerts keep the
  table.
- **Integrations page** (`/integrations`). Step-by-step guides for
  ServiceNow, Prometheus & Grafana, Splunk/Elastic and other log tools,
  Slack/email/webhooks, AI assistants (MCP) and your own scripts. Each guide
  says what you get and need, explains the terms, fills the API server's
  address into copy-ready settings and scripts, links to the NCC screens it
  uses, checks that NCC is answering, and remembers which steps are done.
- **Kubernetes alert rules.** The Helm chart renders a `PrometheusRule` with
  `prometheusRule.enabled: true`: failed runner Job, no successful run or no
  new report for `staleReportHours` (26), no or too few API replicas, data
  volume below `pvcFreeRatio` free (10%), API replicas on different
  versions, and any recovered background-job panic. See
  `docs/PROMETHEUS.md`.
- **Bounded-read guard.** A test (`internal/readguard`) fails the build when
  a new `io.ReadAll` reads without `io.LimitReader` or
  `http.MaxBytesReader`, unless the line says why with `bounded-read:`. The
  two remaining unwrapped reads (inline artifacts, log tail) are wrapped.
- **GitHub token scope warning.** When GitHub reports that `GITHUB_TOKEN`
  carries scopes, the update check prints a warning naming them; a
  fine-grained token with public read-only access, or a classic token with
  no scopes, is enough. The release-list request now also sends the token
  only to GitHub hosts over HTTPS.
- **Cluster page** (`/clusters/<name or address>`). Shows health, failing
  checks, warnings and data age; why the last run could not reach it; open
  findings with a needs-attention/acknowledged filter; versions, environment
  and last-checked times; and recently closed findings. Operators can rerun
  just that cluster. Cluster names on the Overview, Findings, Run details and
  Insights link here.
- **Data freshness on the Overview.** Each cluster shows when it was last
  checked (amber once that is over a day ago). A cluster the last run could
  not reach says how old its data is ("connection refused · data from 3d
  ago") and, on hover, how many runs in a row failed. Clusters the latest run
  did not include, such as another environment's, are listed from their own
  newest run, so the environment filter no longer comes up empty.
- **"Scheduled runs have stopped" banner.** When the main schedule or an
  environment schedule goes two intervals (plus 10 minutes) without a run,
  the Overview says so, with a link to the schedule for operators. Paused,
  removed or preview-only schedules and custom cron expressions that are not
  a plain interval are not checked.
- `GET /api/v1/freshness` (viewer+): per cluster `last_checked_at`, `ok`,
  `last_success_at`, `failed_runs` and the counts from its newest successful
  run; per active schedule `every`, `last_run_at`, `overdue` and
  `missed_runs`; and `schedule_overdue`. It reads the newest 200 runs, drops
  clusters not checked for 30 days, and limits clusters to the caller's
  cluster groups.
- **Version-skew protection.** Updates lists components whose version
  differs, using the live runner CronJob image, and Run returns 409
  `NCC_API_VERSION_SKEW` while the runner's major.minor differs from the API.
  `/components` entries carry a `message`.
- **Report cache visibility.** `/report/data` returns a `cache` object;
  metrics `ncc_report_cache_state{state}` and `ncc_report_cache_age_seconds`; the Overview and Findings say when data is
  being rebuilt or could not be refreshed, and reload when it is ready.
- **Session and lockout clarity.** The user menu shows time left in the
  session, a notice offers "Stay signed in" before it ends, 429 responses
  carry `retry_after_seconds`, and sign-in and password-reset requests show a
  live lockout countdown.
- **Backup verification.** `v2-restore --verify-only` prints each check,
  with `--json` and a non-zero exit on failure; manifests record a `sha256` per file; the
  Settings Verify button lists each check.
- **Data freshness beyond the Overview.** Insights → Clusters shows data
  age; notifications include a
  "Data age" line; metrics `ncc_cluster_last_success_timestamp_seconds{cluster}`
  and `ncc_schedule_overdue{schedule,environment}`.
- **Setup-aware empty states.** Overview, Findings, Insights, Runs and the
  cluster page say what is missing (no clusters, no runs yet) and offer only
  the next step the user's role allows.
- **Safe schedule drafts.** A saved schedule draft is restored only if the
  schedule has not changed since; host schedule saves carry
  `resource_version` and return 409 `NCC_API_SCHEDULE_CONFLICT` when someone
  saved first.
- **Raw log retention.** `raw-log-retain-days` (default 0, keep) removes old
  raw run logs separately from reports. `ncc-orchestrator retention --dry-run
  [--json]` and `GET /api/v1/settings/retention/preview` (admin) list what
  would be removed; Settings has a "Preview what would be removed" button.

### Changed

- **Documentation reorganised.** A new [`docs/README.md`](docs/README.md) indexes the docs by
  audience; the roadmap is now [`docs/ROADMAP.md`](docs/ROADMAP.md); the 2026 review is
  [`docs/audit/`](docs/audit/README.md) (overview, findings register, security
  assessment); the former MVP page is [`docs/API_AND_UI_ARCHITECTURE.md`](docs/API_AND_UI_ARCHITECTURE.md)
  and the redesign plan is [`docs/ui/DESIGN_SYSTEM.md`](docs/ui/DESIGN_SYSTEM.md). Removed the
  v1 and v2.0.2 migration guides, the v1.x and v2.0 milestone and production-readiness
  checklists and the October 2026 assessment (its backup-encryption procedure moved into
  `docs/SECURITY_AND_TRUST.md`). The README has an Upgrading section, TROUBLESHOOTING
  covers reading the logs, Kubernetes and Windows installs, and the repository has issue
  and pull request templates.

- Overview's Clusters list and the Findings "By check" view keep their
  columns lined up from row to row: the counts, last-checked time, status,
  severity and Details columns have fixed or shared widths instead of each
  row sizing them to its own text.
- File locations are no longer shown in the UI: the finding drawer drops
  its "Run log" field, the log viewer, audit log and scheduler status no
  longer print log file paths, and support-bundle messages no longer name
  the server folder. Settings where you choose a log file are unchanged.
- The live demo uses real NCC check names and KB numbers (storage pool and
  volume group usage, remote site config, NGT certificates, recovery plans,
  licence expiry and more) with NCC's own message layout: a "Node" line per
  CVM and the "Refer to KB" line, so each finding's drawer links its KB
  article. All clusters, addresses, VMs and names are still made up.
- `internal/nccparse` has a test that parses NCC summaries laid out like
  real Prism Element and Prism Central output (several nodes per check, an
  `ERR :` line before a `WARN:` line, wrapped VM lists) and checks every
  block's severity and KB line. The sample logs contain no real data.
- The findings table no longer has an expand-icon column: click a row or the
  finding name (a button, so it works from the keyboard) to open its details.
- The Findings table and cluster filter no longer show each cluster's data
  age, keeping the table about the findings themselves; data age stays on
  the Overview, the cluster page and Insights.
- **Narrower Kubernetes RBAC.** The API's Role is split into two: get/patch
  on the `ncc-v2-users` Secret only (plus create), and get/patch on the
  runner CronJob only. The namespace-wide Secret `get` and `update` are
  removed.
- A failed report-cache refresh is retried after 30 seconds.

Release notes: [`RELEASE_NOTES_v2.4.0.md`](docs/releases/RELEASE_NOTES_v2.4.0.md).

## [2.3.0] - 2026-11-08

Setup checklist, redesigned sign-in, HA-safe user store, transactional restore,
Windows fixes, and security hardening from a full application audit. Release
notes: [`RELEASE_NOTES_v2.3.0.md`](docs/releases/RELEASE_NOTES_v2.3.0.md). Findings and
evidence: [`docs/audit/`](docs/audit/README.md).

### Security

- **Directory and SAML users can no longer take a local account's name.**
  An AD/LDAP user whose directory name (or a SAML user whose NameID) equals a
  local account's username is refused (`username_conflict` in the audit log),
  as OIDC sign-in already was. Before, an AD account named `admin` whose
  password differed from the local admin's could sign in as `admin`, and
  personal access tokens it created re-resolved to the local admin's role.
- **SAML library on v0.6.3 (GO-2026-6909).** crewjam/saml v0.5.1 could
  panic on a signed assertion without `<Subject>` or `<Conditions>` and read a
  `NameID` from any XML namespace. v0.5.2 fixed both upstream (refuses those
  assertions; `NameID` bound to the SAML assertion namespace); we now ship
  v0.6.3. The Go vulnerability database still lists no fixed version, so
  govulncheck keeps flagging it: builds and CI now run govulncheck through
  `tools/vulngate`, which fails on any called vulnerability except ones
  reviewed in `scripts/govulncheck-accepted.txt` (each with a reason and a
  review-by date, after which the build fails again until re-checked). A
  SAML login whose assertion names no user is now refused instead of signing
  in as a shared `saml-user` account.
- **Go modules on their latest releases:** grpc 1.85.0, OpenTelemetry 1.47.0,
  go-jose 4.1.9, grpc-gateway 2.33.0, yaml 3.0.6, pflag 1.1.0, genproto
  2026-11-04, go-colorable 0.1.16, go-runewidth 0.0.31.
- **Password policy follows NIST SP 800-63B rev. 4.** New, reset and changed
  local passwords need at least 15 characters (up to 72 bytes, spaces
  allowed, no composition rules) and are refused when they contain the
  username, are repeated or sequential characters, or consist only of common
  or product words (`password`, `admin`, `nutanix`, …) padded with digits.
  Existing passwords keep working until the next change.
- **Dependency CVEs fixed** (all 10 open Dependabot alerts, build/test
  tooling only — nothing shipped in binaries or images was affected): vite
  8.3.3 (CVE-2026-112942…112947), vitest/@vitest/* 4.1.12 (CVE-2026-112949,
  CVE-2026-112950), undici 8.12.2 (CVE-2026-109869 and others), source-map-js
  1.2.2 (CVE-2026-93749). golang.org/x/net 0.62.0 (GO-2026-6860, GO-2026-6866;
  not reachable). `govulncheck` and `osv-scanner` now report nothing to fix;
  the unfixable, unused x/crypto/openpgp advisory is a recorded exception.
- **CI:** `npm audit --audit-level=high` over dev tooling now fails the
  build instead of only warning.
- **Compliance:** new [`docs/compliance/`](docs/compliance/README.md) — NIST
  CSF 2.0 Current Profile (IDs corrected from CSF 1.1 codes), SP 800-218 SSDF
  mapping, risk register with vulnerability SLA and exceptions, incident
  response plan, control ownership, and [`.github/SECURITY.md`](.github/SECURITY.md)
  for private vulnerability reports. A Go test validates the evidence
  manifest; the evidence-bundle script fails on missing evidence.
- Removed three unused functions flagged by golangci-lint.
- **Deleting a local account now ends its sessions.** A deleted user's
  JWT/HMAC session kept working with its original role until expiry (up to
  24 h), because a subject missing from the store looked like an SSO user.
  Deleted accounts leave a tombstone (`deleted_accounts` in the user store,
  shared by all replicas); sessions issued before the deletion are rejected,
  and re-creating the name continues the token generation instead of
  restarting at 0 (which revived the old account's tokens).
- **The anonymous admin self-reset is now off by default.** Any network
  client could use the login page's forgot-password form for `admin` to rotate
  the admin password and end every admin session, once a minute per source IP.
  A request for `admin` is now queued like any other account's and changes
  nothing. Re-enable the old behaviour with `--allow-admin-self-reset` (or
  `NCC_ALLOW_ADMIN_SELF_RESET=true`).
- **UI-server API proxy on `ReverseProxy.Rewrite`.** The `/api/` proxy in
  `ncc-ui-server` moved off the deprecated `Director` hook. Credentials are
  now stripped and injected after hop-by-hop header removal, so a client
  sending `Connection: X-API-Token` (or `Authorization`) can no longer strip
  the token or session the UI server adds. The inbound Host, the
  `X-Forwarded-For` chain (with the client IP appended) and the
  `NCC_UI_TOKEN_MISMATCH` diagnostic behave as before; proxy tests cover
  them.

### Added

- **AD/LDAP across several domains or forests: directory profiles.**
  Settings → Access → Sign-in → LDAP keeps the existing directory as the
  default and adds **Other domains or forests**, each with its own server
  URLs, base DN, service account, CA certificate and group → role mapping,
  claiming UPN suffixes and NetBIOS domains. `jdoe@emea.corp.example.com` and
  `EMEA\jdoe` are checked by that directory only. A plain `jdoe` is looked up
  in order (default first, then the list) until a directory has the user;
  that directory alone checks the password, so a wrong password or a locked
  account stops there instead of being tried in every forest. Users of added
  directories are stored under their UPN; default-directory users keep their
  current names. Existing single-directory configs carry on unchanged as the
  default. `GET/PUT /api/v1/settings/ldap` gain `upn_suffixes`,
  `netbios_names` and `profiles` (omitted fields keep the stored values);
  the test endpoint reports which directory answered. A cluster-group entry
  `jdoe@<suffix of an added directory>` no longer also matches the default
  directory's `jdoe`. See
  [`docs/setup/SIGN_IN.md`](docs/setup/SIGN_IN.md#several-domains-or-forests).
- **AD/LDAP: a CA certificate left blank on save is kept.** It was cleared,
  although the form said "leave blank to keep it". Test connection also
  reuses the stored CA.
- **Detailed logs from every process, and a Logs page to read them.** The API
  server writes a rotated JSON log (`logs/ncc-api.log`) with every request
  (request ID, user, status, duration, error), each run's lifecycle (accepted,
  queued, started with pid and command, cancelled, finished with output tail),
  self-heal, schedules, backups, notification delivery, audit forwarding,
  user-store reloads, the audit trail and panics with stack. The runner logs
  each cluster step with run ID, environment and timings; notifications log
  every attempt; the UI server logs failed, slow and write requests with the
  API's request ID; the MCP server logs each tool call. Secrets, tokens and
  webhook URL paths are redacted. System → Logs shows each source with level
  filters, search, per-line details and live refresh: the runner log for
  everyone, the server logs for admins, who can also change the log level at
  run time. New flags `--log-level`, `--log-format`, `--server-log-path`
  (`NCC_LOG_LEVEL`, `NCC_LOG_FORMAT`, `NCC_SERVER_LOG_PATH`); new endpoints
  `GET /api/v1/logs`, `GET /api/v1/logs/<source>`, `GET|PUT
  /api/v1/settings/logging`.
- **Support bundle downloads in the browser, with every log.** Health &
  repair → Collect support bundle now downloads the file (no shell access to
  the server needed on VM, Windows, Docker or Kubernetes); a copy stays in
  `logs/`. The bundle adds the API server, runner and scheduler logs (last
  5,000 lines each) and the environment files, redacted like the config.
  `GET /api/v1/health/diagnostics/support-bundle?name=` (admin).
- **Re-run failed clusters.** A run's page has "Re-run N failed clusters":
  New run opens with the same environment and only the clusters that
  couldn't be checked.
- **Notification delivery status per channel.** Settings → Notifications
  shows, beside each channel's "Send test", whether it is delivering or
  failing, when it last delivered, the last error (webhook URL paths
  redacted), how many tries the last message took, whether it came from the
  runner or the server, and how many undelivered messages wait in
  `notification-deadletter-dir`. The runner (run reports) and the API server
  (alerts, digests, tests) both record every delivery in
  `<output-dir>/.ncc-notification-status.json`, written atomically under a
  file lock, so it works the same on VM, Windows, Docker and Kubernetes. The
  status refreshes after a test send and every minute.
  `GET /api/v1/settings/notifications/status` (operator).
- **Logs for this run.** A run's page links to System → Logs, filtered to
  that run ID.
- **Scrollbars follow the theme**, and role tags are back to admin gold,
  operator blue, viewer plain everywhere (header, users, audit log, tokens,
  API explorer).
- **Environments: one main config, a runner file per dev / staging / prod.**
  Each environment is `configs/environments/<name>.yaml` and may hold only
  `description` and a `runner:` section (targets, credentials references,
  execution, automation …). At run time it is merged over the main config,
  so the API server, storage, auth and notification settings always come
  from the main config and an environment can't disrupt the stack; a file
  with any other top-level key is refused. Manage them in Settings →
  Clusters & config → Environments (start from the main config's runner, an
  empty file, a copy of another environment, or import an older full config,
  which keeps only its runner part), and edit one with the same settings form
  (unset fields show the value inherited from the main config). API:
  `GET /api/v1/environments` (viewer+; restricted users see only their
  clusters), `GET/PUT/DELETE /api/v1/settings/environments/<name>` and
  `GET/POST /api/v1/settings/environments/import` (admin).
- **Run on an environment.** New run: pick the main config or an
  environment, then all of its clusters or a subset. Any operator may run
  any environment; cluster-group membership still narrows a restricted user
  to their clusters. The choice is remembered. `POST /api/v1/runs/trigger`
  and `/runs/preflight` take `environment`.
- **Results are tagged with their environment.** Runs keep one store; each
  run records `environment` in `run-meta.json` (and `NCC_RUN_ENVIRONMENT`
  for hooks). Runs shows an Environment column and filter; Findings and the
  Overview cluster list filter by environment; run detail shows it.
- **A schedule per environment** (for example prod daily at 02:00, dev
  weekly). Settings → Schedule → Environment schedules; runs inside the API
  server through the normal run engine (`GET/PUT
  /api/v1/environment-schedules`, operator+ to change; minimum interval
  15 minutes). The OS-level schedule still runs the main config.
- **Long cluster lists stay usable at 7,000 clusters.** Overview, Insights,
  run detail, Access and New run use windowed, searchable lists with status
  filters and counts; long tag lists collapse to "+N more" with a searchable
  popover; run-detail tables page at 50 rows.
- **OpenID Connect sign-in.** Microsoft Entra ID, Okta, Google Workspace,
  Keycloak, Auth0 and other OIDC providers, configured in Settings → Access →
  Sign-in (or `/api/v1/settings/oidc`, with a discovery check at
  `/api/v1/settings/oidc/test`). Authorization code flow with PKCE, state and
  nonce in a signed single-use cookie (works across API replicas); ID tokens
  are verified against the provider's keys, then groups map to roles (default
  role `none` refuses unmapped users). Client secret is write-only. The sign-in
  page shows "Sign in with <provider>" and explains failures. Dev IdP for local
  testing: `go run ./tools/fakeoidc`.

- **Setup checklist replaces the first-time setup modal.** The old modal kept
  its progress in each browser (so every new browser saw "New install
  detected"), showed to viewers who cannot open Settings, used manual "mark as
  done" boxes, and its restore auto-skip looked for the wrong audit action. The
  checklist (`GET/PUT /api/v1/onboarding`) is derived on the server from the
  install's real state: clusters configured (sample values do not count), a
  run that reached at least one cluster, a recurring schedule, scheduled
  backups, plus optional notifications and team access. It ticks itself off,
  shows as a Dashboard card and a "Setup n/m" header button with a drawer, and
  an admin's "hide" applies to everyone. Admins can **Skip** a step that does
  not apply (it counts toward progress and can be undone) or **Finish setup**
  to retire the checklist for everyone even with steps left; it can be
  reopened from the user menu → *Setup checklist*. `PUT /api/v1/onboarding`
  takes `skip_step`, `unskip_step` and `finished`, and every change is
  audited.
- **Health & repair.** One page (System → Health & repair) for keeping the
  installation healthy, in tabs: **Checks** (the doctor checks and Heal),
  **Automatic healing** (background checks, service supervisor, run
  auto-retry, connection self-healing in runs, heal buttons, repair after
  restore, each with its state and how to change it) and **History**. It
  replaces System health.
- **Updates & backups.** A new System page for changing what is installed:
  **Updates**, **Backups** and **Migrations**. It replaces Maintenance. The
  supervisor and platform details are tabs of **Status** (Overview ·
  Supervisor · Platform; the last two for admins). Old Maintenance and
  Health & repair links (`?tab=updates|backups|migrations|supervisor|platform`,
  `?focus=backup`) open the new place.
- **Supervised upgrades.** When the stack runs under the native supervisor,
  "Back up and update" hands the upgrade to the supervisor after the
  pre-update backup. It checks free space, keeps a copy of the current
  binaries and web UI, installs the update, restarts the API and then the web
  UI, and checks that each comes back, stays up and reports the new version,
  then runs `doctor --fix --no-disruptive`. If a server does not come back
  healthy it puts the previous version back on its own. The Updates tab shows
  each step live, including through the API restart, and the job survives a
  supervisor restart (it resumes where it was). Updates are refused while a
  run is in progress. On Linux the apply-update path watcher is paused during
  the upgrade.
- **Config migration to the nested layout.** `ncc-orchestrator migrate-config`
  and Updates & backups → Migrations convert a flat config.yaml to the nested
  `schema-version: 1` layout, with a preview of every move. Settings spelled
  twice collapse to the value the runner uses (conflicts are shown first).
  Nothing is written unless the settings the runner reads stay identical, and
  the original is kept as a `.bak`. Migrations also lists secrets stored as
  plain text.
- **Four new self-heal checks.** `config-layout` (settings spelled twice),
  `temp-files` (leftovers of interrupted backups, restores and updates),
  `output-retention` (reports and run history past your retention, or growing
  without a limit) and `runtime-tuning` (settings that slow runs down). See
  docs/FEATURES_AND_CONFIG_FLAGS.md §1.2.
- **Supervisor in Status.** The native supervisor now publishes each
  server's state, uptime, restarts, probe timings and last exit (crash,
  failed health probes, port in use, …) with the end of the server's log.
  Status → Supervisor shows it with recent events and a Restart /
  Start now button per server (`GET /api/v1/health/supervisor`,
  `POST /api/v1/health/supervisor/restart`, admin-only, refused for the API
  while a run is in progress).
- **Smarter supervisor recovery.** A server that ran 2 minutes gets its
  restart budget back, so occasional crashes days apart no longer add up to
  a cooldown; failed probes in the first 30 seconds after a start do not
  count; a restart request ends a backoff or cooldown wait at once.
- **Sturdier boot services.** Linux: systemd never gives up restarting
  (`StartLimitIntervalSec=0`), 65536 open files, and the OOM killer prefers
  other processes. Windows: the scheduled task has no 72-hour time limit
  (the default stopped the supervisor after three days), restarts on
  failure, and does not stop on battery. macOS: restart throttling and a
  65536 open-file limit.
- **Platform self-heal checks.** `supervisor-health`, `service-config`
  (brings an existing boot service up to the settings above),
  `platform-arch` (Rosetta 2 / x64-on-ARM / WOW64 emulation),
  `os-limits`, `time-sync`, `inodes`, `memory-pressure`,
  `binary-quarantine` (macOS quarantine attribute, Windows Zone.Identifier;
  removed by Heal), `cgroup-limits` (container limits and OOM kills), and the
  API-side `api-runtime` (goroutines, heap, open files). See
  docs/FEATURES_AND_CONFIG_FLAGS.md §1.2.
- **Container-aware memory limit.** The API, UI and runner size the Go
  memory limit to 90% of the container's limit unless `GOMEMLIMIT` is set.
  Status → Platform shows the host and API process details
  (`GET /api/v1/health/platform`).
- **Self-heal is more precise.** Each fix is re-checked at once and reported
  as resolved or not; Heal's follow-up re-scans now check that every fixed
  check stays healthy, not only that nothing fails. A crashing check fails on
  its own instead of ending the scan. Fixes are recorded in
  `logs/selfheal-history.jsonl` (Health & repair → History), and a check fixed
  three times in a day is flagged as recurring. Heal waits for a background
  cycle already running instead of failing with "already running".
- **Redesigned Settings → Clusters & config.** Every setting config.yaml
  accepts now has a field, in eight sections (Clusters, Sign-in & connection,
  Run behavior, Reports & history, Filtering & policy, Notifications, Logging,
  Secrets) split into titled groups. New: **Self-healing** (`auto`,
  `automation-level`) and webhook **Extra headers** (`webhook-headers`) as
  name/value rows. Search finds a setting by name or YAML key; **Changed** and
  **Custom** show only edited settings or ones that differ from the default.
  Each field shows the runner default when the file does not set it, the key
  it is stored under, and **Use default** to remove an override. Lists
  (clusters, Prism Centrals, recipients, exclusions) are chips; report formats
  and severities are pick lists. Durations, URLs and quiet hours are checked
  as you type, and saving waits until they are valid. The policy gate builder
  moved into Filtering & policy, bulk file operations under **Bulk changes**,
  and the toolbar and section list stay in view while scrolling. Keys the
  form does not edit are listed with their full path, and the api, ui and
  deployment notes are labelled as server notes the runner ignores.
- **`auto` and `automation-level` work from config.yaml and the environment.**
  They were read from the command line only: config.yaml rejected them as
  unknown keys, and `NCC_AUTO` / `NCC_AUTOMATION_LEVEL` (listed by `env-info`)
  were ignored. They are now accepted flat or as `runner.automation.enabled`
  and `runner.automation.level`, and `validate-config` rejects an unknown
  level. A command-line flag still wins.
- **Tidier Findings alert table.** Column headers are small uppercase
  labels; every cell is centred vertically; handling (Open, Acknowledged,
  Resolved, Returned) is a coloured dot and label in every row instead of tags
  on some rows and plain text on others; KB links are plain links; the Detail
  preview drops the FAIL:/WARN: prefix the Severity column already shows, and
  long alert names and details show in full on hover. Column widths were
  tightened so the NCC table fits a 1440 px window without scrolling sideways.
- **Redesigned Settings → Notifications.** A summary says what is sent and
  where; each channel (email, Slack, webhook) is a card with its own switch,
  inline field checks, the latest delivery result (a failure after an older
  success is now shown as a failure) and **Send test**. **Test all channels**
  and **Send digest now** (`POST /api/v1/settings/notifications/test` with
  `kind: "digest"`) are new; tests are disabled until changes are saved,
  because they use the saved settings. Quiet hours and maintenance windows use
  time and date pickers instead of typed HH:MM and RFC 3339 text. A new **Run
  reports** group exposes the runner's `notify-digest` (one message per run
  instead of per cluster) and `notify-on-regression` (`run_reports` in the
  API).
- **Status → Run activity** is a full-width chart: runs per day for the last
  week, stacked by outcome, with totals, last run and a link to all runs. It
  replaces a fixed 220 px sparkline that sat in the corner of its panel.
- **Redesigned Settings → Schedule.** A status card says in plain words what
  runs and when (Active / Paused / Not installed), with next run, last run and
  last outcome; the form offers one-click presets and cron examples, an
  Interval / Custom cron switch, inline cron validation, and a preview of the
  next three run times (UTC on Kubernetes). Save always installs the schedule;
  **Preview** shows the exact scheduler entry in a dialog without saving.
  Rarely used fields (task name, log path, raw health) sit under collapsible
  sections.
- **Redesigned sign-in and first-password screens** (shared two-pane layout,
  responsive, minimal, in the selected app theme's colours): a product pane
  ("Automate Nutanix cluster health checks", three feature highlights,
  version) over a quiet wave ribbon in the theme accent that flows left to
  right (still under reduced motion), and a sign-in form with
  placeholder-only fields (labelled for screen readers). Directory-only (AD/LDAP) installs now get the sign-in form (it
  was hidden without local accounts); Caps Lock warning; lockouts shown as a
  warning; a notice after sign-out or when a session ends; clearer first-run
  guidance with a copyable Kubernetes command.
- **New app navigation:** a sidebar (Overview, Insights, Runs; Settings;
  System) replaces the header pills and the 13-tab Settings page; it
  collapses to icons and becomes a drawer on phones. A slim top bar shows the
  page title, search, setup progress, API status, Run and the user menu (the
  theme picker moved into it). Each former Settings tab has its own URL
  (`/runs`, `/settings/config`, `/system/audit`, …); old `/settings?tab=…`
  links redirect. Roles see the same sections as before. Shared design tokens
  and building blocks (`src/ui`) for the page redesigns that follow
  (`docs/ui/redesign-plan.md`). System Health's
  fix link for backup problems now opens Maintenance instead of Access.
- **New Overview and Findings pages.** The Dashboard is split in two:
  **Overview** (`/`) answers "is everything healthy?" — health score, checks
  needing attention, clusters checked, last run, checks by result, per-cluster
  status (worst first), recent runs, regression and policy-gate banners, and a
  slim setup-progress banner — with every block linking to the detail.
  **Findings** (`/findings`) is the former alerts table with its filters,
  sharing and acknowledge/resolve unchanged; its severity counts now cover the
  whole run and work as filters. Old shared Dashboard links redirect to
  Findings.
- **Runs page and run details.** Runs (`/runs`) has a **New run** drawer
  (config, one-off password, run options, preflight shown in place), an
  **In progress** panel with live output, queue position, estimated wait and
  Cancel, and a run history filterable to runs with problems. Each archived
  run opens a detail page (`/runs/<id>`) with per-cluster results (worst
  first, with errors), every check that did not pass, the comparison with the
  previous run, and the run's saved files. Viewers can now browse runs
  (read-only). Run statuses read the same on every page.
- **Insights reorganised into tabs.** A summary strip (health score, checks,
  clusters at risk, run duration) sits above four tabs kept in the URL:
  **Summary** (what the run is saying, results, top failing checks, findings
  to review first), **Clusters** (health ranking, reliability and versions,
  SLOs), **Trends** (failures across recent runs, comparison with the
  previous run, new/resolved and flaky checks) and **Triage** (triage queue,
  alert lifecycle, checks failing on several clusters, KB articles). With no
  results yet it says so instead of showing a red "0% Critical".
- **One health score everywhere.** The SLO panel computed cluster health
  without warnings and weighted errors like failures, so it disagreed with
  the cluster ranking and the Overview; all now use the same formula.
- **Settings and System pages tidied.** Each section opens with a one-line
  description and shares the same panel style. Notifications and Clusters &
  config show a save bar at the bottom while there are unsaved changes
  (Discard / Save; config keeps Ctrl/⌘+S and blocks saving invalid YAML).
  **System → Status** shows API health, version, authentication and platform
  at a glance, and server paths shortened in the middle with copy buttons.
  **Access** is split into tabs — Users & roles, Sign-in, Cluster groups,
  API tokens, HTTPS — and search shortcuts open the right one.
- **Polish and accessibility.** Status badges, scores and secondary text now
  meet WCAG AA contrast in all three themes (badges had 2.7–4.1:1 in the
  light theme). A "Skip to content" link is the first Tab stop, and keyboard
  focus is visible on links and custom controls. On phones the Overview stat
  tiles sit two to a row. **Schedule** shows the save bar when the form
  differs from the saved schedule (Discard puts the saved values back).
  Removed unused components and about 300 lines of dead CSS from the old
  header layout; a test now keeps hex colours and styling props out of the
  redesigned pages.
- **Findings alert table fits a 14" laptop.** At 1512px the table no longer
  scrolls sideways or clips the details button: columns are narrower, the
  table width comes from its columns, and the Detail column gets the room.
  The cluster cell is two lines (name; address and versions), and the PC
  table moves Entity type and Impact type into the details drawer below
  1600px. The filters are one row (source, search, clusters, mode, Reset,
  Copy link), and severity is filtered with the totals above them, so the
  table shows about twice as many rows. **Full page** works again in the
  sidebar layout and hides the sidebar.
- **Four new switches in Settings → Features**, now grouped as Views,
  Actions and Sign-in. All default to on, and the API enforces them
  (`403`, `NCC_API_FEATURE_DISABLED`):
  - **Alert handling** (`alert_handling`): off makes Findings read-only (no
    Acknowledge / Resolve / Reopen, checkboxes or bulk bar); marks and
    history stay visible.
  - **Automatic healing** (`self_heal`): off removes the Fix buttons on
    System → Health & repair and refuses `POST /health/diagnostics`; checks still run.
  - **Update checks** (`update_checks`): off makes no request to the release
    server and refuses in-app updates, for air-gapped or change-controlled
    sites.
  - **Opening title** (`intro_title`): off skips the intro for everyone; it
    is exposed on the public `/health` so the sign-in page can honour it.
- **Run details show each check's detail.** The Checks tab showed "—" because
  `checks-snapshot.json` stores checks without their text; the run endpoint now
  joins it from the run's aggregated rows (matched by cluster, check and
  severity), and long text is shown two lines at a time with Expand.
- **Sidebar.** Collapsed icons sit in a centred pill on hover and for the
  current page. The version sits under the product name, so it is no longer
  cut off where the name renders wider (macOS, Windows display scaling).
- **About** is in the user menu (or **More options** when sign-in is off): what
  the product does, the running build (with a copy button for support), the
  MIT license and project links.
- **Findings: clearer cluster column.** The cluster cell shows the name with
  its address underneath; AOS and NCC versions moved to their own labelled
  **Versions** column (sortable) instead of one truncated line.
- **Faster, sturdier runs across thousands of clusters.** See the engine
  section of [`docs/SCALING.md`](docs/SCALING.md).
  - `max-parallel` defaults to `0` (auto: one per cluster, up to 500); 7,000
    clusters with ~3-minute NCC runs take ~45 min instead of ~90 h at the old
    default of 4. Adaptive parallelism now backs off to 3/4 on HTTP 429/503
    (once per 5 s) instead of by one.
  - Cluster slots cover only starting, polling and reading NCC; reports and
    per-cluster notifications run in a separate pool (a 3 s webhook per
    cluster slowed a run by 18% before, ~1.5% now).
  - Status polls use the task's percentage to land just after it finishes
    (bounded by `poll-interval` and interval/5, at least 1 s).
  - The HTTP pool keeps an idle connection per cluster in flight.
  - New `retry-failed-clusters` (default 1): clusters that failed with a
    timeout, network error or rate limit are run again at the end of the run.
  - New `--resume` / `resume`: an interrupted run reuses the clusters it
    already finished (run journal; same cluster list, within 24 h).
  - `tools/fakeprism` gains `-task-duration` and a slow `/hook` receiver.
- **Fleet scale (tested with 7,000 clusters / 210,000 findings).** See
  [`docs/SCALING.md`](docs/SCALING.md) for measurements and sizing.
  - Fixed: above 20,000 findings the report API returned no rows (they live in
    `aggregated-data.json`), so Findings, Overview and Insights were empty;
    run-history snapshots now keep that file too.
  - api-server: report files and raw-log summaries are parsed once per run and
    shared (keyed by file size and time; warmed in the background), alert
    history is kept in memory, written compact and indexed by ID, and a run
    already ingested is skipped. `/report/data` went from 32 s to 0.1–0.6 s,
    alert endpoints from 1.5 s to <0.4 s, ingesting a run from 37 s to 0.9 s.
    When rows are present the checks snapshot omits its per-check lists.
    Cluster-group filtering copies instead of editing shared data.
  - Orchestrator: parses summaries from memory instead of re-reading the file it
    just wrote, keeps cluster metadata with results, drops finished progress
    bars, splits lines without copying (−45% CPU). `max-parallel` now allows up
    to 1,000 (was 100). `NCC_PROFILE_DIR` writes CPU/heap profiles.
  - UI: Findings builds rows once per report and filters them separately (search
    no longer freezes the page), resolves cluster logs and names once, works out
    KB links only for visible rows, and stops refetching the preview after the
    full report loads — all rows in 2 s instead of 9–21 s. Report requests get a
    2-minute timeout.
  - Kubernetes: api-server memory limit 2Gi with `GOMEMLIMIT`; Helm
    `apiGoMemLimit`. New `tools/fakeprism` load-test server.
- **Hardening and polish.** Knowledge-base and Prism links taken from report
  data or Prism Central now only become clickable when they are `http(s)`
  (a `javascript:` or `data:` value is dropped), and generated KB links use
  `https://portal.nutanix.com`. A page that fails to render now shows
  "This page could not be shown" with Reload, instead of blanking the whole
  app; the sidebar keeps working. The browser tab names the page
  ("Findings · NCC Orchestrator v2"). The code editor loads only the
  languages it uses (JSON, YAML, INI, HTML), which drops the TypeScript, CSS
  and HTML language workers: the built UI goes from about 16 MB to 7.3 MB.
  Logs stop polling while the browser tab is hidden. Error messages say
  "Could not …" throughout.
- **Consistent wording.** Buttons, titles and column headers use sentence
  case everywhere (e.g. "Save schedule", "Scheduler health", "Entity
  name"); section titles no longer repeat the page title; long config and
  log paths are shortened in the middle. Insights' comparison panels use the
  theme's status colours instead of fixed hex values.
- **Opening title:** when the site is opened, "NCC Orchestrator" draws itself
  in outline and fills in (React Bits `StrokeText`, built on GSAP) while the
  page behind it shows through frosted; the blur then eases away to reveal
  sign-in. Once per browser tab; click, Skip, Escape, Enter or Space skips it;
  not shown when the OS asks for reduced motion. GSAP loads in a separate
  chunk only when the title plays. New dependency: `gsap` 3.15.0 (GSAP
  Standard "no charge" license).
- **Run options builder:** `GET /api/v1/runs/extra-args` publishes the allowed
  run flags with labels and allowed values (generated from the server
  allowlist); the Runs page shows them as controls with a preview of what will
  be sent. Values outside a flag's choices (e.g. `--outputs pdf`) are rejected
  up front.
- **Readiness endpoint** `GET /api/v1/health/ready` (public, check names only):
  user store readable, runner binary executable, output directory writable.
  Kubernetes/Helm readiness probes use it; liveness stays on `/api/v1/health`.
- **Request IDs:** every API response carries `X-Request-ID` (the UI server
  mints one per request); it is recorded in audit entries, returned as
  `request_id` in error bodies, and shown in UI error toasts.
- **HTTP metrics:** `ncc_http_requests_total{route,method,code}` and
  `ncc_http_request_duration_seconds{route}` on `/metrics`, with bounded route
  labels.

### Changed

- **Docs: trusting an internal CA.** [`docs/setup/HTTPS.md`](docs/setup/HTTPS.md#trust-your-ca-in-the-operating-system)
  shows how to import a CA into the Windows, Linux and macOS trust store (and
  what to do in containers), and which connections use the store, `ca-bundle`,
  or a CA of their own.
- **Standard dialogs for About, Change password, Reset password and the
  idle warning.** Centered, with a title bar and Cancel/confirm at the bottom
  right. The idle warning shows a countdown bar and puts focus on **Stay
  signed in**, so pressing Enter no longer signs you out. About gets a Close
  button and shows the same license text as `LICENSE` (a test keeps them
  identical); the copyright now reads 2025-2026.
- **One look across the web UI.** Every theme uses one purple accent, flat
  surfaces, one type scale (12–30 px) and weights of 400/600. Colours come
  from theme tokens (a test enforces it), and antd tag colours map onto five
  status tones.
- **Pages share the same building blocks.** Schedule, Notifications, Health &
  repair, Updates, Features, Audit log, Developer and the 404 page now use the
  status line, stat tiles, panels, lists and empty state that Overview,
  Insights and Runs use. Pages, panel titles, tabs and config sections carry
  icons again, in the accent colour; empty lists show one empty icon.
- **New loaders and logo.** A data-packet loader while the app connects,
  bar/arc/grid loaders in place of antd's spinner, and a slash-and-dot logo.
- **Plainer wording.** Errors read "Couldn't …", "self-heal" is "automatic
  healing", and the Features page says what turning each switch off does.

### Upgrade notes

- **SAML with encrypted assertions:** crewjam/saml 0.5.2+ no longer
  decrypts assertions that use RSA-1_5 key transport or TripleDES. If your IdP
  encrypts with those, switch it to RSA-OAEP and AES-GCM/AES-CBC, or sign-in
  fails with an "algorithm not implemented" error. Assertions must also carry
  a NameID or the configured username attribute.
- **AD/LDAP and SAML users named like a local account are refused.** Rename
  or delete one of the two before upgrading. Several AD domains: a Global
  Catalog with `userPrincipalName` usernames, or one directory profile per
  domain or forest
  ([`docs/setup/SIGN_IN.md`](docs/setup/SIGN_IN.md#several-domains-or-forests)).
- A locked-out sole admin recovers on the host with
  `ncc-orchestrator v2-reset-password --user admin` (or
  `ncc-api-server --reset-admin`; on Kubernetes, run it in the API pod), unless
  the server runs with `--allow-admin-self-reset`.
- Run-trigger `--prom-dir` values are confined under the repo root.
- MCP server: Prism passwords are passed via `NCC_PASSWORD` only, no longer
  also as `--password` on the command line (visible in the process list);
  `create_schedule` refuses a custom `command` unless
  `NCC_MCP_ALLOW_SCHEDULE_COMMAND=true`.
- Runner email: subject/From/To header values are flattened and encoded, so
  CR/LF in templated run data can no longer inject headers.
- **Repository layout (building from source).** The root now holds only
  project metadata. The runner moved to `cmd/ncc-orchestrator/` (build with
  `go build ./cmd/ncc-orchestrator`, not `go build .`); the release build is
  `scripts/binaryGO.txt` / `scripts\binaryGO.cmd`; source-build Dockerfiles
  are in `build/docker/` (`docker-compose.yml` already points there); the
  reference config is `examples/example_config.yaml`; release notes are in
  `docs/releases/`; `Prometheus.md` and `IMPROVEMENTS.md` are now
  `docs/PROMETHEUS.md` and `docs/ROADMAP.md`. Release assets, installed
  file names and the install layout are unchanged.
- **Run config selection (breaking for API clients).** `config_path` on
  `/api/v1/runs/trigger` and `/runs/preflight` must now be the main config or
  an environment file; other YAML files under `configs/` are refused. Turn
  them into environments (Settings → Clusters & config → Environments →
  Import), which keeps only their `runner:` part. The old "Config files"
  switcher in the config editor is gone. A saved run-config preference that
  pointed at another file falls back to the main config.

### Fixed

- **An environment chosen by file path was refused when the install folder
  is reached through a symlink or a Windows short name** (for example macOS
  `/tmp`, or `C:\Users\RUNNER~1`) with "runs use the main config or an
  environment". Choosing an environment by name, as the dashboard does, was
  not affected.
- Error messages on the Access page and in personal tokens read "Could
  notcreate user", "Could notdelete user" and so on (missing space).
- **Two admins saving the Kubernetes schedule could overwrite each other.**
  The schedule now carries the CronJob's `resourceVersion`; a save from a
  stale form gets 409 (`NCC_API_SCHEDULE_CONFLICT`) and the page reloads the
  current schedule. Clients that send no version keep last-write-wins.
- **A self-heal retry of an environment run kept its environment.** The retry
  now runs against the same environment file and keeps the run's source,
  instead of falling back to the main config.
- **The first-run admin password no longer reaches log files**; it is printed
  to the console only.
- **Frontend on the latest Ant Design and Vitest.** Ant Design 6.7.0,
  Vitest 5.1.0 (with coverage-v8), jsdom 31, Vite 8.3.6 and TanStack Query
  5.107.1. The pagination test that held these back clicked a page's `<li>`,
  which `@rc-component/pagination` 1.7 no longer handles (the page link does);
  browsers were unaffected. The props antd 6.7 deprecates (`Drawer width`,
  `addonAfter`, `List`, `iconPosition`, `Steps description`, `rowKey` index)
  are replaced, so tests run without antd warnings. See
  docs/THIRD_PARTY_DEPENDENCIES.md.
- **Jump to (Ctrl/⌘+K) shows only pages you can open**, and leaves Ctrl/⌘+K
  to the YAML editor while it has focus (Monaco uses it for chords such as
  Ctrl+K Ctrl+C).
- **Sending a notification no longer rewrites config.yaml.** Every alert
  (run results, self-heal, digest) saved its delivery status by rewriting
  config.yaml, which reformatted it and dropped comments, even with no
  channel enabled. Delivery status now goes only to the notifications status
  file.
- **Kubernetes schedule from Settings → Schedule.** On Helm installs it
  could not work at all: the API looked for the `ncc-v2-runner` CronJob (the
  chart names it `ncc-orchestrator`) and the chart's Role had no CronJob
  permission. The CronJob name is now `--runner-cronjob` /
  `NCC_RUNNER_CRONJOB` (set by the chart) and both Roles grant only `get` and
  `patch` on that one CronJob (the Kustomize Role previously allowed
  create/delete on every CronJob and Job). The form no longer replaces a
  custom cron set with kubectl or Helm by the default interval, a custom cron
  clears the stale interval annotation, intervals that would fire unevenly
  (45m, 5h, 2d) are refused instead of rounded, and a new **Pause scheduled
  runs** switch suspends the CronJob (removing a schedule used to send an
  empty schedule, which the API server rejects). A CronJob deployed with a
  schedule now reports as configured, health shows its last scheduled run
  and outcome, invalid input answers 400 rather than 502, and a missing
  CronJob or RBAC rule gives an error that names the fix.
- **Two nested spellings of one setting gave a random result.** When a config
  set both `runner.policy.flaky-lookback-runs` and
  `runner.filtering.flaky-lookback-runs` (likewise the policy gates), which
  value the runner used changed from run to run. The `runner.policy` spelling
  now always wins, and `config-layout` reports the duplicate.
- **Clusters & config showed wrong values for nested config files.** The
  form knew 37 of the runner's nested (`schema-version: 1`) paths, so with the
  shipped example config, settings such as run history, retention, certificate
  checks and most email, webhook and Slack fields showed their defaults, and
  editing one added a duplicate top-level key. It now reads and writes all of
  them in the file's own layout. Lists showed as raw JSON (`["10.0.0.1"]`),
  and some fields were marked as changed right after loading.
- **PC discovery API "Legacy" broke the config.** The runner accepts only v3
  or v4 for `discover-api-version`; the option is now v3. The request timeout
  and Prometheus folder hints showed the wrong defaults (30s, outputfiles/prom
  instead of 20s and promfiles).
- **The policy gate builder started empty for nested config files.** It looked
  for a top-level `policy-gates:` line and missed `runner.policy.gates`. The
  password-to-secret helper wrote top-level keys into nested files.
- **Full-page alert table had no pager.** It rendered every matching alert
  and replaced the pager with a count. It now keeps the pager (and page size)
  pinned under the rows.
- **macOS-built release archives carried Mac metadata.** `binaryGO.txt`
  passed `--no-mac-metadata`, which stops `._*` files but not extended
  attributes (`com.apple.provenance`, `com.apple.quarantine`). bsdtar stored
  those as `LIBARCHIVE.xattr.*` headers, so GNU tar warned on every file. The
  script now packs with `--no-xattrs --no-acls --no-fflags`, removes
  `.DS_Store`, `._*` and `__MACOSX` from the staged tree, clears extended
  attributes before packing, and builds zips with `zip -X` (no extra file
  attributes). The fallback without `--no-mac-metadata` that dropped all of
  this on older tar versions is gone: options are picked for bsdtar or GNU tar.
- **Release script on Windows without `zip`:** the Python fallback picked the
  Microsoft Store `python3` stub, so building the Windows stack zip failed. It
  now uses the first Python that actually runs.
- **Viewers saw Acknowledge, Resolve and Reopen** on Findings alerts (and
  Resolve under Insights → Alert aging) although the API refuses them with
  403. They now see the handling history with a note that an operator can
  change it.
- **Notification settings could corrupt a nested config.yaml.** Opening the
  Notifications page rewrote the file, and saving copied every nested setting
  (credentials, clusters, …) to a top-level key. Top-level keys win, so later
  edits on the Clusters page were silently ignored, and the password was
  stored twice. Settings are now written where the file keeps them, reading
  never writes, and identical top-level copies left by the bug are removed on
  the next save (copies that differ are kept, since the runner used them).
- **The scheduled health digest never sent.** Its interval was dropped when
  settings were reloaded, so it was never due (and re-saving failed with
  "digest interval"). Its switch also turned on the runner's unrelated
  `notify-digest` (one report per run); the two are now separate settings.
- **Notifications:** "test all" demanded that email, Slack and webhook were
  all turned on, and now tests the channels that are on; Slack and email
  messages were the raw JSON payload and are now readable text; this server's
  webhook calls now send `webhook-secret` (`X-NCC-Signature`) and
  `webhook-headers` like the runner's; email honours `email-use-tls` and
  `smtp-insecure-skip-verify`, and port 465 (implicit TLS) works for both the
  server and the runner instead of timing out; webhook URLs must be http(s);
  maintenance-window notes are kept; turning on the digest or quiet hours
  without touching the frequency or time zone no longer fails to save.
- **Schedule preview no longer saves.** A host `PUT /api/v1/schedule` with
  `print_only` stored the previewed values as the saved schedule although
  nothing was installed; previews now return `preview: true` and leave the
  stored schedule alone.
- **Windows: a cron expression is refused instead of ignored.** Windows
  Scheduled Tasks only run on an interval, so `create-schedule --cron` (and
  the UI) silently installed the interval instead. It now fails with a clear
  message, and the Schedule page blocks saving a cron on a Windows host.
- **`/api/v1/jobs/{id}`.** DELETE on a queued job only set a flag, so the run
  still started later; it now uses the same cancel path as the Runs page and
  is audited. Job IDs are validated before they are used as file names
  (a backslash ID could read JSON files outside `outputfiles/jobs` on
  Windows), and finished runs report `succeeded` instead of `done`.
- **MCP `ncc://runs/{id}/…` resources** could read files outside
  `outputfiles/runs` with a `..` run ID.
- **Run-history retention skipped API runs.** Archived runs are now named by
  run ID (`20261103T081500Z-001`), which `retain-last` / `retain-days` did not
  recognise, so they were never pruned.
- **API rollouts could stall** with the new `DoNotSchedule` spread rule: a
  tainted control-plane node counted as an empty zone, so the surge pod never
  scheduled. The rule now sets `nodeTaintsPolicy: Honor`.
- **Windows: process liveness always reported "dead".** `Process.Signal(0)` is
  unsupported on Windows, so restore could overwrite a running stack, a second
  supervisor could start, `v2-stop` always waited the full timeout and then
  force-killed, and the api-server deleted the heartbeat of every running
  scheduled run (hidden from Active Runs). Windows now queries the process
  object (`internal/procutil`) and matches stale pid files by executable name.
- **Windows: the file secrets provider rejected every secrets file** ("permissions
  are too open (0666)"): Windows has no POSIX mode bits.
- **Run extra args:** the allowlist contained flags the runner does not have
  (`--no-html`, `--output-dir`, `--log-dir`, `--cluster-file`, `--compare-with`,
  `--maintenance-window`) and valueless entries for flags that take a value, so
  runs were accepted and then failed with "unknown flag" — including the
  samples shown in the Runs page, API Explorer and OpenAPI. The allowlist now
  matches the runner (`--clusters`, `--prom-dir`, `--outputs`,
  `--severity-filter`, `--quiet-hours`, `--maintenance-windows`, `--dry-run`);
  retired names return 400 with a hint.
- **Long operations were cut off.** Preflight (120 s), backup create/verify/
  download, support bundle (2 min) and restores (3 min, 50 MiB upload) ran
  past the 15 s read / 60 s write server timeouts and the UI's 30 s client
  timeout, so the UI reported failures for work still running. These requests
  now get per-request deadlines in the api-server and UI proxy, and matching
  client timeouts.
- **SMTP had no timeouts** (api-server and runner): a stalled relay hung the
  test-notification request and the run's notification stage indefinitely.
  Sends now run under a 30 s deadline. The runner no longer attempts an empty
  AUTH against unauthenticated relays.
- A malformed webhook URL could panic the api-server notification path.
- **Graceful shutdown:** the api and UI servers now drain in-flight requests
  (up to 20 s) on SIGTERM/SIGINT instead of cutting them off during rolling
  updates, `systemctl stop` and `v2-stop`.
- Dashboard: with no completed checks the health pill showed a red "0.0%"
  (read as "everything failed"); it now shows a neutral "—" with an accessible
  "no completed checks yet" label.
- First-time setup: step titles ("Connection", "Configuration") broke
  mid-word in the 760 px modal; titles now sit under the step icons.
- **User-store changes could be lost across API replicas.** Each replica saved
  its cached copy of the whole document, so a write on one replica (even a
  PAT last-used update) could undo a deletion, demotion, token revocation, or
  "sign out everywhere" made on another within seconds. Every change now
  reloads the stored document first (under a file lock for the file store),
  and the Kubernetes Secret store saves with a `resourceVersion` precondition;
  a concurrent conflict returns `409 NCC_API_STORE_CONFLICT` instead of
  losing data.
- **Restore is transactional.** Files are staged and swapped in with the
  previous versions kept aside; a failure part-way (size cap, disk full,
  locked file) rolls everything back, including `frontend-dist`, which used to
  be deleted up front.
- **Restoring from the sign-in or first-password screen could not use the
  default encrypted backups**: the file picker hid `.tar.gz.enc` and there was
  no passphrase field. Both screens now share one restore dialog that accepts
  encrypted backups and a passphrase.
- Runs page on token-only installs: the per-user config preference request
  404'd inside the same `Promise.all` as the config list, so the list stayed
  empty and an error was shown.
- A validly signed session with an unknown or empty role was treated as
  admin; it is now rejected.
- The UI server no longer routes its API traffic (which carries the admin
  token in token mode) through `HTTP(S)_PROXY`.
- Golden-report tests failed on CRLF (Windows) checkouts; fixtures are now
  pinned to LF. Several tests assumed POSIX paths.

### CI

- Windows `go vet` + `go test` job; advisory full `npm audit`; Dependabot for
  Go modules, npm and GitHub Actions.
- Frontend tests unmount what they render after every test. Pages left
  mounted could crash with "window is not defined" after a test file ended,
  failing CI on Linux although every test passed.

## [2.2.1] - 2026-10-24

Quick security release for the eMudhra certificate compromise (CA bundle
kept current in images) and Node.js CVE-2026-111497 (build toolchain pinned to
26.12.1), plus bug fixes, alert history, security hardening, and integration
docs. Release notes: [`RELEASE_NOTES_v2.2.1.md`](docs/releases/RELEASE_NOTES_v2.2.1.md). See
`docs/security/security-assessment-2026-10.md`
and [`docs/integrations/third-party-alert-integrations.md`](docs/integrations/third-party-alert-integrations.md).

### Fixed

- **Acknowledged/resolved NCC alerts were cleared after a new report.** Root
  causes: the marks file lived in `outputfiles/`, which the runner's artifact
  retention prunes after every run; API replicas on a shared volume (Helm
  default: 2) raced on read-modify-write (the GET after a new run rewrote the
  file) and shared one temp file name; "reopen" deleted the record. Marks now
  live in a persistent lifecycle store (`<repo-root>/.ncc-api-alert-lifecycle.json`)
  updated under a cross-process lock; the old file is imported once and kept as
  a compatibility mirror; retention protects it, `feature-flags.json`, and the
  `aggregated-data.json` sidecar.
- **Successful runs showed "—" as status.** The runner omitted `exit_code`
  when it was 0. It now always writes `exit_code` and `status`; the API returns
  an explicit `status` (`success`/`partial`/`failed`/`triggered`/`trigger_failed`/`unknown`)
  and recognizes summaries from older runners.
- **In-app upgrade failed on Windows.** Running `.exe` files cannot be
  overwritten on Windows; the installer now moves running binaries aside,
  activates the new ones, and rolls everything back on failure. Updates that
  could not be activated no longer report success. The restarter detaches from
  the parent console/job.
- `/api/v1/runs/active` was polled by five independent timers; a single poller
  now serves all views (idle every 30 s, active every 3 s, paused in hidden
  tabs, backoff on errors).
- **`docker compose build` failed.** `Dockerfile.api`/`Dockerfile.ui` used
  `golang:1.27.1-alpine` while `go.mod` requires 1.27.3 (`GOTOOLCHAIN=local`),
  and `Dockerfile.ui` did not copy `example_config.yaml` (broken since v2.1.0).
  Guarded by `release_dockerfiles_test.go`.
- `ci.yml` was rejected by GitHub (`runner.temp` in a job-level `env`), so CI
  had not been running.
- README instructions that did not work (`run` subcommand, archive layout,
  required secrets, Compose over HTTPS) were corrected.

### Added

- **NCC alert history API:** `GET /api/v1/alerts/ncc`, `/api/v1/alerts/ncc/events`,
  `/api/v1/alerts/ncc/{id}`, `POST /api/v1/alerts/ncc/{id}/{acknowledge|resolve|reopen}`.
  UUIDv4 instance ids, stable `finding_id`, detection vs. operator state,
  append-only events, cursor paging, cluster-group scoping,
  `--alert-history-retain-days` (default 365).
- Prometheus gauges `ncc_alerts_active{state,detection,severity}` and friends.
- Typed OpenAPI schemas for `/api/v1/alerts/ncc`, `/events`, and `/{id}`.
- Dashboard **Lifecycle** card in the NCC alert panel (age, last reported,
  recurrences with the last resolution, severity changes) and an Insights
  **Alert aging and recurrence** card (age buckets per cluster, median time to
  acknowledge/resolve, recurring findings, open alerts no longer reported).
- gzip compression of API JSON responses.
- `--audit-log-keep` (default 10 rotated generations; previously 1).

### Security

- Backups are encrypted by default (`NCC_BACKUP_ENCRYPTION=required`); a
  plaintext backup is refused with `412 NCC_BACKUP_ENCRYPTION_REQUIRED`.
  **Behavior change:** configure `NCC_BACKUP_KEY_FILE`/`NCC_BACKUP_KEY` (or a
  passphrase per backup), or set `NCC_BACKUP_ENCRYPTION=optional`.
- `/api/v1/health` no longer exposes paths, token locations, or storage
  details to anonymous callers; other viewer endpoints return relative paths.
- Login throttling per account+source, account, and source, with progressive
  lockout and shared state across replicas; `X-Forwarded-For` only from
  `--trusted-proxy-cidrs`, parsed right-to-left.
- `--require-encrypted-user-store`; optional `master-key`/`backup-key` secret
  wiring in Kubernetes manifests and Helm.
- More endpoints rate limited; `ReadHeaderTimeout`/`MaxHeaderBytes` set.
- Build toolchain pinned to Node.js 26.12.1 (CVE-2026-111497); images upgrade
  `ca-certificates` at build (eMudhra CA distrust). The published
  `deploy/docker` images no longer restore a pre-upgrade CA bundle afterwards.
- Email notifications parse sender/recipient addresses, encode the subject,
  and base64-encode the body (header injection). **Behavior change:** invalid
  addresses now fail the send.
- Admin password resets no longer write the new password to the server log
  (read it from `.ncc-initial-admin-password` or the Kubernetes Secret).
- `ncc-ui-server --health-check` verifies the server's own certificate over
  HTTPS instead of skipping verification.
- `dompurify` override raised to `^3.4.17` (GHSA-cg2g-xh64-v4q7,
  GHSA-mrv2-3pqr-j5jr, GHSA-c6gr-qvv4-5v3f).

### Changed

- GitHub Actions on the Node 24 runtime (checkout/setup-go/setup-node v7,
  CodeQL v4, attest v4); third-party actions pinned by SHA; no dependency
  caches or persisted credentials in publishing workflows.
- golangci-lint v2.15.0 with `.golangci.yml`; existing lint findings fixed
  (unused code removed, dead assignments, unchecked errors).

---

## [2.2.0] - 2026-09-25

Adds Prism Central serviceability alerts (PC · Beta) alongside NCC
findings, NCC acknowledge/resolve marks, and administrator feature
switches. Kubernetes installs are replica-safe (shared JWT, user-store
reload, backup lock) and serve HTTPS from the UI with a stack-managed
self-signed certificate (replaceable in Settings), the same way a Linux
`v2-start` does.

### Added

- **NCC alert acknowledge and resolve.** The expanded NCC alert (not Prism
  Central) has Acknowledge, Resolve, and Reopen. The signed-in user is stored
  with the mark in `outputfiles/ncc-alert-dispositions.json` and written to
  the audit log as `alerts.ncc.acknowledge`, `alerts.ncc.resolve`,
  `alerts.ncc.reopen`, or `alerts.ncc.auto-reopen`.
  `GET /api/v1/alerts/ncc-dispositions` is viewer-readable; `POST` is
  operator+ (`acknowledge`, `resolve`, `reopen`; optional `note` and
  `run_at`; bulk `items` up to 200). A later run that still reports a
  resolved check clears that mark and moves the row to **Returned**.
  Insights and the dashboard handling chips show Needs attention,
  Acknowledged, Resolved, and Returned. The alert list can fill the page
  under the header.
- **Optional views.** `GET /api/v1/features` (viewer+) and `PUT` (admin)
  persist `outputfiles/feature-flags.json`. Keys: `insights`, `pc_alerts`,
  `pc_discovery`, `run_comparison`, `flaky_checks`, `slo`, `ncc_log_index`.
  Missing keys stay on. Settings → Features saves immediately. A disabled
  page shows a note; administrators can turn it back on from that page.
  Health checks keep running.
- **Prism Central alert retrieval and filtering.** `GET /api/v1/alerts` reads
  configured `pcs` / `prism-central-url` targets using the configured
  `nutanix-v4-api-version`, fetches targets concurrently, applies
  `isResolved` filtering at Prism Central, and returns normalized PC alert
  rows. The endpoint accepts `resolved=No|Yes|all` and defaults to `No`.
- **Stateless hybrid auth (JWT + hashed PATs) for horizontally scaled API replicas.**
  Browser sessions are HMAC-SHA256 JWTs (`Authorization: Bearer` or HttpOnly
  `auth_token` cookie, `SameSite=Lax`) signed with shared `NCC_JWT_SECRET`, so
  2+ Kubernetes / systemd / Windows replicas can verify sessions without a
  local session file. Personal access tokens stay SHA-256 hashed at rest
  (`ncc_pat_` + 32 random bytes) and are compared with constant-time
  equality. Legacy `NCC_API_TOKEN` / `NCC_API_STATIC_TOKEN` / `--token-file-path`
  static bearers and HMAC `ncc_session` cookies keep working. New self-service
  aliases: `POST /api/v1/users/me/pats` (plaintext shown once) and
  `DELETE /api/v1/users/me/pats/{id}`. Auth attempts are counted on `/metrics`
  as `ncc_api_auth_success_total` and `ncc_api_auth_failure_total{reason=}`.
  If `NCC_JWT_SECRET` is unset on a host/VM process, a 32-byte secret is
  generated in memory with a prominent warning (replicas will not share
  sessions). Kubernetes requires Secret key `jwt-secret` and refuses to start
  without it. Pinned by
  `internal/auth` tests and `TestJWTAuthTokenCookieAccepted`,
  `TestUsersMePATsCreateAndRevoke`.
- **UI cookie credentials and self-service PAT manager.** The SPA sends
  `credentials: include` on every API call so the HttpOnly `auth_token` JWT
  cookie is presented even when the UI and API differ by host or port. A 401 on
  a protected route clears client cache and redirects to `/login`. Users mint,
  list, and revoke personal access tokens against `GET/POST/DELETE
  /api/v1/users/me/pats`; the plaintext `ncc_pat_…` secret is shown once with a
  copy button. `NCC_CORS_ORIGIN` overrides `--cors-origin` and CORS responses
  include `Access-Control-Allow-Credentials: true`.
- **Fast dashboard alert loading.** The dashboard renders unresolved PC alerts
  first, warms the complete alert-history cache in the background, and shows a
  loading indicator while that background request is active. PC responses use
  a configurable five-minute cache (`pc-alerts-cache-ttl`).
- **PC cluster UUID → name/IP dictionary.** Discovery now keeps Prism
  `ext_id` with cluster name and address. `GET /api/v1/alerts` resolves UUID
  alerts to those identities, returns `cluster_map`, and applies cluster-group
  filters on name, UUID, or IP. Pinned by `TestNormalizePCAlertKeepsUUID`,
  `TestAllowedClustersPrismCentralExpansion`.
- **Kubernetes-aware System Health.** Diagnostics run PVC-safe doctor checks
  (config, storage, secrets, backups, runs, logs) and API probes for JWT, the
  user Secret, Secure cookies, the UI TLS files on the PVC, and a writable PVC. Host
  supervisor/PID/SELinux/local TLS-file checks are omitted. The Health UI
  treats Deployments/CronJob as the process owner.
- **UI HTTPS on Kubernetes (self-signed + BYO).** UI pods pass
  `--auto-tls-dir /data/tls` and mint a self-signed cert on first start
  (shared PVC, flocked). `GET /api/v1/settings/tls` reports
  `managed_by=stack` with `mutation_supported=true`; generate/upload
  writes `/data/tls/ui.crt`+`ui.key` and UI pods hot-reload. Revert
  restores the self-signed pair (HTTPS stays on). Ingress, when used,
  is SSL passthrough to that UI certificate. Pinned by
  `TestKubernetesTLSIsStackManaged`, `TestCookieSecureKubernetesDefaultsOn`.
- **Replica-safe scheduled backups on Kubernetes.** Snapshots write to
  `/data/backups`, include the PVC `config/`/`auth/`/`logs/` layout, and take
  an advisory flock so two API replicas cannot snapshot at once.
- **Horizontal API scaling on Kubernetes.** Default API replicas are 2.
  `NCC_JWT_SECRET` (`jwt-secret` on `ncc-v2-secrets`) is required in-cluster.
  The user Secret reloads every 2s across replicas. UI pods use
  `--login-mode on`. Image-tag env vars (`NCC_IMAGE_TAG`,
  `NCC_ORCHESTRATOR_IMAGE_TAG`, `NCC_UI_IMAGE_TAG`) drive installed-component
  versions so the API image is not expected to contain `ncc-ui-server`.
- **Settings jump palette (⌘K / Ctrl+K).** Jump to TLS, users, LDAP/SSO,
  backups, health, and other Settings tabs. Destinations use
  `/settings?tab=&focus=` and scroll the matching card into view.
- **Shareable dashboard URL.** Filter state (NCC/PC source, severity, cluster,
  search, compare mode) is the address bar; Copy link copies a URL that
  restores the same view, the same way Insights uses KB links.
- **Richer Prism Central alert inspector.** Expanding a PC alert shows
  status, entity/cluster, timeline, message, root cause, KB articles, and
  identifiers (not just a tag dump). `GET /api/v1/alerts` now keeps
  `root_cause`, `ext_id`, `service_name`, and flattened `kb_articles`.

### Changed

- **Alerts tables omit the Source column.** NCC vs **PC · Beta** is selected
  by the dashboard toggle; each source keeps its own column layout.
- **Operator wording.** Settings Advanced (API, saved reports, run files)
  replaces the former Developer labels. Feature, Insights, and empty-state
  copy describe what the operator sees, not how files are scanned.
- **Dashboard visual system.** Hero, filter toolbar, and Alerts tiles share
  the same title, statistic, pill, and card tokens (padding, radius, tabular
  figures). The Alerts table grows with leftover viewport height instead of a
  fixed 620px scroll area, and still scrolls internally on short screens.
- **Host/VM JWT secret still optional.** An unset `NCC_JWT_SECRET` on a
  non-Kubernetes process still mints an in-memory key and logs a replica
  warning. Kubernetes refuses to start without the shared secret.
- **Release builds.** `binaryGO.txt` compiles Linux, macOS, and Windows
  binaries in parallel (a Linux or Windows host can cross-compile the other
  two) and checks each file is ELF, Mach-O, or PE. `binaryGO.cmd` runs the
  same script from Windows. It also checks that VERSION / Helm / k8s /
  frontend stamps match, and can refresh Go and npm dependencies. Every
  binary is linked with `main.Stream` (default `Release`) plus version,
  revision, build date, and Go version. API and UI container builds read
  `VERSION` and stamp the same Stream. `--docker` / `--push` are optional
  and package the Linux binaries with `docker` or `podman` (`--engine`).
  `--images-only` builds just those images. Tags are `name:VERSION` and,
  for a Release stream, `name:latest`.
  A Podman machine is given the host trust store so base-image pulls work
  through TLS inspection; that CA is not left in the image.

### Fixed

- **Some clusters stayed as a UUID.** Cluster matching now treats a URL, a
  host with a port, `urn:uuid:`, and a braced UUID as the same cluster. The
  Alerts table prefers a name, then an IP or URL, when the only other value
  is a UUID.
- **An unedited sample config no longer looks like a connection error.**
  Generated and example configs use `REPLACE_WITH_CLUSTER_IP`. Running one
  stops before any cluster is contacted and names the field to replace.
  Sample mail, webhook, and Slack hosts are rejected only when that channel
  is turned on. `example_config.yaml` lists every runner option with its
  CLI flag and `NCC_` variable. `env-info` prints those variables and
  masks secrets. HTTP pool, email templates, webhook template, and the
  Prism Central alert cache now have flags as well as env vars.
  `webhook-secret` stays env/config only.
- **PC alerts showed a cluster UUID instead of the cluster name.** Alerts that
  only include `clusterUUID` now resolve through Prism Central discovery.
- **Kubernetes “ui-server: Component not found” / out-of-sync.** Component
  status no longer execs a missing `ncc-ui-server` binary in the API image.
- **Kubernetes scheduled backups missed PVC state.** Install-dir for backups
  is the volume root (`/data`) rather than only `/data/config`.
- **VM provisioning templates.** Added cloud-init for Ubuntu/Debian and
  RHEL/Rocky plus Windows Sysprep/PowerShell templates. They download and
  verify a configurable full-stack release, install boot-starting services,
  create configuration placeholders, and prepare the standard UI/API ports.
- **Unified rotating logs.** Supervised API/UI output now uses bounded
  50-MiB rotating writers with five compressed backups and 30-day retention.
  VM templates place runner, API, UI, scheduler, and supervisor logs under one
  `logs/` directory, while `doctor --fix` remains available for size checks
  and immediate cleanup.
- **Canonical configuration schema.** `example_config.yaml` now uses
  `schema-version: 1` with nested runner, storage, API, UI, deployment,
  logging, and notification sections. Legacy flat keys are normalized into the
  same runtime model, and the UI can edit canonical values.
- **Canonical preflight and self-heal validation.** `validate-config`,
  `preflight-check`, and `doctor` share schema validation. `doctor --fix` can
  add a missing schema version safely, while unsupported versions fail closed.
  Kubernetes skips host-only lifecycle checks.
- **Persistent Kubernetes configuration edits.** The API and runner now share
  a PVC-backed config file seeded from the ConfigMap only when absent, so
  Settings changes survive API restarts and apply to future CronJob runs.
- **Login splash no longer hangs after Generate cert.** `/auth/me` and `/health`
  time out after 8s; the splash shows Retry / Sign in after 6s instead of an
  infinite spinner. Header health is the API reached through this UI and is
  clickable to retry.
- **HTTP login warns when Secure cookies cannot stick.** Non-localhost HTTP
  shows a link to the HTTPS URL plus fingerprint / download for the
  self-signed UI certificate (`GET /api/v1/tls/public`, PEM only, no key).
- **Empty dashboard points at Config.** First-run empty state links to
  Settings → Config as well as Runs.
- **Alerts table pager now changes rows.** Pagination lives outside the
  overflow-hidden table host (so it stays visible) and the virtual table is
  given only the current page slice. Changing page or page size replaces the
  visible alerts and scrolls back to the top. Full-page mode shows every
  matching alert under the header; the filter bar stays in document flow so
  it does not cover the table.
- **Operator Settings no longer toast “only admin is allowed” on load.**
  Schedule listed config files from admin-only `GET /api/v1/settings/configs`.
  It now uses `GET /api/v1/runs/configs` (operator+), the same catalog Runs
  already used. Hidden Settings tabs unmount, so opening Connection does not
  fire Schedule/Runs/Logs/Audit requests in the background.
- **In-app update restart and version rollback.** The detached systemd
  restart script no longer joins `if`/`then` with `; ` (which produced
  invalid `then;` on 2.1.0 and skipped `systemctl restart`). Pre-update
  snapshots use `v2-backup --include-stack` so **Rollback last update**
  restores the previous orchestrator/API/UI binaries and `frontend-dist`,
  not only config. Host/VM installs also register a systemd path unit
  (`ncc-orchestrator-apply-update.path`, CLI `v2-install-update-watcher`)
  that restarts the supervisor when those binaries change, so an upgrade
  started by an older API still loads the new version. Kubernetes is
  unchanged (image rolls).

### Security

- **Toolchain and dependency refresh.** Go directive `1.26.5 → 1.27.1`,
  `golang.org/x/crypto` `0.55.0 → 0.57.0`, MCP Go SDK `1.7.0 → 1.8.0`, and
  other module patch/minor updates. Frontend packages moved to current
  Ant Design 6.6, React 19.3, Vite 8.3, and monaco-editor 0.57. Docker
  images use `golang:1.27.1-alpine`, `node:26-alpine`,
  `alpine:3.24` (3.20 is EOL), and `busybox:1.37` for Kubernetes init
  containers. CI scans `govulncheck ./...` and
  `npm audit --omit=dev`; frontend tests and production audit now run in
  `.github/workflows/ci.yml`.

## [2.1.1] - 2026-08-17

Patch release fixing a severity-classification issue in v2.1.0's Alerts table: a cluster whose NCC run fails outright is no longer tagged `FAIL` (misrepresenting "NCC never ran" as "NCC found a real failing check"). No breaking changes; all v2.1.0 invocations keep working.

### Fixed

- **A cluster that failed to run showed as a `FAIL` alert, misrepresenting "NCC never ran" as "NCC found a real failing check".** The synthetic `"NCC run failed"` row (added in v2.1.0 to keep a connection/auth/timeout failure visible in the Alerts table instead of the cluster silently vanishing) was tagged `FAIL`, the same severity as a genuine failing NCC check, which conflated "no finding" with "a real finding" and inflated FAIL totals/regression counts (`new_failures`) with connectivity noise unrelated to actual cluster health. It's now tagged `UNKNOWN` (already a recognized severity in the Alerts table/dashboard), and its Detail carries the real error plus an actionable, error-class-specific remediation hint (`runFailedRemediation` — e.g. "reduce --max-parallel, increase --timeout" for a network/timeout failure, "verify the username/password" for auth) instead of just the raw error; there's no real NCC KB article for "couldn't reach the cluster", so the KB column intentionally stays empty. Separately, severity priority (Alerts table default sort, dashboard hero pills/filter chips) now ranks `WARN` ahead of `ERR` — previously `ERR` outranked `WARN`, which is corrected app-wide (`ClusterTable.tsx`'s `severityRank`, `DashboardPage.tsx`'s `SEVERITY_META`) to `FAIL > WARN > ERR > INFO > UNKNOWN`. See [`RELEASE_NOTES_v2.1.0.md`](docs/releases/RELEASE_NOTES_v2.1.0.md#known-issues-fixed-in-v211) for the known-issue writeup and workaround that applied to v2.1.0. Pinned by `TestBuildClusterChecksSnapshotFromResultFailure`, `TestRunFailedRemediation`.

### Changed

- Version bumped to `2.1.1` across `VERSION`, the orchestrator/api/ui/mcp `main.Version`/`serverVersion` defaults, the OpenAPI spec version, `binaryGO.txt`, `frontend/package.json`, the Helm chart, and the `k8s/` image tags.

---

## [2.1.0] - 2026-08-10

Major **authentication + autonomic-operations** release on top of a maintenance/hardening base. It adds full interactive **login and RBAC** (`admin` / `operator` / `viewer`) for the api-server — local password accounts, SAML SSO, and LDAP / Active Directory login, a first-run **admin bootstrap** (random password + forced change), runtime user & SSO management in the UI, role-bearing session cookies with CSRF, self-service **personal access tokens**, **cluster groups** for membership-based access control, **HTTPS by default** with in-app certificate management, and a Kubernetes **Secret-backed user store encrypted at rest**. On top of that it makes the v2 stack **self-running and self-healing**: a single native **supervisor** (`v2-supervise`) with a cross-platform **boot-service installer** (`v2-install-service`), a **systemd-timer scheduler backend** alongside cron, an active **`doctor --fix` self-heal subsystem** (config / storage / secrets / backups / runs / TLS / process / log remediations) surfaced in a new **System Health** panel, **operational `/metrics`** with a starter Grafana dashboard, optional **AES-256-GCM envelope encryption** for the file-backed user store, consistent **UTC-on-the-wire / browser-local-in-the-UI** timestamps, and a refreshed Schedule settings page. It also closes a checksum-verification gap in `v2-bootstrap`, adds notification observability and templating, hardens TLS / notifications / process supervision, exposes NCC run metrics over the api-server `/metrics` endpoint, adds OpenTelemetry tracing, adds `v2-backup`/`v2-restore`, improves the Windows self-update experience, refreshes dependencies, and carries out the first wave of the `goNCC.go` package extraction (six new `internal/` packages). No breaking changes; all v2.0.x invocations keep working. **Affiliation note:** independent open-source project; not affiliated with or endorsed by Nutanix, Inc.

### Added

- **systemd-timer scheduler backend (alongside cron) + first-class boot-service installer (`v2-install-service`).** Two related scheduling/boot improvements for systemd hosts:
  - **`create-schedule --type systemd`** installs the recurring NCC scan as a systemd **timer** (`ncc-sched-<task>.timer`) driving a oneshot **service** under `/etc/systemd/system`, instead of a crontab entry. It's a better fit than cron on a systemd host: the run executes with an explicit `WorkingDirectory` (anchored to the config file's directory — the cron `cwd`/relative-path footgun) and clean environment, output is captured per-run to the scheduler log via a small generated runner script (works on pre-240 systemd with no `append:`), **overlapping runs are prevented automatically** (systemd won't start a second activation of a `Type=oneshot` service while the previous run is active — the flock is unneeded), and `Persistent=true` **replays a run missed while the box was off**. The interval/`--cron` is translated to `OnCalendar`, **including day-of-week fields** — numbers (cron `0`/`7` = Sunday), 3-letter names, comma lists, ranges (incl. wrap-around like `5-0` = Fri..Sun), and steps are *enumerated* to systemd weekday names so cron's `Sun=0..Sat=6` and systemd's `Mon..Sun` ordering can't silently mistranslate; a restricted day-of-month **and** day-of-week together is rejected because cron ORs them while systemd ANDs them. Pinned by an expanded `TestCronToOnCalendar`. `--type auto --action list/remove` now also covers systemd timers so detection (Settings → Schedule "Installed" status) and cleanup are uniform across backends, and a **coexistence guard** removes any same-task entry on the *other* backend so a scan is never scheduled twice. Surfaced in the UI via a new "systemd timer (Linux)" option in Settings → Schedule (Advanced). Cron remains the default; nothing changes for existing installs. Pinned by `TestCronToOnCalendar`, `TestOnCalendarFromSchedule`, `TestSanitizeSystemdName`, `TestBuildSystemdScheduleUnits`, and `TestNormalizeScheduleTypeSystemd`.
  - **`v2-install-service` / `v2-uninstall-service`** register the stack **supervisor** (`v2-supervise`) with the platform service manager for reboot persistence, cross-platform: a `Type=simple` **systemd** service on Linux (relabeling the install's `bin/` directory to the `bin_t` SELinux context so the unit can exec a binary under a home dir on an enforcing host — see Fixed below for the follow-up correcting an initial `restorecon`-only attempt at this that didn't actually work), a **Task Scheduler** task triggered *at system startup* (run as SYSTEM) on **Windows** — closing the gap where the Windows stack had no auto-start after reboot — and a **launchd** LaunchDaemon (`RunAtLoad`+`KeepAlive`) on **macOS**. `--print-only` previews the unit/task without applying it. Pinned by `TestSystemdSupervisorUnit`.
- **Schedule settings UI: effective-schedule summary, exact config path, next-run estimate, and systemd overlap clarity.** Settings → Schedule now surfaces a human-readable **effective schedule** (e.g. "Every 4 hours", or the cron expression), the **exact absolute config file** the scheduled run uses — so operators can verify *which* `config.yaml` the timer actually runs (the config-path footgun fixed below) — a friendly **backend** tag (systemd timer / cron / Windows Scheduled Task) with the detector, and an **approximate next run**. The "prevent overlapping runs (file lock)" toggle is shown disabled with a hint when the **systemd** backend is selected (systemd gates overlapping activations natively, so the lock is unneeded). `GET /api/v1/schedule/health` now also returns `config`, `every`, and `cron`.
- **Single supervisor binary for both reboot persistence and runtime supervision (`v2-supervise`).** The orchestrator gained a native, in-process foreground supervisor — `ncc-orchestrator v2-supervise` (also `v2-start --supervise`) — that unifies the two previously separate mechanisms for keeping the v2 stack up: the POSIX-sh self-heal loops (crash/hang recovery) and the systemd *oneshot* wrapper that replayed `v2-restart` on boot. A single long-lived process now launches and owns the `ncc-api-server` and `ncc-ui-server` children directly and keeps them alive with the **same policy** as the sh supervisor — liveness restarts, **HTTP `--health-check` probes** to catch a hung-but-alive process, **exponential backoff** (capped at 30s), and **cooldown-and-resume** once the per-window restart budget is exhausted — with graceful SIGTERM→SIGKILL child shutdown. Run it as a `Type=simple` systemd service (`Restart=always`): the OS keeps the supervisor alive across reboots and the supervisor keeps the stack alive across crashes/hangs, so the oneshot wrapper and the detached sh supervisors are no longer needed for a boot-persistent install. The supervisor writes `run/v2-supervisor.pid` (surfaced in `v2-status`, stopped first by `v2-stop` so it cascades a clean child shutdown, and tailed by `doctor`), reuses the `--self-heal-*` tuning flags, and on start **replays persisted `.ncc-v2-start.json` settings** for any flag not explicitly passed — so a reboot honors runtime changes such as TLS enabled from Settings → Access. Pinned by `TestSuperviseRestartsAndStops` and `TestSuperviseWaitTokenGatesStart`.
- **Consistent timezone handling: UTC on the wire, browser-local in the UI.** The backend already emitted nearly all timestamps as UTC RFC3339; the remaining report `GeneratedAt`/`Now` values were pinned to `.UTC()` so *every* timestamp the server produces is UTC. The frontend now routes all date/time rendering through a single `src/utils/datetime.ts` helper (`formatDateTime`/`formatDate`/`formatTime`/`relativeTime`/`localDateKey`) that parses backend values as instants — defensively treating any timezone-less string as UTC — and renders them in the **browser's local timezone**. This replaces the per-component `relativeTime`/`formatTime`/`new Date().toLocaleString()` copies (Dashboard, Insights, Settings, Runs, Schedule, Audit, Access, Tokens, System Health), fixes hover tooltips that previously showed raw UTC strings, and fixes build-date labels that used `toISOString().slice(0,10)` (which showed the UTC date, off-by-one near local midnight).
- **Settings → System Health panel + unified `/api/v1/health/diagnostics` endpoint.** The autonomic self-heal layer now has a first-class admin surface. A new **admin-only** `GET /api/v1/health/diagnostics` runs a read-only scan that merges the orchestrator's `doctor` self-heal checks (config, storage, secrets perms, backups, runs, TLS, processes, logs — via the `doctor --json` subprocess) with the api-server's live external-auth probes (LDAP/AD bind, SAML SP cert, clock skew) into one ranked list (fail → warn → ok), with an `overall` status and an ok/warn/fail summary; `POST` re-runs the orchestrator checks with `--fix` to apply the safe remediations and re-probes auth, returning the post-fix state (audited as `health.diagnostics.heal`). The new **Settings → System Health** tab visualizes this — per-category cards, status tags, auto-fixed/hint annotations, a one-click **Heal now** (with a confirm describing exactly what the fixers do), a **Re-scan** button, and an "auto-heal loop on" badge when `--self-heal-interval` is set. Reuses the cached periodic report when available and exposes the same `ncc_selfheal_*` metrics.
- **Encrypted backups (`v2-backup --encrypt`).** A backup archive is a secrets bundle (API token, bcrypt hashes, SAML SP key, LDAP bind password, and usually a `config.yaml` with a plaintext Prism password); the on-disk file is `0600`, but once it's downloaded or copied off the host those secrets are plaintext. `v2-backup --encrypt` now seals the finished `.tar.gz` with **AES-256-GCM** (verify-after-create runs on the plaintext first, then the file is sealed), and `v2-restore` **transparently detects and decrypts** it — an unencrypted archive restores exactly as before. Key material is independent of the user-store master key: a **passphrase** (`--passphrase` / `NCC_BACKUP_PASSPHRASE`, scrypt-derived with a per-archive random salt) or a **raw 32-byte key** (`--key-file` / `NCC_BACKUP_KEY_FILE`, or inline `NCC_BACKUP_KEY`; base64 or hex). The envelope (magic + mode + salt) is GCM additional-authenticated-data, so a wrong key/passphrase or any tampering fails closed instead of restoring garbage, and `--verify-only` decrypts then validates. Pinned by `TestEncryptedBackupRoundTrip`. The **web UI exposes this too**: *Settings → Access → Backup & restore* → **Download backup** now offers an optional passphrase (encrypts the download; saved as `…tar.gz.enc`), and **Restore from file…** accepts a passphrase for encrypted archives. The api-server carries the passphrase to the `v2-backup`/`v2-restore` child via `NCC_BACKUP_PASSPHRASE` in the environment (download passphrase travels in the `X-NCC-Backup-Passphrase` header, restore in a multipart field) so it never appears in a URL, the process listing, or the audit log. **Server-side snapshots** support it too: *Create snapshot* takes an optional passphrase (`POST /api/v1/settings/backups` with `{"passphrase":"…"}`, stored as `…tar.gz.enc`), the backups list and table flag which snapshots are **encrypted**, restoring an encrypted snapshot prompts for the passphrase (`POST /api/v1/settings/backups/restore`), and downloading one streams the opaque `.tar.gz.enc` envelope. The encrypt modals now require a **passphrase confirmation** and a minimum length, so a single typo can't produce an unrecoverable archive. **Automated rollback points are sealed too:** when a backup key is configured in the api-server environment (`NCC_BACKUP_KEY_FILE` / `NCC_BACKUP_KEY` / `NCC_BACKUP_PASSPHRASE`), the in-app updater's pre-update snapshot is written encrypted (`pre-update-<stamp>.tar.gz.enc`) and the auto-rollback restore decrypts it transparently with the same environment key; with no key configured behavior is unchanged. Server-side snapshots also honor an optional **retention cap** (`NCC_BACKUPS_RETAIN=N`) that prunes the oldest **manual** snapshots after each create while **never** touching pre-update rollback points. Pinned by `TestPruneManualBackupsKeepsRollbackPoints`.
- **`verify --online` checks the binary against GitHub checksums automatically.** `ncc-orchestrator verify` already printed the running executable's SHA-256 and a URL to compare it against by hand; it now takes an opt-in `--online` flag that fetches the matching release's `checksums.txt` from GitHub and reports **MATCH / MISMATCH / NOT FOUND** for the platform's `ncc-orchestrator-<os>-<arch>` asset, **exiting non-zero on a mismatch** so it's usable in CI / health checks. It verifies against the release whose tag equals the binary's stamped version (override with `--release <tag>`; repo override with `--repo`), skips locally-modified builds (`git_dirty=true`), and reuses the same hardened HTTP client and `checksums.txt` parser as `update`. The default `verify` stays offline and fast. Trust note: the checksum is fetched from the same repo that serves the binary, so it authenticates a corrupted/MITM'd download and pins the version — cryptographic provenance (signed checksums / GitHub artifact attestations) remains future work. Pinned by `TestFetchReleaseChecksum`.
- **Scheduled automatic (optionally encrypted) backups, with retention.** Server-side snapshots can now run on a fixed cadence from **Settings → Access → Scheduled backups** (`GET`/`PUT /api/v1/settings/backups/schedule`): pick a frequency (hourly … weekly), a retention count (keep newest N), and optionally **encrypt at rest** (AES-256-GCM). The schedule runs **in-process inside the api-server** rather than as a detached systemd timer/cron entry — deliberately, because only that process holds the backup-encryption key material (`NCC_BACKUP_*` in its environment), which a detached unit would not inherit, so it's the one place that can produce *encrypted* scheduled backups without writing secrets into a unit file (it's also cross-platform and reuses the exact `v2-backup` path as manual snapshots). Each run writes a timestamped `ncc-backup-<UTC>.tar.gz[.enc]` into `<install>/backups` (new `v2-backup --output-dir`), then prunes older **scheduled** archives to the retention count while never touching `manual-*` or `pre-update-*` rollback points; last-run status/time, the written file, and an approximate next-run are surfaced in the UI, and **Save and back up now** takes an immediate snapshot. Cadence is honored across restarts via persisted `last_run_at` (a backup missed while the stack was fully down simply runs at the next tick). Pinned by `TestParseEveryDuration`, `TestScheduledBackupDue`, `TestValidateBackupScheduleInput`, `TestScheduledBackupFileFromOutput`.
- **Notifications on operational failures (backup + self-heal), not just runs.** The notification layer now also alerts on **operational** failures, reusing the existing "run failure" toggle (an operator who asked to hear about failures wants these too — no new config knob or UI, and existing notification states keep working): a **failed backup snapshot** (manual, scheduled, or the updater's pre-update rollback point — the last aborts the update), and a **self-heal cycle that finds failing `doctor` checks**, sent only on a healthy→failing **transition** so a persistently-failing check doesn't alert every cycle. Delivered through the same Slack/webhook/email channels and recorded in delivery status.
- **Per-snapshot "Verify integrity" action (UI + API).** Each server-side snapshot in *Settings → Access → Backup & restore* gains a **Verify** button (and `POST /api/v1/settings/backups/verify`) that runs `v2-restore --verify-only` against it — checking gzip/tar integrity, the manifest, and confined paths **without touching the live stack** — so an admin can confirm a snapshot is actually restorable before trusting it as a recovery point. For an encrypted (`.tar.gz.enc`) snapshot the action prompts for the passphrase and a successful verify also confirms the passphrase decrypts it.
- **Signed releases — Ed25519 signature over `checksums.txt` (verify + updater).** Builds the cryptographic-provenance step that `verify --online` previously deferred. The maintainer generates an Ed25519 key (`ncc-orchestrator release-keygen`, hidden), keeps the private key offline, and the **public key is embedded in every binary** at build time (`-ldflags "-X main.releaseSigningPublicKeyB64=…"`, threaded through `binaryGO.txt` via `NCC_RELEASE_PUBKEY`). The release build signs `checksums.txt` (`release-sign`, gated on `NCC_RELEASE_SIGN_KEY`) and publishes the detached signature as `checksums.txt.sig`. On a signed build, **`verify --online` and the in-app updater verify that Ed25519 signature against the embedded key before trusting any hash** — so a tampered/MITM'd `checksums.txt` (which could otherwise let an attacker swap both the binary and its checksum) is rejected; an `INVALID` signature always fails, and `verify --online --require-signature` also fails on a missing signature. Verification is **stdlib-only** (no `gpg`/`cosign` dependency) and works offline against the embedded key. Unsigned/dev builds (no embedded key) degrade to `SKIPPED` and behave exactly as before. Pinned by `TestVerifyReleaseSignatureValidAndTampered`, `TestSignReleaseFileRoundTrip`, `TestVerifyReleaseSignatureSkippedWithoutKey`.
- **Notification delivery controls: quiet hours, maintenance windows, and throttling.** The api-server notification layer (run/backup/self-heal alerts) gained delivery gates so it can be trusted in production without alert fatigue: **quiet hours** (a recurring daily mute in a configurable IANA timezone, with an `allow_failures` exemption so pages still get through), **maintenance windows** (absolute time ranges that mute *all* alerts and also skip the in-process scheduled digest), and **throttling** (per-event `dedup_window_sec` to collapse repeats + a global `min_interval_sec` floor between any two sends). Manual test sends bypass the gates. Configured in the new **Settings → Notifications** admin tab (channels, events, quiet hours, maintenance windows, throttle, and digest — with per-channel **Test** buttons) or on `PUT /api/v1/settings/notifications` (`quiet` / `maintenance` / `throttle`). Pinned by `TestInQuietHours`, `TestInMaintenance`, `TestNotificationSuppressed`, `TestValidateNotificationControls`.
- **Scheduled NCC health digest email.** An opt-in recurring summary of the latest run's health (cluster ok/failed counts, FAIL/WARN/ERR totals, health score, and top policy violations) delivered over the configured channels on a fixed cadence (`digest: {enabled, every}` on `PUT /api/v1/settings/notifications`). It runs on the always-on api-server's in-process ticker, reads the canonical `run-summary.json` the dashboard already serves (no extra run triggered), honors active maintenance windows, and persists `last_sent_at` so cadence survives restarts. Pinned by `TestDigestDue`.
- **Audit log forwarding to syslog / SIEM.** The JSONL audit stream (logins, settings changes, run triggers, self-heal, backups) can now be shipped off-box for retention and alerting. Two flag-configured sinks, usable together: **HTTP** (`--audit-forward-http-url`, optional `--audit-forward-http-auth` header and `--audit-forward-http-splunk` HEC event-wrapping — works with Splunk HEC, Elastic, Loki, or a generic webhook) and **syslog** (`--audit-forward-syslog host:port` over `--audit-forward-syslog-network` udp/tcp, RFC5424 framing). Forwarding is best-effort and fully decoupled from request handling — lines go onto a bounded buffer drained by a background worker, so a slow/down collector never blocks an API request or the local audit write; dropped lines are counted in the new `ncc_audit_forward_dropped_total` metric.
- **API explorer shows every route, with the required role.** The Settings → API explorer previously rendered only the subset of endpoints present in `/api/v1/openapi.json` (it preferred the OpenAPI spec and never fell back), hiding routes that were only in `/api/v1/meta/routes` (e.g. all `/settings/backups*`, `/health/diagnostics`). It now **merges both sources by path** (OpenAPI detail where available, the full `meta/routes` catalog filling the rest), and each route shows a **required-role** tag (viewer/operator/admin) derived from the same `routeMinRole` logic the auth middleware enforces. The route catalog (`apiRouteCatalog`) is now the **single source of truth**: `buildOpenAPISpec` gap-fills the hand-authored spec from it (so every registered route is present with a summary, request example, and an `x-required-role` annotation) — `/docs/ui` (Swagger) and the explorer can no longer drift as routes are added. Pinned by `TestApiRouteCatalogInOpenAPI`.
- **Optional envelope encryption for the file-backed user store (secrets at rest).** The local user database (`.ncc-api-users.json`) holds the most sensitive material the orchestrator manages — bcrypt password hashes, personal-access-token SHA-256 hashes, the SAML SP private key, and the LDAP service-account **bind password**. On a plain-file install these sat in a `0600` JSON document (plaintext to anyone who can read the disk or a backup archive). Operators can now supply a **32-byte master key** and the api-server transparently wraps the whole document with **AES-256-GCM** on save and unwraps it on load (fresh random nonce per write; the envelope magic is GCM additional-authenticated-data). Key sources, first match wins: `NCC_MASTER_KEY` (base64 std/raw/url or hex), or `--users-db-key-file` / `NCC_MASTER_KEY_FILE` (a file holding the key — keep it **off** the protected disk/backup, e.g. a tmpfs, secret mount, or KMS-fetched file, so key and ciphertext are not co-located). With no key configured the store stays plaintext (unchanged, fully backward compatible), and enabling a key **never locks you out**: a legacy plaintext store is read as-is and upgraded to ciphertext on the next write. In Kubernetes the recommended path remains the Secret backend (encrypted at rest by etcd/KMS); this file envelope is for non-k8s installs that still want the on-disk store and backups unreadable without the master key. Pinned by `TestSealOpenRoundTrip`, `TestOpenWithWrongKeyFails`, `TestNoncesAreUnique`, `TestDecodeMasterKeyFormats`, `TestEncryptingBackendMigratesPlaintext`.
- **Operational `/metrics` (Prometheus) + starter Grafana dashboard.** The api-server `/metrics` endpoint now also exposes live operational series alongside the existing build/runtime/per-cluster metrics: concurrent-run gauges (`ncc_runs_running`, `ncc_runs_queued`, `ncc_runs_max_concurrent`), a run-duration summary (`ncc_run_duration_seconds_sum`/`_count` plus `ncc_run_last_duration_seconds`), authentication counters (`ncc_auth_logins_total`, `ncc_auth_login_failures_total`, `ncc_auth_lockouts_total`), and in-app-update outcomes (`ncc_update_applied_total`, `ncc_update_failed_total`). **Backup/update observability gauges** round this out: a server-side backup inventory (`ncc_backups{kind="manual|pre-update|other"}`, `ncc_backups_encrypted`, and `ncc_backup_last_timestamp_seconds` so a "no recent snapshot" alert is one PromQL query), and an update-availability pair (`ncc_update_available` + `ncc_update_check_timestamp_seconds`) populated from the last UI update check — emitted only after a check has run, so a stale `0` is never mistaken for "up to date", and never triggering the slow check at scrape time. A ready-to-import Grafana dashboard ships at `deploy/grafana/ncc-orchestrator-dashboard.json` (run throughput, run duration, login success/failure/lockouts, rate-limiter, update outcomes, process health), and `Prometheus.md` documents the new series and example queries.
- **Run-queue ETA in the Runs panel.** `GET /api/v1/runs/active` now reports each queued run's `queue_position` (1-based FIFO place) and an `avg_run_duration_sec` (mean of completed runs this process has seen). Settings → Runs → *Active & Queued Runs* surfaces these as "Queued · #N in line" plus a rough "~Xs ETA" estimate, on top of the existing per-run de-dup view (which clusters each run owns vs. skipped, and the owning run id).
- **TLS + process + log self-healing.** The UI server gained a built-in `--health-check` probe (loopback GET, exit 0/1) and the self-heal supervisor now uses it, so a *hung* (alive-but-unresponsive) UI process is detected and restarted, not just a crashed one (closing the API-only gap). New `doctor` checks: **TLS certificate validity** (parses the UI cert; warns <30 days / fails when expired; under `--fix` auto-renews the stack-managed *self-signed* cert in place with the same SANs — operator-supplied certs are never rewritten), **stale PID files** (detects pid files whose process is dead and removes them under `--fix` so a crashed stack can restart cleanly), and **log file sizes** (warns on logs over 50 MiB and rotates them to `<name>.1` under `--fix`). Pinned by `TestCheckStalePIDs`, `TestCheckLogSizes`, and `TestBuildUIHealthProbeCmd`.
- **Periodic config-drift self-heal (`--self-heal-interval`).** The api-server can run the orchestrator's `doctor` checks on a timer (e.g. `--self-heal-interval 1h`), caching the report for the diagnostics endpoint / System Health view and exposing `ncc_selfheal_runs_total`, `ncc_selfheal_fixes_total`, and the `ncc_selfheal_checks{status}` gauge. With `--self-heal-auto-fix` it applies safe remediations every cycle — continuously re-anchoring relative output paths (the scheduled-run footgun), recreating missing output dirs, tightening secret-file perms, and repairing the config — and audits each applied fix (`selfheal.autofix`). Disabled by default (interval 0). (Auto-rewriting an installed cron *entry* is intentionally left manual; the recurring cause — relative output paths — is corrected at the config level instead.)
- **Directory/SSO self-healing: live AD/LDAP + SAML health probes.** On-demand health probes for the external auth providers, surfaced through the diagnostics endpoint and System Health UI: an **LDAP/AD** credential-free connectivity probe (dial + service-account bind + base search, reusing the save-time `validate()`), **SAML SP certificate** validity (parses the SP cert and warns <30 days / fails when expired), and a **clock-skew** check that compares the host clock to the IdP host (via the metadata URL `Date` header) since SAML assertions are time-sensitive. By design these are non-mutating — an expiring SAML SP cert *warns* rather than auto-renews because rotating it changes the SP metadata the IdP trusts and must be re-shared (unlike the self-signed TLS cert, which is safe to auto-rotate; see TLS self-heal). Pinned by `TestCertExpiryStatus` / `TestHumanShortDur`.
- **Backup self-healing: verify-after-create, restore preflight, retention, disk guard, auto-backup.** Every backup is now read back and validated end-to-end immediately after it is written (gzip CRC + tar integrity + manifest present + ≥1 data file + no path traversal); an archive that fails is deleted rather than left as an unrestorable "backup". `v2-restore` runs the same validation as a preflight before touching the install dir, and a new `v2-restore --verify-only` reports an archive's integrity/metadata without restoring. `v2-backup --retain N` prunes to the newest N archives, a disk-space guard refuses to write a backup that wouldn't fit (avoiding truncated archives), and the output directory is auto-created. The `doctor` report gained a **newest-backup-restorable** check (validates the latest archive end-to-end) and the **backup-freshness** check now *takes and verifies a fresh backup* under `--fix` when none exists or the newest is stale (pruning to 7). Pinned by `TestVerifyBackupArchiveAndRetention`.
- **Run self-healing: failure classifier + bounded auto-retry + run-health diagnostics.** When a triggered run fails with a *recoverable* cause — rate-limit (HTTP 429), timeout, or network/TLS — the api-server now performs a single bounded auto-retry with a **safe mitigation** applied (rate-limit → `--max-parallel 2 --retry-max-attempts 8`; timeout/network → `--request-timeout 40s --max-parallel 2`), never overriding a flag the operator already set, and never retrying non-recoverable classes (auth, parser, unknown). The retry is audited (`run.auto_retry`) and counted via the new `ncc_run_auto_retries_total` metric; disable with `--disable-run-auto-retry`. The `doctor` self-heal report gained two run-monitoring checks — **most-recent-run health** (reads `run-summary.json`, surfaces failed/OK cluster counts and the dominant failure class with its recommended mitigation) and **run-output freshness** (warns when the latest run is >24h old, the signature of a broken schedule). Pinned by `TestClassifyRunOutput`, `TestMitigationArgsForClass`, and `TestDecideRunHeal`.
- **Active self-heal subsystem (`doctor --fix`) + lockout-proof secrets-at-rest.** A new check registry turns `ncc-orchestrator doctor` from a read-only diagnostic into an autonomic self-heal tool. Each check **detects** a latent fault and, with `--fix`, applies a **safe** remediation (idempotent, non-destructive): **config validity** (auto-repairs inline-comment artifacts in duration values and re-validates), **output-dir path routing** (rewrites relative `output-dir-*` to absolute paths anchored at the config dir — the scheduled-run footgun — at the source), **output directories writable** (creates missing dirs), **free disk space** (warns when low so runs don't write partial output), **secret-file permissions** (chmods `.ncc-api-users.json` / token / TLS key / secrets file back to `0600`), and **backup freshness** (warns when the newest backup is missing or >7 days old). `doctor --json` emits the machine-readable report (and exits non-zero on any failing check) for automation; the human report adds a "self-heal checks" section. On the api-server, an encrypted user store with **no master key configured now fails fast** with an actionable message instead of silently treating the ciphertext as corrupt and **bootstrapping a fresh admin over your real accounts** (a lockout footgun); `/api/v1/health` reports `users_store_encrypted` so operators can confirm secrets-at-rest is active. Pinned by `TestRunSelfHealFixesRoutingAndDirs`, `TestCheckSecretsPermsChmod`, `TestParseSimpleYAMLKV`, `TestRelativeAndAbsolutizeOutputDirKeys`, and `TestResolveUserStoreBackendFailsFastOnEncryptedWithoutKey`.
- **Self-heal supervisor: health-probe restarts, exponential backoff, and cooldown-and-resume.** `v2-start --self-heal` previously only watched **liveness** (`kill -0` on the PID) — a process that was alive but **hung** (deadlock, stuck handler, wedged connection) was never restarted, and once the restart budget was spent the supervisor **exited permanently**, leaving the stack down until a manual `v2-restart`. The supervisor now (1) **health-probes a still-alive api-server** on an interval using its built-in `--health-check` mode (GET `/api/v1/health` over loopback — no `curl` dependency) and restarts it after `--self-heal-unhealthy-threshold` consecutive failures (default 3, probe every `--self-heal-probe-interval`, default 10s), catching hangs a liveness check misses; (2) applies **exponential backoff** (capped at 30s) between restarts so a tight crash-loop no longer burns the whole budget in a couple of seconds; and (3) **cools down for one window and resumes** instead of giving up forever when the budget is exhausted, so a prolonged-but-transient fault (disk full, downstream outage) still self-heals once it clears. The probe applies to the api-server (the UI supervisor stays liveness-only, as it has no self-probe), and only when the api-server is not terminating its own TLS. New settings persist in `.ncc-v2-start.json` and replay through `v2-restart`/post-restore restart. Pinned by `TestSelfHealSupervisorScript`, `TestBuildAPIHealthProbeCmd`, and an extended `TestV2StartStateRoundTrip`.
- **In-app software updates (Settings → Access → Software updates).** Admins can now check for and apply a new release straight from the UI instead of shelling into the host. **Check for updates** (`GET /api/v1/settings/update`, networked only with `?check=1`) reports the current and latest versions and whether an update is available; **Back up & update** (`POST /api/v1/settings/update/apply`) runs the full upgrade as a background job that (1) takes a **pre-update backup** to `<install-dir>/backups/pre-update-<ts>.tar.gz` and aborts the update if the backup fails, (2) applies the checksum-verified package update (orchestrator + api + ui + frontend), then (3) **restarts the stack automatically** (detached `v2-restart`, like the restore flow) so the new version goes live. The card polls the job phase (`backing_up` → `updating` → `restarting`) and the page reconnects on its own once the restarted stack is healthy. Optional `target_version` and `skip_checksum_verify` are accepted; the dev `go run` fallback is rejected (a real built binary is required to self-replace). Admin-only via the `/settings/` prefix and blocked during a forced password change.
- **HTTPS by default for the UI, with in-app certificate management.** The browser-facing `ncc-ui-server` now serves **HTTPS by default**: when no certificate is provided, `v2-start` generates a **self-signed** certificate (ECDSA P-256; SANs for the listen host plus `localhost`/loopback; stored under `<install-dir>/tls/`, new `internal/selfsigned` package) and binds TLS automatically, and plain-HTTP requests to the same port are **308-redirected to HTTPS** via a first-byte-peek demultiplexer (no separate HTTP listener). Opt out with `--ui-insecure-http` (persisted in `.ncc-v2-start.json`) for trusted-loopback or TLS-terminating-proxy setups. Admins manage the certificate from **Settings → Access → HTTPS / TLS** (`/api/v1/settings/tls`): `POST …/tls/generate` mints or renews a self-signed cert for the request host and restarts the stack; `PUT …/tls` installs your own PEM **cert + private key** (e.g. internal PKI or a publicly-trusted CA), restarts to bind TLS, and marks session cookies `Secure`; `DELETE …/tls` reverts. The private key is stored `0600` and never returned; the certificate metadata (subject/issuer/validity/SANs) is recorded in the user database so the UI can show what is installed. Session cookies become `Secure` whenever HTTPS is active (`--cookie-secure`/`--cookie-insecure` force it either way; `v2-start` wires the correct one), and HTTPS is what makes the SAML SP's `SameSite=None` cookie valid — so SSO works out of the box on the default self-signed HTTPS. Restore preserves host-specific UI TLS paths.
- **Personal access tokens (self-service API credentials).** Any signed-in user can now mint their own **bearer tokens** to call the API from `curl`/Postman/CI without a browser session — previously only the static admin token (loopback bootstrap) or an httpOnly session cookie could authenticate. From the header user menu → **Personal access tokens**, a user creates a named token (expiring 7 days–1 year, default 90, or **never** for long-lived automation) that **inherits their own role** and is shown **exactly once**; `GET/POST /api/v1/auth/tokens` and `DELETE /api/v1/auth/tokens/{id}` let any role (viewer included) list, create, and revoke **their own** tokens. Tokens are sent as `X-API-Token: <token>` or `Authorization: Bearer <token>` (prefixed `ncc_pat_`). Only a SHA-256 hash of the secret is stored (never the plaintext); a token can never exceed the privileges its owner held when minting it, and for **local accounts the live role is re-resolved on every request** so a role change, account deletion, or forced password change takes effect immediately (and kills the token). Tokens carry a bounded expiry, a 25-per-user cap, and record last-used time. They live inside `.ncc-api-users.json`, so they **persist across `v2-stop`/`v2-start` and are covered by backup/restore automatically**. Admins get an org-wide inventory at **Settings → Access → Personal access tokens** (`GET /api/v1/settings/tokens`) and can revoke **any** user's token (`DELETE /api/v1/settings/tokens/{id}`). PAT auth is exempt from CSRF (it is a header bearer credential, not a cookie). Pinned by `TestPATResolvesLocalOwnerLiveRole`, `TestPATRejectedWhenLocalOwnerDeleted`, `TestPATRejectedWhenExpired`, `TestPATNonLocalOwnerUsesSnapshotRole`, `TestPATBearerHeaderAccepted`, `TestPATDeleteOwnershipRules`, `TestPATPerOwnerCap`.
- **Concurrent cluster-group runs with overlap de-duplication.** The api-server's run engine no longer serializes to a single in-flight run. Multiple runs now execute at once (bounded by `--max-concurrent-runs`, default 4; extra triggers **queue** and start automatically as slots free), so one cluster group can run while another group's run is already in progress. When two runs request **overlapping clusters**, the second run is smart about it: clusters already being refreshed by the first run are **skipped** (surfaced in the trigger response and the live UI as `skipped_clusters` with the owning run id) and only the remaining clusters run — a shared cluster is therefore scanned once, and each group still sees that cluster's result via the existing cluster-group filtering on the dashboard. Each run executes in its own per-run output directory and, on completion, its per-cluster artifacts (`run-summary.json` aggregates, `checks-snapshot.json`, the inline `AGG`/`CLUSTER_LINKS` report tables, SLO/drilldown/flaky JSON, and raw NCC logs) are **merged latest-wins per cluster** back into the canonical output dir, so every group's dashboard reflects the freshest result for its clusters regardless of which run produced them. `GET /api/v1/runs/active` now returns a `runs[]` list (each with status `queued`/`running`, owned clusters, skipped clusters, per-run live output) plus `running_count`/`queued_count`/`max_concurrent`, and `DELETE /api/v1/runs/active?id=<run-id>` cancels a single run (or all queued/running runs when no id is given). Settings → Runs gains an **Active & Queued Runs** panel with per-run live logs and per-run cancel. The legacy single-run fields on `/runs/active` are still populated for backward compatibility. Pinned by `TestComputeRunRemainderOverlap`, `TestMergeRunSummaryRecomputesAggregates`, `TestMergeClusterArrayArtifact`, `TestMergeIndexHTMLPerCluster`, `TestReplaceInlineJSONVarRoundTrip`.
- **Broader operator role.** The `operator` role is no longer limited to triggering/cancelling/preflighting runs — it now also covers the rest of *operating* NCC without exposing any secret: **create/update/apply the recurring run schedule** (`PUT /api/v1/schedule`), **send test notifications** (`POST /api/v1/settings/notifications/test`, with delivery errors **URL-redacted** so a Slack/webhook secret can't leak to a non-admin), and **read cluster topology** (`GET /api/v1/settings/clusters` and `GET /api/v1/settings/cluster-groups`). Secret-bearing settings (config, users, SSO/LDAP, session policy, notifications config, backups) and cluster-group **writes** remain admin-only. In the UI, operators now reach a reduced **Settings** view (Connection, Schedule, Runs, Logs, Audit tabs); Config/Access/Developer stay admin-only. Pinned by an expanded `TestRouteMinRole`.
- **Cluster groups (membership-based access control).** Admins can segregate clusters into named **cluster groups** (Settings → Access → *Cluster groups*, or `GET/PUT /api/v1/settings/cluster-groups`); a cluster may belong to multiple groups. Membership is the union of **local accounts** (by username), **Active Directory groups** (by CN or full DN, matched case-insensitively against the `memberOf` values now captured in the session at login), and **individual Active Directory users** (matched against the caller's `sAMAccountName`/UPN local part). A group may also list **Prism Centrals**: every cluster registered under a listed PC is folded into the group automatically — the api-server discovers the PC's clusters via the orchestrator's `discover-clusters` (reusing the active run config's credentials, no new secrets stored), grants both the cluster name and address, and caches the result with a background refresh (~10 min TTL) so newly-registered clusters become accessible without an admin edit (preview/refresh via admin-only `GET /api/v1/settings/pc-clusters?pc=<url>`). When assigning AD principals the UI offers **live directory type-ahead** backed by the admin-only `GET /api/v1/settings/ldap/search?q=<term>&type=group|user` (service-account bind + substring search; groups stored by DN, users by `sAMAccountName`), and the field still accepts manual entry when the directory is unreachable. Cluster groups are **opt-in isolation**: a non-admin (viewer/operator) who belongs to **no** group is **unrestricted** (sees and, per role, acts on every cluster — so a plain viewer gets read-only visibility into all alerts out of the box), while membership in **one or more** groups confines the caller to the union of those groups' clusters. For scoped members, run triggers are pinned to that set via `--clusters` (a member may narrow to a subset, foreign clusters are dropped), report/dashboard data (`/api/v1/report/data` and the runs feed) is **filtered server-side** down to allowed clusters, and members cannot pass their own `--clusters`/`--cluster-file` to escape. Scoping keys off **group membership**, not the resolved cluster count, so a member of a group that currently expands to zero clusters stays restricted rather than silently becoming unrestricted. **Raw multi-cluster artifacts (`/api/v1/artifacts*`: pre-rendered `index.html`, CSV/JSON exports, NCC logs) are restricted to unrestricted callers**, since those files embed every cluster and can't be filtered after rendering; scoped members use the filtered dashboard. Admins and static-token callers remain unrestricted. `GET /api/v1/auth/me` returns `cluster_access_unrestricted` and (when restricted) `allowed_clusters` so the UI labels the scope, offers a cluster picker on the run trigger, and hides admin-only downloads. A new `GET /api/v1/settings/clusters` enumerates clusters from the active config for assignment. Cluster groups live inside `.ncc-api-users.json`, so they persist across `v2-stop`/`v2-start` and are covered by backup/restore automatically. Pinned by `TestAllowedClustersMembership`, `TestAllowedClustersUngroupedIsAdminOnly`, `TestResolveRunClusterScope`, `TestDeepFilterClusters`, `TestClusterGroupsPersistAcrossReopen`, `TestClusterGroupsCRUDEndToEnd`.
- **Per-account login lockout (brute-force protection).** After `--login-lockout-threshold` failed logins (default 5) within `--login-lockout-window` (default 15m) an account is temporarily locked for `--login-lockout-duration` (default 15m), returning `429 NCC_API_ACCOUNT_LOCKED` with a `Retry-After` header — regardless of source IP, so it stops attackers who rotate IPs while grinding one username (the global per-IP limiter alone cannot). A successful login or any admin/self-service password reset clears the lockout. State is in-memory and garbage-collected so it can't grow unbounded under a username-spraying attack. Threshold `0` disables it. Pinned by `TestLoginGuardLockAndExpiry`, `TestHandleLoginLockoutEndToEnd`.
- **Session revocation ("sign out everywhere" + admin force-sign-out).** Local users get a **Sign out everywhere** item in the header menu (`POST /api/v1/auth/logout-all`) that bumps their token generation, instantly invalidating every session on every device; admins get a per-row **Sign out** action in Settings → Access (`PUT /api/v1/settings/users/<name>` with `{"revoke_sessions": true}`) to force-sign-out any user — useful for incident response without resetting their password. Pinned by `TestRevokeSessionsBumpsGeneration`.
- **Self-hosted Swagger UI (no external CDN).** The API docs page now serves its Swagger UI bundle/styles from the binary (vendored `swagger-ui-dist`, embedded and served from `/docs/assets/`) instead of `unpkg.com`. The docs Content-Security-Policy no longer trusts any external origin, removing a third-party runtime/supply-chain dependency. Pinned by `TestSwaggerAssetsSelfHosted`.
- **Audit log filtering + CSV export.** `GET /api/v1/audit` now also filters by `user` (exact, case-insensitive) and by date range (`since`/`until`, RFC3339 or `YYYY-MM-DD`), and supports `format=csv` to stream a downloadable, server-side-filtered CSV (stable columns + a JSON `details` column for extra fields). Settings → Access → Audit Log gains a user filter, a date-range picker, and a **CSV** export button alongside the existing action/failures filters and client-side search. Pinned by `TestAuditEntriesFiltering`, `TestHandleAuditCSVExport`.
- **Authentication, login, and full RBAC (admin / operator / viewer).** The api-server now enforces three ordered roles (`viewer < operator < admin`): viewers read non-settings `GET` endpoints, operators may also trigger/cancel/preflight runs, and `/api/v1/settings/*` plus token rotation remain admin-only. `routeMinRole` replaces the previous admin/viewer-only check. Pinned by `TestRouteMinRole`, `TestParseRole`.
- **Writable user database + first-run admin bootstrap, on by default.** `--users-db` (`$NCC_USERS_DB`) points at a server-managed `0600` JSON store of local accounts. **When no backend is configured, the server now defaults to `<repo-root>/.ncc-api-users.json` automatically** (a v2 stack resolves it to `<root>/.ncc-api-users.json`), so even a bare `ncc-api-server` run bootstraps login out of the box. On first launch with an empty store, the server **provisions an `admin` account with a random password**, prints it to the log, and writes it to a `0600` `.ncc-initial-admin-password` file (deleted once changed). An optional `--users-file` YAML is imported as a one-time seed when the store is empty. Pure token-only automation can opt out with `--disable-local-accounts` (`$NCC_DISABLE_LOCAL_ACCOUNTS=1`). Pinned by `TestBootstrapAdminAndPersistence`.
- **Configurable session lifetime (UI form).** Admins can set how long a signed-in session stays active from Settings → Access (1 minute–24h), persisted in the user database alongside the other auth state and applied to sessions minted afterward. `GET/PUT /api/v1/settings/session` exposes it (`ttl_min`/`ttl_sec`; `ttl_sec:0` reverts to the `--session-ttl` server default). `/api/v1/auth/me` now reports `session_ttl_sec`, `expires_at`, and `expires_in_sec`, and the UI uses these to keep the session fresh and return to the login screen promptly when it lapses. Pinned by `TestSessionPolicyPersistAndEffectiveTTL`.
- **`v2-backup` / `v2-restore` commands.** `v2-backup` captures the stateful parts of an install dir — `config.yaml` and its referenced files (`clusters-file`, `exclude-alert-titles-file`, `secrets-file`), the local user database (`.ncc-api-users.json`: accounts, bcrypt hashes, roles, runtime SAML/LDAP config, session policy), the API token (`.ncc-api-token`), the first-run admin password if still present, scheduler/notifications state **plus any other `.ncc-api-*` state file at the install-dir root (glob-swept so backups stay complete as features are added)**, the **portable `v2-start` settings** (`.ncc-v2-start.json`: CORS origins, listen addresses, advertise/backend URLs, auth mode, session TTL, rate limit, HTTP timeouts, self-heal — so a restore/`v2-restart` relaunches with the operator's flags instead of falling back to defaults; path-type flags are re-derived under the new install dir), the **JSONL audit log (`logs/ncc-audit.log`)**, and the **latest run's report artifacts** (the top-level files of `output-dir-filtered` — `run-summary.json`, `index.html`, and the SLO/drilldown/flaky/checks JSON — so a restored stack shows the most recent run on the dashboard immediately) — into a single `0600` tar.gz (regenerable binaries/frontend, raw NCC summaries, Prometheus textfiles, and the full run-history snapshots under `<output-dir-filtered>/runs/` are excluded to keep the archive to a single run's worth of artifacts). The `manifest.json` now records the exact **ncc-orchestrator version that created the backup** (plus stream, build date, and Go toolchain) alongside tool/created_at/install_dir; `v2-restore` reports it and **warns when the restoring binary is older than the backup's creator**. `v2-restore` extracts back into an install dir, confined to that dir (unsafe archive paths rejected) and refusing to overwrite a running stack or existing files unless `--force`. Restore is **OS- and version-agnostic**: a backup taken on Windows (drive letters / backslash paths) restores cleanly onto Linux/macOS — file-reference paths (`clusters-file`, `output-dir-*`, `log-file`, etc.) that pointed inside the backup's original install dir are automatically rebased to the target install dir and path separators normalized, with a warning for any absolute path that can't be re-homed (pinned by `TestHealRestoredConfigPaths`); restoring across orchestrator versions is allowed (only a warning when the backup is newer than the restoring binary). **Restart is now automatic**: when the stack is running, `v2-restore` stops and re-starts it for you (`v2-stop` then `v2-start --detach`, performed by the orchestrator binary itself) so the restored config/accounts/token load with no manual step; `--restart` forces a restart/start even when stopped and `--no-restart` suppresses it. A new **`v2-restart`** command exposes the same binary-driven stop+start. The **UI restore** now triggers this restart automatically via a detached orchestrator process (the api-server restores with `--no-restart`, then spawns `v2-restart` so it survives its own shutdown) and the page reconnects on its own once the restarted stack is healthy. The `manifest.json` also carries an **auth-provider summary** (`auth`) and both `v2-backup` and `v2-restore` print it explicitly — local-account count, and whether **SAML** (with its SP signing key) and **LDAP/AD** (with its bind password) are present/enabled — so the operator can confirm SSO/directory config and their secrets travelled with the archive (these live inside `.ncc-api-users.json` rather than separate files); restore re-reads the file that landed on disk and warns when a provider is enabled but its secret is missing. The UI exposes backup/restore from **Settings → Access → Backup & restore**: a **Download backup** button streams the archive from the admin-only `GET /api/v1/settings/backup`, and **Restore from backup** uploads an archive to `POST /api/v1/settings/restore` (multipart) which applies it with `--force` after a destructive-action confirmation, then prompts for a stack restart. Pinned by `TestCollectBackupEntriesIncludesAuditLogAndState`, `TestBackupRestoreRoundTripRecordsOrchestratorVersion`, `TestBackupManifestSurfacesSAMLAndLDAP`.
- **First-login restore.** The forced password-change screen shown to a fresh deployment's bootstrap admin now also offers a **"Restore from backup…"** button: uploading an existing deployment's archive recovers everything and the admin keeps their **original** password (the restored user database carries the old admin account with `must_change_password=false`), so no reset is required. Restore is the single endpoint allowed through the forced-change gate; it remains admin-only with CSRF enforced, and the stack restarts automatically while the UI reconnects on its own. Pinned by `TestRestoreReachableDuringForcedPasswordChange`.
- **Backups now also carry the latest run + start settings.** Beyond the existing config/accounts/state, `v2-backup` now captures the **latest run's report artifacts** (the top-level files of `output-dir-filtered` — `run-summary.json`, `index.html`, and the SLO/drilldown/flaky/checks JSON) so a restored stack shows the most recent run on the dashboard immediately, and the **portable `v2-start` settings** (`.ncc-v2-start.json`: CORS origins, listen addresses, advertise/backend URLs, auth mode, session TTL, rate limit, HTTP timeouts, self-heal). The start settings are persisted on every `v2-start` and replayed by `v2-restart`/the post-restore auto-restart, so a restore no longer silently drops the operator's CORS/listen/session flags. The large run-history snapshots, raw NCC summaries, and Prometheus textfiles stay excluded. Pinned by `TestV2StartStateRoundTrip`, `TestCollectBackupEntriesIncludesAuditLogAndState`.
- **Search box for local accounts.** Settings → Access → Local accounts gains a search field that filters the account table by username or role.
- **Themed 404 page.** Unknown routes now render a branded "page not found" screen (gradient hero, the requested path, and "Back to dashboard"/"Go back" actions) instead of silently redirecting to the dashboard.
- **Inactivity "stay logged in" dialog + session refresh.** After 60 minutes of no activity the UI shows a "Stay logged in?" dialog with a 60-second countdown; choosing to stay calls the new `POST /api/v1/auth/refresh` (re-issues the session cookie with a fresh expiry for the current principal), while ignoring it or the countdown lapsing signs the user out. Pinned by `TestSessionRefresh`.
- **Login form credential save + shorter password minimum.** The login inputs now carry `name`/`autocomplete` attributes so browser password managers reliably offer to save and autofill credentials, and the local-account password minimum is **8 characters** (login creation, admin reset, and self-service change).
- **Password recovery: offline reset command + self-service request queue.** `ncc-orchestrator v2-reset-password [--user <name>]` (wrapping the new `ncc-api-server --reset-password <name>` / `--reset-admin`) recovers a lost local password offline against either store backend (file or Kubernetes Secret): it writes a new random temporary password, forces a change at next login, invalidates that account's sessions (token-generation bump), recreates the built-in `admin` if it was wiped, and prints a restart reminder (a running server caches accounts in memory). For end users, the login page gains a **"Forgot password?"** link that posts to the public `POST /api/v1/auth/forgot-password` — always a generic 200 with no account enumeration — queuing a request admins resolve from **Settings → Access → Password reset requests** (`GET`/`DELETE /api/v1/settings/password-resets[/<name>]`); an admin password reset clears the matching request automatically. **Admin lockout self-recovery:** when the forgot-password username is the built-in `admin`, the server skips the queue and self-resets it the same way first-run setup does — it generates a fresh random password, forces a change at next login, invalidates existing admin sessions, and surfaces the new password through the server logs and the `.ncc-initial-admin-password` file (never over the network) so a locked-out operator can recover without another admin. A short per-IP cooldown (60s, `429 NCC_API_RATE_LIMITED`) blunts repeated force-rotation, and the login screen re-shows the password-retrieval hint immediately. The authenticated **Settings → Access → Reset password** dialog mirrors this for the `admin` row: instead of typing a temporary password it offers **Generate & reset**, which produces a random password (shown once, copyable, and written to the logs/bootstrap file). Pinned by `TestUserDBResetPassword`, `TestForgotPasswordAdminSelfReset`, and `TestEndToEndAdminForgotPasswordSelfReset`, `TestForgotPasswordQueueAndResolve`.
- **Kubernetes Secret store for the user database (encrypted at rest).** `--users-db-secret <name>` (`$NCC_USERS_DB_SECRET`) persists the user database — bcrypt hashes, roles, SAML SP private key, and the first-run admin password (`initial-admin-password` key) — inside a Kubernetes Secret instead of a PVC file, so it is encrypted at rest by etcd (KMS/secretbox/aescbc). A pluggable `userStoreBackend` abstraction backs both the file and Secret stores; the Secret path uses a small built-in in-cluster REST client (service-account token + CA) rather than `client-go`, keeping the static binary/image lean. Ships `k8s/rbac.yaml` (least-privilege: `create` namespace-scoped + `get`/`update`/`patch` restricted to the one Secret via `resourceNames`) and `k8s/encryption-config.example.yaml`. `k8s/api-deployment.yaml` now uses this by default. Pinned by `TestK8sSecretBackendRoundTrip`.
- **Forced password change.** Bootstrap and admin-reset accounts are flagged `must_change_password`; the server returns `403 NCC_API_PASSWORD_CHANGE_REQUIRED` for everything except `/api/v1/auth/{me,logout,change-password}` until the user sets a new password via `POST /api/v1/auth/change-password` (≥8 chars, current-password + CSRF verified). The UI shows a blocking change-password screen. Pinned by `TestForcedPasswordChangeFlow`.
- **Admin user management API + UI.** `GET/POST /api/v1/settings/users` and `PUT/DELETE /api/v1/settings/users/<name>` let admins list, create, role-assign, reset-password, and delete local accounts (last-admin lockout protection, `NCC_API_LAST_ADMIN`). Surfaced in a new Settings → **Access** tab. Pinned by `TestUserCRUDAndLastAdminProtection`.
- **Reserved built-in admin account.** The `admin` account's role is hardcoded to `admin`: it can never be demoted or deleted (`409 NCC_API_RESERVED_ADMIN`), regardless of how many other admins exist, and a hand-edited store/Secret that demotes it is coerced back to `admin` on load. The UI disables the role selector and delete button for that row. Pinned by `TestReservedAdminRoleImmutable`.
- **Local password accounts.** `POST /api/v1/auth/login` verifies the password and mints a role-bearing session; `POST /api/v1/auth/logout` clears it; `GET /api/v1/auth/me` reports the caller's identity, role, must-change state, and available login methods. `ncc-api-server --hash-password` generates bcrypt hashes for seed files. Pinned by `TestUserStoreVerify`, `TestHandleLoginAndSessionRole`, `TestHandleMeAnonymousAndAuthenticated`.
- **SAML SSO** via `github.com/crewjam/saml`. Two ways to configure: (1) startup flags `--saml-root-url`, `--saml-idp-metadata` (URL or file), `--saml-cert`, `--saml-key` (read-only at runtime); or (2) **runtime configuration in the Settings → Access UI** (`GET/PUT /api/v1/settings/sso`), persisted in the user database and hot-reloaded without a restart — the **SP signing keypair is generated server-side** (never uploaded through the browser) and the public SP metadata is served at `/saml/metadata`. IdP attribute values map to roles with the role attribute + role map (default role). Pinned by `TestParseRoleMap`, `TestSAMLRoleFromValues`, `TestSSOConfigPersistAndCertGeneration`.
- **LDAP / Active Directory login (end-to-end).** Users sign in on the normal username/password form with their AD/LDAP credentials. Authentication is **local-first, then AD fallback** — the built-in `admin` and break-glass local accounts keep working even when the directory is unreachable — using a **service-account bind + search + rebind** (default AD filter `(&(objectClass=user)(sAMAccountName=%s))`); an empty password is rejected before any bind so an anonymous bind can't masquerade as a login, and the username is escaped into the filter. AD groups map to local roles by group DN or CN (case-insensitive, highest match wins; e.g. `CN=NCC-Admins,OU=Groups,DC=corp,DC=example,DC=com=admin`) with a default-role fallback. Configure via startup flags (`--ldap-url` [comma-separated for failover], `--ldap-base-dn`, `--ldap-bind-dn`, `--ldap-bind-password`, `--ldap-user-filter`, `--ldap-username-attribute`, `--ldap-group-attribute`, `--ldap-role-map`, `--ldap-default-role`, `--ldap-start-tls`, `--ldap-ca-file`, `--ldap-insecure-skip-verify`) or at runtime in **Settings → Access → LDAP / Active Directory** (`GET/PUT /api/v1/settings/ldap`), hot-reloaded without a restart. A **Test connection** button (`POST /api/v1/settings/ldap/test`) authenticates a sample user to validate connectivity and role mapping before saving. The bind password is write-only: stored only in the `0600` user-store file or the Kubernetes Secret (encrypted at rest) and never returned by the API. Pinned by `TestParseLDAPRoleMap`, `TestLDAPRoleFromGroups`, `TestLDAPEmptyPasswordRejected`, `TestHandleLoginLocalFirstThenLDAP`.
- **Role-bearing session cookie + CSRF.** Browser sessions use an httpOnly, `SameSite=Strict` `ncc_session` cookie; mutating cookie requests must echo a double-submit CSRF token (`X-CSRF-Token` header / readable `ncc_csrf` cookie). Static-token automation is exempt. The cookie's `Secure` attribute is set **automatically when the UI is served over HTTPS** (the default) and dropped when running plain HTTP (`--ui-insecure-http`) so browsers still store it on a non-localhost host; `--cookie-secure`/`--cookie-insecure` force the behaviour explicitly (`v2-start` selects the right one). Pinned by `TestWithAuthCookieSessionRBACAndCSRF`, `TestStaticAdminTokenExemptFromCSRF`.
- **UI login screen, forced password-change gate, and role-aware controls.** The frontend bootstraps from `/api/v1/auth/me`, shows a login page (local form and/or "Sign in with SSO") when login is enabled, presents a blocking password-change screen for `must_change_password` accounts, hides the Settings nav/route from non-admins and the run-trigger button from viewers, and adds a user menu with role badge and sign-out. The Settings → Access tab manages local users and SAML/SSO. **External authentication (SAML and LDAP/AD) is presented under a single "External authentication" card with a provider dropdown** to switch which one you're editing; both providers remain independently configurable and can be enabled at the same time (the dropdown shows a live on/off badge for each), and switching does not disable or discard the other.
- **ui-server session forwarding.** `ncc-ui-server` auto-detects (via backend health) when interactive login is enabled and forwards each browser's session cookie/CSRF instead of injecting the shared admin token (avoiding privilege escalation). Override with `--login-mode {auto|on|off}`.
- **Audit entries are now attributed to the acting user + role.** `withAuth` stashes the resolved principal on the request context, so every audited action automatically records `user` (the account subject — a real username for local/SSO sessions, or the synthetic `static-admin-token` subject for token automation) and `role` alongside the client IP that was already captured. The admin account always reports role `admin`. The Settings → Audit table gains a **User** column, and the JSONL export carries the new fields.
- Sample [`example_users.yaml`](examples/example_users.yaml) and an expanded RBAC/login/SSO section in [`docs/SECURITY_AND_TRUST.md`](docs/SECURITY_AND_TRUST.md).
- **Checksum verification for `v2-bootstrap` downloads.** `v2-bootstrap` now verifies every downloaded asset (the `ncc-v2-stack-*` archive, or the api/ui binaries + frontend archive in the legacy fallback) against the release `checksums.txt` before extracting/installing, matching the strictness `update` already enforced. Pinned by `TestVerifyDownloadedAsset`.
- **`--skip-checksum-verify` flag** on both `update` and `v2-bootstrap` as an explicit, clearly-warned escape hatch for air-gapped or internally-mirrored installs. Default is hard-fail on a missing checksum manifest or hash mismatch.
- **Windows self-update helper.** On Windows, `update` now writes an `apply-ncc-update.cmd` next to the binary that waits for the running process to exit, swaps in the downloaded `.new.exe`, and self-deletes — replacing the previous "copy the file yourself" instruction with a single command. Pinned by `TestWriteWindowsUpdateSwapHelper`. The helper is added to the `uninstall` cleanup set.
- **Notification delivery metrics.** Each run now records per-channel notification outcomes (email / webhook / slack) and, when `prom-enabled` is set, writes a run-level `notifications.prom` textfile exporting `nutanix_ncc_notification_attempts_total{channel=…}` and `nutanix_ncc_notification_failures_total{channel=…}`. Delivery failures were previously only logged; monitoring can now alert on them. A line is always emitted per channel (0 when unused) so alerting rules never break on a missing series. Pinned by `TestNotificationMetrics`, `TestWriteNotificationMetricsFile`, and `TestNotificationWrappers_SkipDisabled`.
- **Custom notification templates.** New optional config keys `email-subject-template`, `email-body-template`, and `webhook-template` accept Go `text/template` strings rendered against the run summary (`.Cluster`, `.FailCount`, `.WarnCount`, `.ErrCount`, `.InfoCount`, `.TotalChecks`, `.Overview`, `.StartedAt`, `.FinishedAt`, `.OutputFiles`). Empty = the built-in defaults. A broken template falls back to the default (logged, never drops the notification); an unknown field fails the template rather than emitting `<no value>`. Applied across the per-cluster, digest, and replay notification paths. Pinned by `TestRenderNotificationTemplate`, `TestApplyEmailTemplates`, and `TestSendWebhook_TemplateBody`.
- **NCC run metrics on the api-server `/metrics` endpoint.** The Prometheus rendering was split from the textfile writers (`promtext.RenderClusterChecks` / `RenderNotificationMetrics` / new `RenderRunSummaryMetrics`), and the api-server now reads the latest `run-summary.json` and serves per-cluster `ncc_cluster_up` / `ncc_cluster_checks_total{severity}` / `ncc_cluster_health_score` plus run-level `ncc_last_run_*` gauges. Prometheus can scrape the api-server directly instead of relying on a node_exporter textfile collector reading `<cluster>.prom`. Pinned by `TestRenderRunSummaryMetrics`.
- **Minimal, opt-in RBAC.** Setting `NCC_API_VIEWER_TOKEN` enables a read-only role: viewer-token holders may read non-settings `GET` endpoints but receive `403` on `/api/v1/settings/*` (which can expose secrets) and on any state-changing request; the full `NCC_API_TOKEN` / a session remains admin. When unset, behavior is unchanged. `/api/v1/health` reports `rbac_enabled`. Pinned by `TestWithAuthRBACViewer`.
- **Opt-in OpenTelemetry tracing.** New `internal/trace` package emits a span per cluster run when an OTLP endpoint is configured (`OTEL_EXPORTER_OTLP_ENDPOINT` or `NCC_OTEL_ENABLED=1`); otherwise the global no-op tracer makes it free. Errors are recorded on the span.
- **Mock-Prism integration tests.** `TestIntegration_DiscoverClustersV4_MockPC`, `TestIntegration_DiscoverClustersV3_MockPC`, and `TestIntegration_TaskPoll_MockPrism` exercise the v4/v3 discovery and task-poll HTTP round-trips against an in-process Prism Central.
- **Fuzz tests** for the NCC summary parser (`FuzzParseSummary`) and the HTTP-dump password redactor (`FuzzRedactJSONPasswordValue`). Their seed corpora are checked in.
- **CI quality gates.** New `.github/workflows/ci.yml` runs `go build` / `go vet` / `gofmt` / `go test -race`, `golangci-lint`, `govulncheck`, and a Trivy filesystem scan on every push to `main` and every PR.

### Security

- **Custom-CA and certificate-pinning options.** New `ca-bundle` (PEM of additional trusted CAs, verified against system roots + the bundle) and `pin-sha256` (comma-separated allowed server-cert SHA-256 fingerprints) provide safer alternatives to blanket `insecure-skip-verify`; pinning rejects a MITM cert that full-insecure mode would accept. Pinned by `TestNormalizePin` and `TestPinVerifier`.
- **Decoupled SMTP TLS verification.** New `smtp-insecure-skip-verify` controls SMTP STARTTLS verification independently of the Prism `insecure-skip-verify` flag, so a self-signed Prism cert no longer forces unverified mail delivery.
- **Optional webhook HMAC signing.** When `webhook-secret` is set, the webhook body is signed with HMAC-SHA256 and sent as `X-NCC-Signature: sha256=<hex>` so receivers can verify provenance. Pinned by `TestSignWebhookBody`.
- **Notification dead-lettering.** `notification-deadletter-dir` persists email/webhook/Slack payloads that fail to deliver after retries (with channel, cluster, and error) so a transient outage no longer silently loses the alert. Pinned by `TestWriteDeadLetter`.
- **Self-heal supervisor shell-injection hardening.** `startSelfHealSupervisor` now passes the service name through a shell-quoted `SERVICE_NAME` variable instead of concatenating it into the generated script's `echo` lines, closing a quoting/`$(...)` break-out vector.
- **Fixed a panic in the HTTP-dump password redactor.** `FuzzRedactJSONPasswordValue` found an out-of-range slice when a quoted value ended with a trailing backslash; the index is now clamped. This path runs whenever `log-http` is enabled.
- **Session invalidation on password change/reset.** Each local account carries a `token_gen` counter that is stamped into every session token it mints and bumped whenever the password is changed or reset. A changed/reset password therefore immediately invalidates all previously issued session cookies/bearer tokens (every other device is signed out); the acting user's change-password response re-issues a fresh cookie so their current session continues. Pinned by `TestSessionInvalidationOnPasswordChange` and `TestForcedPasswordChangeFlow`.
- **api-server Content-Security-Policy + response-header hardening.** Direct api-server responses now carry a `Content-Security-Policy` (`default-src 'none'` for API/JSON, a scoped policy for the two HTML help pages) plus `Cross-Origin-Opener-Policy: same-origin`, and the CORS `Access-Control-Allow-Headers` now includes `X-CSRF-Token` so the SPA's double-submit token works under cross-origin CORS. Pinned by `TestSecurityResponseHeaders`.
- **User-store master key no longer leaks into orchestrator child processes.** The api-server shells out to the orchestrator for runs, backups, restores, the detached restart, and the self-heal `doctor`. Those children inherited the full environment, including `NCC_MASTER_KEY` (the user-DB encryption key) — visible via `/proc/<pid>/environ` and re-inherited by anything the child itself spawned, even though the orchestrator only copies the *sealed* user DB as opaque bytes and never needs the key. Every orchestrator child is now launched with `NCC_MASTER_KEY` **scrubbed** from its environment (key-file sources are unaffected). Pinned by `TestScrubEnvDropsMasterKey`.
- **Backup restore hardened against decompression bombs + silent truncation.** `v2-restore` now streams each archive entry straight to disk in two passes (headers/validation, then bodies) instead of buffering the whole archive in memory, and enforces a **per-file cap (64 MiB), a total-size cap (512 MiB), and a max file count (10000)** shared with the verifier — so a malicious or corrupt archive (e.g. a tiny gzip that expands to gigabytes, reachable via the admin-only `POST /api/v1/settings/restore` upload) can no longer exhaust memory or disk. The verifier and restorer now use the **same per-file limit**, fixing a mismatch (verify allowed 64 MiB while restore truncated at 32 MiB) where a 32–64 MiB file could pass verification but be silently truncated on restore; an oversize file is now rejected rather than truncated. Pinned by `TestVerifyBackupArchiveEnforcesCaps`.

### Fixed

- **Alerts table could show incomplete data (or lose it entirely) after a failed or merged concurrent run.** Three compounding root causes, all in the aggregated `index.html`/`AGG` report path:
  - A cluster whose NCC run **failed outright** (connection/auth/timeout error) previously produced an empty `ClusterChecksSnapshot` with no checks and no `AGG` row at all, so it silently vanished from the Alerts table with no indication anything went wrong — indistinguishable from "healthy, nothing to report." `buildClusterChecksSnapshotFromResult` now synthesizes a visible `FAIL`-severity `"NCC run failed"` entry carrying the real error as its detail, in both `checks-snapshot.json` and `AGG`. Pinned by `TestBuildClusterChecksSnapshotFromResultFailure`.
  - `readInlineJSONVar`/`replaceInlineJSONVar` (used to read/patch the `const AGG = [...]` blob embedded in `index.html`, including on every concurrent/scoped-run merge) located the value's end with a naive `(?s)(.*?);` regex that stopped at the **first semicolon anywhere in the JSON**, including one inside a check detail string (e.g. "Description: X; Recommendation: Y" — extremely common in real NCC output). On read this silently truncated/invalidated the payload; on write (`mergeIndexHTML`), it located the *old* value's end the same buggy way, splicing fresh JSON together with a dangling fragment of the old JSON and **permanently corrupting the canonical report** until a full, non-merged rewrite. Replaced with a JSON-aware bracket/string-escape scanner (`findJSONValueEnd`). Pinned by `TestReadInlineJSONVarSemicolonInValue`, `TestReplaceInlineJSONVarSemicolonInOldValue`.
  - The output-permission preflight probe (`checkOutputPermissions`) opened the run's real `index.html` with `O_TRUNC` just to verify write access, and never removed it. A run that aborted **before** generating its real report (e.g. cluster/PC discovery failing outright) left a 0-byte `index.html` stub behind in its per-run output directory; the API server's artifact-merge step then read that empty stub as "this run legitimately produced zero rows" and, since the run owned every cluster, **wiped every alert out of the canonical aggregated report** — the table fell back to the Detail/KB-less `checks-snapshot.json` view, matching the "cluster IP with no detail" symptom originally reported. The probe no longer truncates a pre-existing file and now removes any stub it creates; `mergeIndexHTML`/`mergeRunSummary`/`mergeClusterArrayArtifact` additionally treat an empty per-run artifact as "produced nothing" (skip) rather than "produced zero rows" (wipe), as defense in depth. Pinned by `TestMergeIndexHTMLEmptyPerRunFileDoesNotWipeCanonical`, `TestMergeClusterArrayArtifactEmptyPerRunFileDoesNotWipeCanonical`, and the new `TestCheckOutputPermissions` subtests.
- **Dashboard hero severity counts could disagree with the Alerts table for RBAC-restricted users.** The hero cards (FAIL/ERR/WARN/INFO) were computed from the unfiltered `run-summary.json`/NCC-summary counts, while the table below applied cluster-group access filtering — so a viewer confined to a subset of clusters saw hero totals that included alerts from clusters they couldn't see in the table. The dashboard now filters `agg_rows`/`checks_snapshot` by the caller's allowed clusters (`cluster_access_unrestricted` / `allowed_clusters` from `/api/v1/auth/me`) before computing anything, and the table's own computed summary (via a new `onSummaryChange` callback) is the single source of truth the hero cards read from, so the two can no longer drift.
- **Self-heal runtime-drift false positive from a missing `--install-dir` and a process-identity mix-up.** The api-server's periodic self-heal timer invoked `doctor --json` without anchoring it to the install directory it manages, which could resolve run/backup paths against a different stack root and misclassify supervisor/runtime alignment as drifted; it now passes `--install-dir <config dir>` explicitly. Separately, `alivePIDByPattern` computed a candidate process's "identity" from the full `pgrep` search pattern instead of the actual binary name (first field of the pattern), which could reject a legitimately-alive process as an identity mismatch; it now derives identity from `filepath.Base` of the pattern's first field.
- **Restoring a backup taken on a different install directory left scheduled runs silently writing reports nobody was serving.** `v2-backup`/`v2-restore` round-trip `config.yaml` byte-for-byte, including its **absolute** `output-dir-filtered`/`output-dir-logs`/`run-history-dir` values. Restoring a backup from one install path (e.g. `/root/ncc-orchestrator`) onto a different one (e.g. `/root/test`) left those three values pointing at the *old* directory; the scheduler kept running successfully and writing fresh reports there, but the live api-server's dashboard reads `<install-dir>/outputfiles` and never saw them — showing "Stale · Nd ago" indefinitely even with a healthy `ncc-scheduler.log`. The existing post-restore self-heal already re-anchored the *scheduler's pointer* to `config.yaml` (`normalizeScheduleStatePaths`) but never touched the output-dir values recorded inside that file. `postRestoreValidateAndSelfHeal` now also re-anchors `output-dir-filtered`/`output-dir-logs`/`run-history-dir` to the current install directory whenever they look like they were carried over from a different one, surfaced in the restore response's `self_heal_notes`. See [`docs/TROUBLESHOOTING.md`](docs/TROUBLESHOOTING.md#dashboard-shows-stale--nd-ago-even-though-the-scheduler-log-shows-healthy-runs) for the manual fix on an already-affected install. Pinned by `TestNormalizeConfigOutputDirPaths`, `TestNormalizeConfigOutputDirPathsLeavesCustomExternalPathAlone`, `TestPostRestoreSelfHealIncludesConfigOutputDirNormalizationNote`.
- **`v2-install-service` failed to start the systemd unit on SELinux-enforcing hosts (`status=203/EXEC`).** Reproduced on a fresh Rocky Linux install: `systemctl status` reported `Main PID ... (code=exited, status=203/EXEC)` / `Unable to locate executable: Permission denied` for a supervisor binary under a home directory, even though the identical binary ran fine interactively and `ausearch -m avc` showed **no** denials. Cause: content under a home dir is labeled `admin_home_t` by SELinux policy default, and the `init_t` domain systemd execs units in is denied from executing it — a denial that's `dontaudited` on a targeted policy, so it never appears in the audit log. The existing code called `restorecon`, which only resets a file to its *policy-default* context (`admin_home_t` here), not `bin_t` as the comment claimed, so it was a no-op for this case. `v2-install-service` now forces `bin_t` on the whole `bin/` directory with `chcon` (the supervisor execs `ncc-api-server`/`ncc-ui-server` as children too, not just the orchestrator binary) and best-effort persists the rule with `semanage fcontext` so a later relabel/`fixfiles` can't silently revert it. See [`docs/TROUBLESHOOTING.md`](docs/TROUBLESHOOTING.md#v2-install-service--systemd-fails-with-status203exec-on-selinux-hosts) for the immediate `chcon`/`semanage` workaround on an already-installed service.
- **Scheduled runs are now visible in Active Runs and labeled in the Runs table.** Scheduled scans are launched directly by the systemd timer / cron, bypassing the api-server's run manager, so an in-progress scheduled run never showed under *Settings → Runs → Active & Queued Runs* (the api-server only knew about runs it spawned), and finished ones were indistinguishable from manual runs. The orchestrator now writes a per-pid run heartbeat into the output dir for the lifetime of every run; the api-server reads these to surface runs it didn't launch as **scheduled** active entries (with the recent scheduler-log tail, since there's no live stdout pipe to a detached run), cleaning up stale heartbeats whose process has exited. Runs are also tagged with their launch source (`NCC_RUN_SOURCE`, set by the generated scheduler command) recorded in `run-summary.json`, so the Runs table shows a **Scheduled** vs **Run** type. Pinned by `TestExternalActiveRunsLiveAndStale`.
- **Scheduled runs now appear in the dashboard "recent runs" history.** A scheduled scan only ever overwrote the single in-place `run-summary.json`, so the every-N-hours runs never accumulated — the Connection tab's "recent runs" count reflected only API/UI-triggered runs (which the api-server archives itself) plus the latest scheduled run, drastically undercounting reality. Generated schedule commands (systemd timer / cron, via `create-schedule` and the api-server) now pass `--run-history --retain-last 500 --retain-days 30`, so each scheduled run records a bounded per-run snapshot under `<output-dir-filtered>/runs` that the runs feed and sparkline read. (The flag is passed explicitly because it is authoritative for the run regardless of config-key precedence.) The example config also defaults `run-history: true` with bounded retention.
- **Runner/scheduler logs are no longer overwritten by progress-bar escape codes.** The live per-cluster progress bars (mpb) were written to stdout unconditionally, so when stdout is redirected to a file — the systemd-timer scheduler and the api-server both run the orchestrator as `… >> ncc-runner.log 2>&1` — the log filled with ANSI cursor-control frames (`\x1b[<n>A`, `\x1b[J`) that a viewer collapses to a single ~18-line final frame, making the log look truncated/empty. The progress bars are now rendered **only when stdout is an interactive terminal**; off-TTY their output is discarded and the structured zerolog lines (`phase change`, `cluster run completed`, `cluster run failed`) are the complete, readable record of each run.
- **Scheduled runs created from the UI/API always run with an absolute config path.** The schedule handler passed the run's `config`/`log_path` through to `create-schedule` as-is, so a **relative** value (e.g. the stored `config.yaml`) was resolved by the orchestrator against the **api-server's own working directory** (`<install>/bin`) — producing a cron line / systemd unit whose runner couldn't find `config.yaml`. The scheduled scan then failed with `configuration validation failed: at least one cluster must be provided` (exit 2) and silently produced no output (the dashboard went stale while the timer kept firing). The api-server now **anchors the schedule's config and log paths to absolute, install-root paths** before persisting and applying them, and the **systemd backend refuses to install a config-less timer** (a systemd run executes from the unit's `WorkingDirectory`, not the operator's cwd) rather than installing one guaranteed to fail on its first activation. Settings → Schedule now shows the resolved absolute config so the path is verifiable.
- **A second `v2-supervise` no longer clobbers the running stack's pid files.** Launching `v2-supervise` (or `v2-start --supervise`) while a supervisor was already active failed to bind the ports (its children crash-looped on "address already in use") and, on exit, **deleted the shared `run/v2-*.pid` files of the live stack** — blinding `v2-status`/`v2-stop` even though the systemd-managed stack was still serving. The supervisor now **refuses to start when another live supervisor already owns `run/v2-supervisor.pid`**, leaving the running stack's state intact, and reports a clear "another supervisor is already running" error. Pinned by `TestSuperviseRefusesSecondInstance`.
- **Scheduled (cron) runs now write output where the API/UI reads it — regardless of working directory.** Relative `output-dir-logs` / `output-dir-filtered` (and a relative `run-history-dir`) in `config.yaml` are now **anchored to the config file's directory** instead of the process working directory. A cron job runs the orchestrator with an arbitrary cwd (often the invoking user's home, e.g. `/root`), so a relative `outputfiles` previously landed beside that cwd and silently diverged from the install-dir path the self-healed `ncc-api-server`/`ncc-ui-server` serve — the dashboard would show stale data even though the scan ran. Anchoring to the config dir makes a scheduled run write to the same place an interactive run from the install dir does, so the self-healed stack always picks up fresh results. Absolute paths and flag-only (no config file) runs are unchanged. Pinned by `TestResolveUnderBase`, `TestBindConfigAnchorsRelativeOutputDirsToConfigDir`.
- **SAML SSO now completes through the UI origin.** `ncc-ui-server` proxies `/saml/*` straight through to the api-server (previously only `/api/*` was proxied, so `/saml/login` and `/saml/acs` hit the SPA), and those paths bypass UI-specific header injection so the SP flow is handled by the backend. The SP's request-tracking cookie is issued `SameSite=None` so it survives the IdP's top-level **cross-site POST** to `/saml/acs` (valid because the UI runs over HTTPS), and `/saml/*` is exempt from the api-server CORS origin allowlist (the signed assertion + relay-state cookie are the security boundary), fixing the `origin not allowed` (`NCC_API_FORBIDDEN`) error seen when the IdP POSTed its assertion back.
- **Restore preserves host-specific networking and TLS settings.** `v2-restore` no longer overwrites the target host's `.ncc-v2-start.json` networking with the backup's values: CORS allowed origins, advertise/backend URLs, listen addresses, the `--ui-insecure-http` flag, and UI TLS cert/key paths are preserved from the restoring host, so restoring a backup taken elsewhere no longer produces an `origin not allowed` UI lockout or a dangling certificate path.
- **First admin login over plain HTTP no longer loops.** Session cookies are no longer forced `Secure` by default; the attribute now tracks whether the UI is on HTTPS, so a browser on a non-localhost HTTP host actually stores the session cookie and the forced password-change screen appears instead of bouncing back to the login form.
- **Login/SSO errors no longer masked by the UI-server token diagnostic.** `ncc-ui-server` previously rewrote *every* backend `401` into the "Backend rejected the UI server's API token…" message. It now only emits that diagnostic when the UI server itself supplied the rejected credential (token/minted-session modes) and never for `/api/v1/auth/*` or `/saml/*`, so a wrong password surfaces the backend's clear `invalid username or password` and SSO/session failures pass through unchanged.
- **Local accounts/roles/SSO config persist across `v2-stop`/`v2-start`.** `v2-start` now passes an explicit, install-dir-colocated `--users-db <install-dir>/.ncc-api-users.json` (new `--users-db` override flag) to the api-server, instead of relying on a working-directory-relative default that could differ between launches.
- **Clicking a cluster link no longer also opens the alert Details drawer.** In the dashboard Alerts table the cluster link (opens Prism in a new tab) was bubbling its click up to the row handler, which also opened the right-hand Details drawer. The link now stops propagation, matching the existing KB-link behavior; clicking elsewhere on the row still opens the drawer.

### Refactored

- **`goNCC.go` package extraction.** Six focused leaf packages were carved out of the ~15.5k-line `goNCC.go`, each re-exported from `main` via type/function aliases so the thousands of existing references and call sites compile unchanged:
  - `internal/model` — foundational shared types (`Config`, `ClusterCredential`, `NotificationSummary`, `ParsedBlock`, `FS`, `HTTPClient`, `OSFS`) and `ClusterHealthScore`.
  - `internal/promtext` — Prometheus textfile writers (`WritePrometheusFile`, `WriteNotificationMetricsFile`, `SanitizeLabel`).
  - `internal/retryutil` — the shared retry/backoff helpers (`JitteredBackoff`, `IsRetryableStatus`, `RetryAfterDelay`), a stdlib-only leaf so both `main` and `internal/notify` can reuse them without an import cycle.
  - `internal/notify` — the email/webhook/Slack senders, retry wrappers, `text/template` overrides, and the per-channel delivery-metrics accumulator (run-level counters now read via `notify.ResetMetrics` / `notify.SnapshotMetrics`).
  - `internal/nccparse` — the NCC summary parser (`SplitLines`, `ParseSummary`, `ValidateParsedAlertsAgainstPluginResults`) producing `model.ParsedBlock`.
  - `internal/httpclient` — the `*http.Client` builder (`New`, aliased as `NewHTTPClient`): connection pooling, TLS policy, and the optional `LoggingTransport` with Authorization/Cookie/password redaction. The os-backed `OSFS` moved next to the `FS` interface in `internal/model`.
  Behavior is identical and each package ships its own unit tests (notification, template, parser, and HTTP-redaction tests were relocated/added alongside their implementations). The full Go suite passes under `-race`.

### Changed

- **Interactive login + RBAC, enabled by default in containers.** When local accounts or SAML are configured, the api-server `auth-mode` transparently upgrades to `hybrid` so static tokens (automation) and cookie sessions (browsers) both work. `/api/v1/health` additionally reports `login_enabled`, `local_login`, and `saml_enabled`, and `rbac_enabled` now also reflects interactive login. `docker-compose.yml` / `Dockerfile.api` pass `--users-db` (file store) and `k8s/api-deployment.yaml` uses the Kubernetes Secret store (`--users-db-secret ncc-v2-users` + the `ncc-v2-api` service account), so the first-run admin bootstrap runs out of the box; `ncc-ui-server` auto-detects login and forwards browser sessions.
- **Dependency refresh.** Go modules updated (`github.com/modelcontextprotocol/go-sdk` 1.6.0→1.6.1, `golang.org/x/sys` 0.44→0.45, `mattn/go-colorable`, `mattn/go-runewidth`); OpenTelemetry SDK + OTLP/HTTP trace exporter added for the opt-in tracing. The Go directive was bumped `1.26.3 → 1.26.4` to pick up the stdlib `net/textproto` and `crypto/x509` fixes (`GO-2026-5039`, `GO-2026-5037`); `go vet`, `go test -race`, and `govulncheck` are clean. Frontend `npm audit` reports 0 vulnerabilities.
- Version bumped to `2.1.0` across `VERSION`, the orchestrator/api/ui `main.Version` defaults, the OpenAPI spec version, `binaryGO.txt`, `frontend/package.json`, the Helm chart, and the `k8s/` image tags.

### Remaining (tracked in the roadmap)

- **`goNCC.go` slimming (continued).** The extraction (`internal/model`, `internal/promtext`, `internal/retryutil`, `internal/notify`, `internal/nccparse`, `internal/httpclient`) is complete for v2.1.0. `goNCC.go` is still large; the remaining obvious candidate is the report renderers (`generateHTML` / `generateCSV` / `generateMarkdown` / `generateJSON` / `generateSARIF`), which are coupled to the combined-HTML and drilldown code and need a coordinated move. It can follow the same alias-backed, behavior-preserving pattern. See [`ROADMAP.md`](docs/ROADMAP.md).

### Known issues (fixed in v2.1.1)

- **`"NCC run failed"` Alerts-table rows are tagged `FAIL` instead of `UNKNOWN`.** Cosmetic/classification only — no data is lost or corrupted — but a cluster that couldn't be reached at all (connection/auth/timeout error) reads identically to a genuine failing NCC check, and inflates FAIL totals / drilldown-diff `new_failures` counts with connectivity noise. Severity priority also ranks `ERR` ahead of `WARN` in the Alerts table's default sort and the dashboard's hero pills/filter chips, rather than `WARN` ahead of `ERR`. **Workaround:** cross-reference `run-summary.json`'s per-cluster `ok`/`error`/`error_class` (already correct) rather than trusting FAIL counts derived from the Alerts table when a `"NCC run failed"` row is present. **Fixed in v2.1.1** — see below. See [`RELEASE_NOTES_v2.1.0.md`](docs/releases/RELEASE_NOTES_v2.1.0.md#known-issues-fixed-in-v211) for full detail.

---

## [2.0.2] - 2026-05-29

Maturity + patch release. Includes the v2.0.0 / v2.0.1 → v2.0.2 patch chain (path / CORS / IPv6 / extractor / uninstall), plus a substantial trust-and-operability layer: Windows VERSIONINFO, optional code-signing hooks, `verify` / `doctor` / `v2-status` subcommands, `ncc-api-server --health-check` mode, Prometheus `/metrics`, shell completions, CycloneDX SBOMs, SLSA build provenance, `release-attestation.json`, and `docker compose` one-command launch. **Affiliation note:** independent open-source project; not affiliated with or endorsed by Nutanix, Inc.

### Added

- **`ncc-orchestrator verify`** subcommand prints embedded version / git revision / build date / Go version / executable SHA-256, project URL, license, and an explicit non-affiliation disclaimer. Pinned by `TestRunVerifyCommand_OutputContract` and `TestSha256OfFile_RoundTrip`.
- **`ncc-orchestrator doctor`** subcommand: 5-section diagnostic (verify, v2-check, v2-status, environment, log tails) plus a redacted support tarball under `./ncc-support-<UTC-timestamp>.tar.gz`. Config secrets matching `password / secret / token / credential / api-key / client-id` are replaced with `***REDACTED***` before they enter the bundle. NCC_* env var **names** are listed but **values** are redacted.
- **`ncc-orchestrator v2-status`** subcommand reads `<install-dir>/run/v2-*.pid`, checks each PID is alive, probes `/api/v1/health`, and prints a status table (or JSON with `--json`). Tolerant of missing PID files.
- **`ncc-orchestrator completion bash|zsh|fish|powershell`** generates shell-completion scripts via cobra's built-in generators. Stays in lockstep with the actual subcommand / flag set automatically.
- **`ncc-api-server --health-check`** probe-only mode: connects to `/api/v1/health` using the on-disk token and exits 0/1. Designed for Docker `HEALTHCHECK` and Kubernetes `livenessProbe`; `Dockerfile.api`'s HEALTHCHECK now uses it instead of bundling `wget`.
- **`/metrics` Prometheus endpoint** on the api-server: build info, process uptime, run state + counters (`ncc_runs_triggered_total`, `ncc_runs_completed_total`, `ncc_runs_failed_total`), Go runtime stats, rate-limiter counters. Auth-gated by default; pass `--metrics-public` for token-free scraping on private networks. Content type `text/plain; version=0.0.4; charset=utf-8`.
- **Standalone API / UI server stack-aware mode** via the new `internal/v2layout` package. `ncc-api-server` and `ncc-ui-server` invoked from `<X>/bin/` now auto-resolve `--repo-root`, `--config-path`, `--output-dir`, `--log-dir`, `--token-file-path`, and `--orchestrator-bin` to matching paths inside the extracted stack; symlink-resolved consistently. Pinned by `TestApplyStackAwareDefaults_RespectsExplicitOverrides`, `TestUIExplicitFlagSet`, and the `internal/v2layout` test suite.
- **Helpful subcommand redirect** in `ncc-api-server` and `ncc-ui-server`: invoking with an orchestrator-only positional arg (`update`, `v2-start`, `doctor`, …) now exits 2 with a message pointing to `bin/ncc-orchestrator <subcommand>` instead of silently starting a server.
- **Windows VERSIONINFO** embedded in every Windows binary via `tools/winversioninfo` (uses `github.com/josephspurrier/goversioninfo`). ProductName, FileDescription, CompanyName, LegalCopyright, LegalTrademarks (with non-affiliation disclaimer), and version number all visible in Windows Properties → Details. `.syso` files are gitignored and regenerated each release.
- **Optional code-signing hooks** in `binaryGO.txt`: macOS Developer ID + notarization (`codesign` + `xcrun notarytool`), Windows Authenticode (`osslsigncode`), Linux GPG detached signatures. No-op unless the matching env vars are set. The Windows hook now embeds a publisher description (`-n`) and URL (`-i`) into the signature.
- **Self-signed Windows signing helpers** `scripts/sign-windows.sh` (macOS/Linux build host via openssl + osslsigncode) and `scripts/sign-windows.ps1` (native Windows via `New-SelfSignedCertificate` + `Set-AuthenticodeSignature`). Both apply a real Authenticode signature with the project publisher subject and export a public `.cer` for fleets to import into Trusted Publishers. `docs/SECURITY_AND_TRUST.md` documents what controls the SmartScreen "Publisher" line and how to trust a self-signed cert fleet-wide. Note: a CA-issued (OV/EV) certificate is still required to clear SmartScreen for public distribution.
- **`release-attestation.json`** emitted by `binaryGO.txt`: per-release provenance manifest with product, version, git revision, git dirty, build host OS/arch, project URL, license, non-affiliation disclaimer, and per-artifact SHA-256s.
- **CycloneDX 1.5 SBOMs** generated by `binaryGO.txt` via `cyclonedx-gomod` (one `bom-<binary>.cdx.json` per main package). Drop-in for Trivy / Grype / Dependency-Track. Generation step skips silently when `cyclonedx-gomod` is not installed.
- **`.github/workflows/release.yml`** — tag-driven release pipeline: builds via `binaryGO.txt`, generates SBOMs and `release-attestation.json`, signs every artifact with `actions/attest-build-provenance@v2` (SLSA build provenance), and publishes a GitHub Release. Verifiable with `gh attestation verify`.
- **`docker-compose.yml`** + updated `Dockerfile.api` — one-command stack launch (`docker compose up -d`). UI start is gated by the api-server's HEALTHCHECK, which uses the new `--health-check` mode. Token shared between containers via a named volume; no secret in env vars.
- **`docs/SECURITY_AND_TRUST.md`** documents the entire trust chain: SHA-256 verification, OS first-run guidance (Gatekeeper / SmartScreen / executable-bit), `verify` output schema, Windows file-properties dialog, GPG signature verification, SBOM consumption, and SLSA attestation verification.
- **README "Run on macOS / Windows / Linux (trust & verification)"** section + **"Running individual components (API only / UI only)"** section explain stack-aware standalone launches and OS security bypasses.

### Fixed

- **Windows: shipped `.exe` binaries are no longer reported as "not executable."** `v2-check`, `v2-start`, and the api-server's startup guard tested the Unix executable bit (`mode & 0o111`), which is always 0 on Windows — so `v2-check` failed with `orchestrator-bin / api-server / ui-server binary not executable` and `v2-start`'s api-server child exited 1 with `orchestrator binary is not executable: …\ncc-orchestrator.exe`, even after `Unblock-File`. The executability test now lives in `v2layout.IsExecutable` and is OS-aware: Windows checks the file extension against `PATHEXT` (default `.COM;.EXE;.BAT;.CMD`); Unix keeps the strict `mode & 0o111` check. Pinned by `TestIsExecutable`, `TestHasWindowsExecutableExt`, `TestHasWindowsExecutableExt_RespectsPATHEXT`.
- **`v2-check` / `v2-start` / `v2-stop` / `uninstall` now auto-detect the stack root from the running binary's location.** When invoked from `<X>/bin/<self>` and `<X>` looks like a v2 layout (contains `frontend-dist/` or `bin/ncc-api-server*`), the install-dir defaults to `<X>` instead of `<cwd>/.ncc-v2`. Secondary paths (`--config-path`, `--output-dir`, `--log-dir`, `--token-file`) default to `<install-dir>/<name>`. If `<install-dir>/config.yaml` is missing, falls back to `<install-dir>/example_config.yaml` with a warning. Resolves the user-reported `v2-check failed (5 issues)` when running from inside an extracted stack.
- **`v2-start` against the recommended layout no longer fails with `path escapes repo root`.** The api-server's `--repo-root` (path-traversal sandbox) was hardcoded to `os.Getwd()`. When the user ran `./ncc-orchestrator v2-start` from `<X>/bin/`, repo-root would be `<X>/bin` but the auto-resolved config-path / output-dir / token-file landed under `<X>` — outside the jail. `runV2Start` and `runV2Bootstrap`'s start-script generator now compute repo-root as the install-dir-or-CWD ancestor (the directory that contains both) and pre-resolve macOS `/tmp` → `/private/tmp` symlinks so the api-server's internal EvalSymlinks comparison sees a consistent prefix.
- **`v2-start` `--wait-ready` no longer hangs / times out when binding to a loopback IP.** `localHTTPURLFromListen` was rewriting `127.0.0.1:port` to `localhost:port` for both the wait-ready check and the UI→API backend URL. On macOS `localhost` resolves to `::1` (IPv6) first, but the api-server is bound IPv4-only, so the connection was refused even though the server was healthy. The helper now preserves the user-supplied host. The CORS allow-list separately gains the `http://localhost:port` form when the UI binds loopback so browsers reaching the UI under either name still succeed.
- **`orchestrator_bin` reported by `/api/v1/health` is now an absolute path that exists on disk.** Previously `resolveV2OrchestratorBin` returned `./ncc-orchestrator` (correct relative to the orchestrator's CWD), but the api-server interpreted it relative to its own CWD (= repo-root), producing a non-existent path. API-triggered runs would have failed to spawn the orchestrator. Helper now returns absolute, symlink-resolved paths.
- **Output extractor preserves executable mode bits** ([carry-over from in-flight 2.0.2 work]). `extractTarGzArchive` and `extractZipArchive` now use the mode in the archive header instead of hardcoded `0644`, so binaries inside `ncc-v2-stack-*.tar.gz` and `.zip` come out as `0755` after `update`.
- **Uninstall sweeps both legacy and new layouts.** `uninstall --remove-local` now adds install-dir-relative `outputfiles/`, `nccfiles/`, `promfiles/`, `logs/`, `.ncc-api-token`, `.ncc-api-schedule.json`, `.ncc-api-notifications.json` to the cleanup set in addition to the existing CWD-relative entries. Belt-and-braces for the rare `--remove-v2-runtime=false` path.

### Changed

- **`v2-check` / `v2-start` / `v2-stop` / `uninstall` flag defaults are now empty strings** instead of hardcoded `.ncc-v2` / `config.yaml` / `outputfiles` / `nccfiles` / `.ncc-api-token`. Empty values are resolved at runtime via the auto-detect logic above. Explicit values are honored as before.
- **README** quick-start updated to show the new no-flags flow first, with the explicit-flags form as the legacy / advanced fallback. Two new sections: "Run on macOS / Windows / Linux (trust & verification)" and "Running individual components (API only / UI only)".
- **Project attribution** rewritten across the codebase, embedded metadata, documentation, and `release-attestation.json`: explicit non-affiliation disclaimer ("not affiliated with or endorsed by Nutanix, Inc."), copyright attributed to the maintainer + contributors, license stated as MIT.
- **`Dockerfile.api`** HEALTHCHECK now uses `ncc-api-server --health-check` instead of bundling `wget`. Drops the runtime-image dependency on a curl-equivalent.

### Tests

- New unit tests: `TestResolveV2RepoRoot`, `TestIsPathAncestor`, `TestResolveV2PathToReal_NonExistentSuffix`, `TestLocalHTTPURLFromListen`, `TestLoopbackAltOriginFromListen` (in `goNCC_test.go`); `TestRunVerifyCommand_OutputContract`, `TestSha256OfFile_RoundTrip` (verify subcommand); `internal/v2layout/layout_test.go` (`TestDetectStackRoot`, `TestFindBinary`, `TestConfigPath`); `cmd/ncc-api-server/stack_aware_test.go`, `cmd/ncc-ui-server/stack_aware_test.go`; `tools/winversioninfo/main_test.go` (`TestSplitVersion`).
- Smoke matrix re-run from a fresh extract of `ncc-v2-stack-darwin-arm64.tar.gz`: update v1→v2, legacy `v2-bootstrap` from project root, `v2-start --detach --wait-ready` from `<X>/bin/`, CORS preflight from both `localhost` and `127.0.0.1` origins, UI proxy reachability, `v2-stop`, `uninstall --dry-run`, `--health-check`, `v2-status` (alive / dead-stale-pid), `doctor` (bundle redaction verified, plaintext-secret count = 0), `completion` for all four shells, `/metrics` (Prometheus exposition format with correct content-type), `cyclonedx-gomod` SBOM emit. All pass.

### Upgrade

```bash
# from anywhere a v2.0.0 / v2.0.1 binary lives
./ncc-orchestrator update --allow-major-upgrade
```

The package-level updater introduced in 2.0.1 handles 2.0.2 the same way: download `ncc-v2-stack-<os>-<arch>.tar.gz`, verify SHA-256, extract, and atomically install `bin/`, `frontend-dist/`, `example_config.yaml` over the resolved install-dir.

---

## [2.0.1] - 2026-05-27

Patch release with one substantial behavior change: **`update` now upgrades the v2 stack as a single package, irrespective of which binary (orchestrator, api-server, ui-server, or any renamed variant) was invoked.** All v1.x users should upgrade via this release rather than v2.0.0.

### Changed

- **`update` is now a package-level operation** ([#9]). When the selected release publishes a `ncc-v2-stack-<os>-<arch>.{tar.gz,zip}` archive (true for v2.0.0+), `update` downloads it, verifies the SHA-256 against `checksums.txt`, extracts to a private temp dir, and atomically installs `bin/*` + `frontend-dist/` + `example_config.yaml` into the resolved install directory. The running binary is self-replaced from the canonical-or-basename-matched entry in the extracted `bin/`. Install-dir auto-detection: running from `<X>/bin/<self>` → install over `<X>`; otherwise install into the binary's directory. This makes the upgrade path identical regardless of which binary you ran or how you renamed it. For legacy v1.x releases without a stack archive, falls back to the original single-binary update path.
- **Legacy single-binary selector hardening (fallback path).** `pickAssetForCurrentPlatform` now prefers assets whose name starts with the running executable's basename (e.g. `ncc-orchestrator-*`) before falling back to the legacy first-match behavior. Retained as defense in depth even though the package-archive path is now primary.

### Fixed

- **`v2-bootstrap` / `v2-start` failed against the v2.0.0 stack archives** because the layout-check (`hasBootstrappedV2Layout`) only accepted canonical binary names (`bin/ncc-api-server`), but v2.0.0 stack archives packaged platform-suffixed names (`bin/ncc-api-server-<os>-<arch>`). The lookup helpers now accept either form, so existing v2.0.0 stack archives bootstrap cleanly, and future archives can converge on canonical names.
- **`pickAssetForCurrentPlatform` regression on multi-binary releases** ([#9]) — The original P0: GitHub returns release assets alphabetically, so when v2.0.0 shipped three binaries per platform the v1.x self-updater silently overwrote `ncc-orchestrator` with the api-server binary. Replaced by the package-update flow above; the legacy code path also got the basename-prefix selector fix as a fallback.
- **v2.0.0 release-asset layout hotfix (2026-05-27 19:35Z)** — As an immediate mitigation for users still on v1.x updaters, the 12 standalone `ncc-api-server-*` and `ncc-ui-server-*` assets were removed from the v2.0.0 release; the api-server and ui-server binaries continue to ship inside `ncc-v2-stack-*` archives.
- **macOS `._*` resource-fork sidecars** are no longer included in tarballs (`COPYFILE_DISABLE=1` + `--no-mac-metadata` honored by BSD tar).

### Build / packaging policy

- `binaryGO.txt` step 6 renames binaries inside the stack archive to canonical names (`bin/ncc-orchestrator`, `bin/ncc-api-server`, `bin/ncc-ui-server`) without platform suffix. Matches the v2-bootstrap expected layout.
- `binaryGO.txt` step 7 enforces the no-standalone-server-binaries publishing policy at build time (excluded from `checksums.txt` and therefore from publishable assets). Documented inline with rationale.
- `binaryGO.txt` step 0 exports `LDFLAGS` so the variable survives step-by-step shell invocation.
- Version metadata bumped to `2.0.1` across `VERSION`, `goNCC.go`, `cmd/ncc-api-server/main.go` (default `Version` + OpenAPI `info.version`), `cmd/ncc-mcp-server/main.go`, `helm/ncc-orchestrator/Chart.yaml`, `helm/ncc-orchestrator/values.yaml`, and the three k8s manifests.

### Tests

Seven tests / twenty sub-cases added covering the package selector, install-dir resolution, layout-check naming tolerance, the v2.0.0 regression path, and the legacy-release fallback.

### Migration

- **From v1.x:** Run `ncc-orchestrator update --allow-major-upgrade` against v2.0.1 (or v2.0.0 since the hotfix). The fixed selector picks `ncc-orchestrator-*` correctly.
- **From v2.0.0:** Run `ncc-orchestrator update`. No major upgrade flag needed.
- **From a corrupted v2.0.0 install** (api-server downloaded in place of orchestrator): Re-download `ncc-orchestrator-<os>-<arch>` directly from the v2.0.1 release page or run the recovery `curl` snippet documented in `RELEASE_NOTES_v2.0.0.md` → Known issues.

[#9]: https://github.com/lTSPV75BRO/Nutanix-ncc-orchestrator/issues/9

---

## [2.0.0] - 2026-05-05 (release-candidate hardening through 2026-05-27)

### Added (late-cycle hardening, 2026-05)

- **`example_config.yaml`** — Repo-rooted, validator-clean (`ncc-orchestrator validate-config`) reference config that ships in `dist/` and inside every `ncc-v2-stack-*.tar.gz`/`.zip` archive. Uses `secret://NAME` references with `secrets-provider: env` so it works out-of-the-box once `NCC_PASSWORD` (and optionally `SMTP_PASSWORD`, `WEBHOOK_TOKEN`) are exported.
- **`DELETE /api/v1/runs/active`** — Cancel a stuck/in-flight orchestrator run from the UI; returns `409` with structured `error_code` when no run is active.
- **`GET /api/v1/runs/{id}`** — Single archived run metadata + embedded summary, including artifact bodies (`run-summary.json`, `ncc-run-record.json`, `regression-summary.json`, `checks-snapshot.json`, `run-meta.json`); rejects path traversal (`..`/`/`).
- **Header trigger button with live elapsed time** — Top-ribbon Run control now shows a pulsing primary-tinted button with spinning icon and `Running · Xm Ys` elapsed time, mirroring the Settings → Runs indicator.
- **Context-aware Dashboard empty states** — Alerts table now distinguishes "Run in progress" (with live output link), "All clusters clean", and onboarding "No alerts yet" states based on the active-run query and last summary.
- **Schedule input validator** — `action=create` now requires at least one of `cron` or `every`; covered by `TestValidateScheduleInput` table-driven test.
- **Audit + meta route surface** — Audit query params (`limit`, `since`, `source`) are validated server-side with structured `400` on bad input; CORS `Access-Control-Allow-Methods` now includes `DELETE`.

### Security (late-cycle hardening)

- **Go toolchain upgraded 1.26.2 → 1.26.3** — Fixes five Go standard-library CVEs surfaced by `govulncheck`:
  - `GO-2026-4976` ReverseProxy query forwarding (`net/http/httputil`)
  - `GO-2026-4971` `net.Dial` / `LookupPort` NUL-byte panic
  - `GO-2026-4918` HTTP/2 transport infinite loop on bad `SETTINGS_MAX_FRAME_SIZE`
  - `GO-2026-4977` and the related stdlib advisories
  - After upgrade: `govulncheck ./...` → **No vulnerabilities found**.
- **npm DOMPurify override `^3.4.7`** — Pinned via `package.json#overrides` to clear 5 transitive DOMPurify advisories in `monaco-editor` (ADD_TAGS/FORBID_TAGS bypasses, SAFE_FOR_TEMPLATES bypass, prototype pollution, mutation-XSS) without downgrading Monaco; after override: `npm audit --omit=dev` → **found 0 vulnerabilities**.
- **`yaml` patch update** via `npm audit fix` — Closes deeply-nested-collection stack-overflow advisory (`GHSA-48c2-rrv3-qjmp`).

### Frontend / UX (late-cycle hardening)

- **Theme overhaul** — Dark mode rewritten to a near-black neutral charcoal palette; light mode rewritten to a clean zinc palette with crisp white cards; Ant Design and `styles.css` variables aligned through `theme.tsx`.
- **Monaco editor local + themed** — `@monaco-editor/react` now loads `monaco-editor` locally (resolves CSP `script-src 'self'` violation that was blocking the editor from the CDN). Workers bundled via Vite `?worker` imports. Custom Monaco themes (`ncc-light`, `ncc-dark`, `ncc-it-pro`) registered to mirror the app palette; fallback `<textarea>` styled to match.
- **Form/Accessibility cleanup** — Added `id`, `name`, `htmlFor`, `aria-label`, and `autoComplete` across `ConfigSection`, `RunsSection`, `ScheduleSection`, `PolicyGateBuilderSection`, `AuditLogSection`, `LogsSection`, `DashboardPage`, `ApiExplorerSection`, `JsonOutputsSection`, `RawOutputsSection`, and `SecretsMigrationModal`; trigger-run password field is now wrapped in a real `<form>`; eliminates the DOM warnings for unassociated labels, missing `id`/`name`, password-not-in-form, and missing autocomplete.
- **Runs table redesign** — Replaced often-blank "Index" column with `Type`, `Status`, `Duration`, `Clusters`, and `Issues` columns; cells degrade to `—` for trigger entries.
- **Sparkline correctness** — Fixed timezone bug in `RecentRunsSparkline` (mixed UTC and local dates) via `localDateKey` helper; filtered to count only `history`/`summary` sources so trigger events no longer inflate the "runs in last 7 days" count.

### Build / Release

- **`binaryGO.txt` overhaul** — Preflight checks, consolidated variable declarations, local-arch symlinks, example-file copy, cleaner tar/zip archives, and end-to-end verification (`api/health` filter, version assertion).
- **Production verification (2026-05-27)** — `govulncheck ./...` clean, `npm audit --omit=dev` clean, `go test -race -count=1 ./...` clean, `gofmt -l .` clean, `go vet ./...` clean, `tsc --noEmit` clean, `vite build` clean.

### Added

- **Full v2 application stack in 2.0.0** — Release scope now explicitly includes API (`cmd/ncc-api-server`), UI (`cmd/ncc-ui-server` + `frontend`), and UI-integrated API proxy surface for `/api/v1/*`.
- **Build-from-scratch documentation** - Added `docs/BUILD_FROM_SCRATCH.md` with full setup flow for clean machines, including local build, frontend build, v2 stack startup, tests, packaging, and Kubernetes verification.
- **Release validation suite for v2.0.0** — Production checks and edge-case verification documented with reproducible command evidence.
- **CodeQL workflow alignment** — Added repository workflow that analyzes only `go` and `actions`, preventing JS/TS language-detection failures in this branch scope.
- **v2.0.0 release documentation set** — Added release notes, production-readiness checklist, and milestone summary documents for the v2 train.
- **Build and handover guides** — Added `docs/BUILD_FROM_SCRATCH.md` and `docs/ARCHITECTURE_AND_HANDOVER.md` for end-to-end onboarding, operations, and ownership transfer.
- **Clean v2 uninstall tooling** — Added `scripts/uninstall-v2-clean.sh` as the canonical Kubernetes/runtime cleanup entrypoint; legacy `scripts/uninstall-ncc-orchestrator.sh` now delegates to it.
- **CLI local uninstall command** — Added `ncc-orchestrator uninstall` for standalone local cleanup of artifacts/state created by the binary.
- **`v2-check` preflight command** — Added lightweight v2 runtime self-check for binary executability, config/path readiness, directory writability, and API/UI port bind availability before `v2-start`.
- **Scheduler health API** — Added `GET /api/v1/schedule/health` to expose scheduler runtime hints (`last_run`, `last_success`, `last_error`) and lock/log path metadata.

### Changed

- **Version baselines** — `VERSION`, default `main.Version`, Helm chart/appVersion, Helm values image tag, and Kubernetes manifest image tags aligned to `2.0.0`.
- **README release pointers** — Updated current release status links to `v2.0.0` documents and clarified current branch scope.
- **Documentation alignment across v2 docs** - Updated README, CONTRIBUTING, migration guide, and v2 architecture doc for consistent source-build and deployment instructions.
- **Kubernetes architecture docs** - Clarified API runner binary staging model (runner image -> API init container -> shared tools path) in design docs and release notes.
- **Kubernetes runtime model** — API now stages the runner binary via init container (`runner image -> /tools/ncc-orchestrator`) and validates `--orchestrator-bin` at startup (exists + executable).
- **Production readiness manifests** — Added startup/readiness/liveness probes to API and UI deployments to improve rollout safety and self-healing behavior.
- **Preflight probe handling** — `.ncc-preflight-check` moved to a persistent read/write sentinel approach (no create/delete churn) with legacy typo cleanup.
- **Performance and reliability optimizations** — Cached exclude-title matchers/regex, reduced config re-parse and allocations in secret validation, de-duplicated replay metadata parsing, and eliminated redundant Prometheus writes during replay.
- **Console error UX** — Consolidated duplicate startup error logging to a single user-facing error path.
- **Scheduler overlap safety** — `create-schedule` now supports lock-enabled cron generation with `--with-lock` (default true) to prevent overlapping scheduled runs.
- **Security response handling** — Added redacted-safe config response content and startup warning for plaintext config passwords.
- **Logs UX operability** — Added UI `Follow tail` and `Jump to latest` controls for Runner Logs and Live Logs.

---

## [1.1.0] - 2026-04-21

### Added

- **`create-schedule` command** — New `ncc-orchestrator create-schedule` subcommand to create recurring NCC runs:
  - **Linux/macOS:** creates or updates a cron entry (`--type cron`, `--cron` or `--every`)
  - **Windows:** creates or updates a Scheduled Task (`--type windows`, `--every`)
  - Supports safe preview mode with `--print-only` (default true).
  - New scheduler actions: `--action list|remove|run-now`.
- **MCP scheduler tools** — New MCP tools `create_schedule`, `list_schedules`, and `delete_schedule` for schedule lifecycle operations from AI clients.
- **Run history snapshots** — Optional `--run-history` writes timestamped snapshots under `--run-history-dir` with retention controls (`--retain-last`, `--retain-days`).
- **Regression awareness** — New `regression-summary.json` compares current FAIL counts to previous `run-summary.json`; `--notify-on-regression` only sends notifications when FAIL count increases.
- **Drill-down diff and snapshots** — Added `checks-snapshot.json` and `drilldown-diff.json` with per-check change tracking (new/resolved FAILs, severity changes).
- **Flaky check detection** — Added `flaky-checks.json` with lookback-based severity transition analysis (`flaky-lookback-runs`, `flaky-min-transitions`).
- **Health and SLO exports** — Added per-cluster `health_score` plus `avg_health_score` / `min_health_score` in `run-summary.json`, and `slo-dashboard.json` for dashboards.
- **SARIF export** — New per-cluster output format `sarif` in `--outputs`.
- **Config schema + validation mode** — New `config-schema` and `validate-config` commands for config ergonomics in CI/CD.
- **Policy gates** — Added `policy-gates` support for release/CI rules such as `new-fails>0` or `min-health-score<90`, with violations written to `policy-gates.txt`.
- **Secrets provider** — Added `secret://` resolution for sensitive fields using `secrets-provider=env|file` and optional `secrets-file`.
- **Quiet hours and maintenance windows** — Added notification suppression via `quiet-hours` and `maintenance-windows`.

### Changed

- **ncc-run-record metadata** — Added `git_revision`, `hostname`, and `scheduler_source` for better traceability.
- **Adaptive resilience on 429** — Effective cluster concurrency now adapts down/up based on HTTP 429 pressure (`--adaptive-parallelism`).
- **Single-file report option** — `--single-report` writes `ncc-report-single.html` alongside `index.html`.
- **Strict validation by default** — Config validation now rejects unknown keys and enforces strict value typing by default.

---

## [1.0.0] - 2026-04-07

### Added

- **Nutanix API v4 (default)** — Cluster discovery, start-checks, and Prism task polling use v4 paths where applicable; configurable `nutanix-v4-api-version` (e.g. `v4.2`). Legacy v3 remains available via `ncc-api-version: Legacy` (alias `v1`).
- **Cluster resolution for v4** — `GET .../config/clusters` matches `--clusters` to the correct registered entity (name, extId, external address, or CVM IP); `nodeIps` for run-system-defined-checks come from that cluster’s CVMs (fixes Prism Central multi-cluster / NCC-40023 cases).
- **run-summary.json** — Per-cluster `clusters[]` with `ok`, severity counts, `checks_total`, and `error`; `exit_code` mirrors process exit (0 = all OK, 1 = all failed, 3 = partial success).
- **Exit code 3** — When at least one cluster succeeds and at least one fails, the process exits **3** (partial success). See README.
- **Semver for `--update`** — Version comparison uses [Masterminds/semver](https://github.com/Masterminds/semver); fallback to legacy parse if non-semver.
- **docs/TROUBLESHOOTING.md** — Common TLS, multi-cluster, and API issues.
- **ncc-run-record.json** — Versioned bundle (`schema_version`, orchestrator version, full `run` summary) for pipelines.
- **discover-clusters `--format`** — `lines` (default), `table`, or `json` (name, ext_id, address, api).
- **HTTP rate limits** — Logs `X-RateLimit-*` / `X-Api-Ratelimit-*` on 429; caps long `Retry-After` waits.
- **Helm chart** — `helm/ncc-orchestrator` for templated CronJob image and schedule.
- **Kustomize** — `k8s/kustomization.yaml`; apply with `kubectl apply -k k8s/`.
- **Tests** — Golden CSV and per-cluster HTML fixtures, `httptest` retry for 429, KB markdown helper in `internal/kblinks`.
- **MCP `get_report`** — For `*.log` files, turns `KB NNNN` into markdown links to portal.nutanix.com.

### Changed

- **Version and images:** VERSION set to 1.0.0; Kubernetes CronJob and job-debug use image tag 1.0.0. First stable semver release.
- **Partial multi-cluster runs** — Previously exited **0** when some clusters failed; now exits **3** so automation can detect partial failure.

### Fixed

- **Viper / discover-clusters** — Duplicate `BindPFlag` for `insecure-skip-verify` (and related keys) no longer overrides root flags; `--insecure-skip-verify` on the main command is honored.

---

## [0.1.13] - 2026-03-02

### Added

- **MCP: `list_run_artifacts` tool**  
  List files in an NCC run output directory (run-summary.json, index.html, per-cluster .log/.html/.csv). Optional `output_dir` (default `outputfiles`).

- **MCP: `get_report` tool**  
  Read the aggregated index.html or a specific cluster report file. Optional `output_dir`, `file` (e.g. `index` or `10.0.0.1.html`). Large reports are truncated for context.

- **MCP: Resources**  
  - `ncc://run-summary` — latest run-summary.json (application/json).  
  - `ncc://report` — latest aggregated index.html (text/html).  
  Clients can list and read these via MCP resources/list and resources/read.

- **Documentation**  
  - docs/MCP_SERVER.md: new tools and resources table, “Possible future additions” section.  
  - MCP tool descriptors for list_run_artifacts and get_report.

### Changed

- **Version and images:** VERSION set to 0.1.13; k8s CronJob and job-debug use image tag 0.1.13.

### Fixed

- None explicitly tracked for this release.

---

## [0.1.12] - 2026-02-12

### Added

- **Digest notifications**  
  New option `--notify-digest` (config: `notify-digest`) sends **one email, one webhook, and one Slack message per run** with a run overview (clusters OK/failed, duration) instead of per-cluster notifications. Optional attachment of the aggregated `index.html` to the digest email when `email-attach-html` is set; optional base64-encoded index in the webhook payload when `webhook-include-html` is set.

- **Run summary log**  
  At the end of each run, a single structured log line is emitted with `clusters_ok`, `clusters_failed`, `duration_s`, and `index_html` path for easier parsing and monitoring.

- **Notification retries**  
  Email and webhook sends are wrapped in a retry loop (3 attempts with jittered backoff using `retry-base-delay` / `retry-max-delay`) to improve reliability on transient failures.

- **Replay + HTML attach**  
  In replay mode, per-cluster HTML (and CSV) is generated **before** sending notifications. When `email-attach-html` is set, the generated HTML file is attached to the replay email; when `webhook-include-html` is set, the replay webhook payload includes the report as base64.

- **Config path validation**  
  `validateConfig` now requires non-empty (after trim) values for `output-dir-logs`, `output-dir-filtered`, `log-file`, and `prom-dir`, with clear error messages.

- **HTTP log redaction**  
  When `log-http` is enabled, request/response dumps redact the `Authorization` and `Cookie` headers, and mask JSON values for `"password"` / `"Password"` fields to avoid leaking secrets in logs.

- **Documentation**  
  - README: HTTP pool/timeouts description, example webhook payload, testing email and webhook (webhook.site, MailHog, Mailtrap), `--version` behavior, `notify-digest` and env vars.
  - k8s/README: Runbook for CronJob failures (logs, job-debug, NFS permissions, prune images).
  - k8s ConfigMap: `notify-digest: false` option added.

- **Unit tests**  
  New/updated tests for `validateConfig` (path validation), `checkOutputPermissions`, digest overview format, and `ParseSummary` (no-block and check-name cases).

### Changed

- Per-cluster email/webhook/Slack are **skipped** when `notify-digest` is true; digest notifications are sent after the aggregated HTML is written.
- Replay mode uses `sendEmailWithRetry` and `sendWebhookWithRetry` for consistency with the main run.

### Fixed

- None explicitly tracked for this release.

---

## [0.1.11] - 2026-01-19

Reconstructed from git history: this version was not tagged and had no release
notes.

### Changed

- Reworked error handling and context management in the webhook and file
  processing code paths.

### Added

- More configuration options and validation in the runner.

---

## [0.1.10] - 2026-01-13

Reconstructed from git history; no release notes were written for versions up to
0.1.11.

### Added

- Cluster Name column in the per-cluster HTML report.
- More settings can be supplied through environment variables.

### Changed

- Refreshed the HTML report styling (two passes).
- Removed the per-cluster summary block from the HTML report.

---

## [0.1.9] - 2025-12-24

### Added

- **Email and webhook notifications** for run results.
- Author information in the README; updated example `config.yaml`.

---

## [0.1.8] - 2025-12-23

### Changed

- Prometheus metrics fixes and a rewritten `Prometheus.md` (including the metrics
  table).
- Release stream switched to `beta`.

---

## [0.1.7] - 2025-12-11

### Changed

- Go toolchain bumped; documentation updated; `.gitignore` adjusted.

---

## [0.1.6] - 2025-12-10

### Added

- **Prometheus monitoring support**: the runner writes textfile metrics for use
  with the node exporter.

### Fixed

- The severity pattern now accepts values containing spaces.
- Build values (version and stream) are injected correctly.

---

## [0.1.5] - 2025-10-24

### Security

- Fixed a code-scanning finding (incorrect conversion between integer types).
- Built with Go 1.25.3, which carried a security update.

### Changed

- Updated the LICENSE and `.gitignore`.

---

## [0.1.4] - 2025-10-01

First public version: the NCC Orchestrator command-line tool, which runs Nutanix
Cluster Check against clusters and collects the results. Added the README,
LICENSE and CONTRIBUTING guide.

---

Before 0.1.4 there were no tagged versions. The oldest commits are the initial
import on 2025-10-01.

---

[2.3.0]: https://github.com/lTSPV75BRO/Nutanix-ncc-orchestrator/releases/tag/v2.3.0
[2.2.1]: https://github.com/lTSPV75BRO/Nutanix-ncc-orchestrator/releases/tag/v2.2.1
[2.2.0]: https://github.com/lTSPV75BRO/Nutanix-ncc-orchestrator/releases/tag/v2.2.0
[2.1.1]: https://github.com/lTSPV75BRO/Nutanix-ncc-orchestrator/releases/tag/v2.1.1
[2.1.0]: https://github.com/lTSPV75BRO/Nutanix-ncc-orchestrator/releases/tag/v2.1.0
[2.0.2]: https://github.com/lTSPV75BRO/Nutanix-ncc-orchestrator/releases/tag/v2.0.2
[2.0.1]: https://github.com/lTSPV75BRO/Nutanix-ncc-orchestrator/releases/tag/v2.0.1
[2.0.0]: https://github.com/lTSPV75BRO/Nutanix-ncc-orchestrator/releases/tag/v2.0.0
[1.1.0]: https://github.com/lTSPV75BRO/Nutanix-ncc-orchestrator/releases/tag/v1.1.0
[1.0.0]: https://github.com/lTSPV75BRO/Nutanix-ncc-orchestrator/releases/tag/v1.0.0
[0.1.13]: https://github.com/lTSPV75BRO/Nutanix-ncc-orchestrator/releases/tag/v0.1.13
[0.1.12]: https://github.com/lTSPV75BRO/Nutanix-ncc-orchestrator/releases/tag/v0.1.12
[0.1.10]: https://github.com/lTSPV75BRO/Nutanix-ncc-orchestrator/releases/tag/v0.1.10
[0.1.9]: https://github.com/lTSPV75BRO/Nutanix-ncc-orchestrator/releases/tag/v0.1.9
[0.1.8]: https://github.com/lTSPV75BRO/Nutanix-ncc-orchestrator/releases/tag/v0.1.8
[0.1.7]: https://github.com/lTSPV75BRO/Nutanix-ncc-orchestrator/releases/tag/v0.1.7
[0.1.6]: https://github.com/lTSPV75BRO/Nutanix-ncc-orchestrator/releases/tag/0.1.6
[0.1.5]: https://github.com/lTSPV75BRO/Nutanix-ncc-orchestrator/releases/tag/0.1.5
[0.1.4]: https://github.com/lTSPV75BRO/Nutanix-ncc-orchestrator/releases/tag/0.1.4
