# Security and Trust

This document explains how to verify that the `ncc-orchestrator` binaries
you downloaded are authentic and how to run them on macOS / Windows /
Linux when the OS warns that the binary is "untrusted".

> **Project attribution.** `ncc-orchestrator` is an independent
> open-source tool, MIT licensed, maintained by [Prajwal Vernekar](https://github.com/lTSPV75BRO).
> It interacts with Nutanix products via their public APIs but is
> **not affiliated with or endorsed by Nutanix, Inc.** Any embedded
> metadata, signatures, or attestations in this project's releases
> reflect this open-source project, not Nutanix.

> **TL;DR**
>
> 1. Compare the SHA-256 of every file you downloaded against the
>    `checksums.txt` published with the GitHub release.
> 2. On macOS, run `xattr -d com.apple.quarantine <file>` (or right-click
>    "Open" once). On Windows, right-click → Properties → "Unblock".
>    On Linux, `chmod +x <file>`.
> 3. Run `ncc-orchestrator verify` to print the embedded build metadata
>    (version, git revision, vendor, self-hash) for the file you have
>    on disk.
> 4. Run `verify --online --require-signature` to verify the Ed25519
>    signature over `checksums.txt`; Linux users can additionally verify
>    the detached GPG signature with the published public key.

---

## What ships with each release

Every GitHub release publishes the following on its release page:

| File | Purpose |
| ---- | ------- |
| `ncc-orchestrator-<os>-<arch>` (or `.exe`) | Self-contained CLI (also handles `update`, `verify`, `v2-bootstrap`). |
| `ncc-v2-stack-<os>-<arch>.tar.gz` / `.zip` | Full stack: `bin/`, `frontend-dist/`, `example_config.yaml`. |
| `example_config.yaml` | Reference configuration (works as `config.yaml` if you copy it). |
| `RELEASE_NOTES_v<X.Y.Z>.md` | Per-release notes, including known issues and upgrade guidance. |
| `checksums.txt` | One line per artifact: `<sha256>  <filename>`. |
| `checksums.txt.sig` | Ed25519 signature over the complete checksum manifest. |
| `ncc-release-signing.gpg` | Public OpenPGP key for Linux detached-signature verification. |
| `release-attestation.json` | Single-file machine-readable provenance (vendor, git rev, build host, full artifact set with sizes/hashes). |

The free release pipeline always signs `checksums.txt` with an Ed25519
release key embedded into the binaries and signs Linux binaries and stack
archives with GPG. macOS and Windows artifacts remain unsigned unless the
maintainer later configures paid Apple Developer ID/notarization or
Authenticode credentials:

- macOS binaries can be signed with the maintainer's Apple Developer ID and notarized.
- Windows `.exe` files can be signed with the maintainer's Authenticode certificate.
- Linux binaries / stack archives ship a `<file>.asc` GPG detached signature.

These signing chains attest to the project maintainer's identity (the
github.com/lTSPV75BRO account / `Prajwal Vernekar` per LICENSE), **not**
to Nutanix. The release page tells you which (if any) signing chains
are active for that release.

---

## Step 1 — Verify SHA-256 against `checksums.txt`

Every binary in the release has its SHA-256 listed in
`checksums.txt`. Compare yours before running anything.

### macOS / Linux

```bash
shasum -a 256 ncc-orchestrator-darwin-arm64
# expected: copy the matching line from checksums.txt
shasum -a 256 -c <(grep ncc-orchestrator-darwin-arm64 checksums.txt)
# OK  if the line ends with "OK"
```

### Windows (PowerShell)

```powershell
Get-FileHash .\ncc-orchestrator-windows-amd64.exe -Algorithm SHA256
# Compare the Hash field against checksums.txt
```

If the hashes do not match, **do not run the binary**. Re-download or
report the discrepancy on the [issue tracker](https://github.com/lTSPV75BRO/Nutanix-ncc-orchestrator/issues).

---

## Step 1b — Verify the signed release manifest

The release binary embeds the Ed25519 public key for its release stream.
After downloading the matching binary and release assets, verify the
checksum manifest online:

```bash
./ncc-orchestrator-linux-amd64 verify --online --require-signature
```

It fails when `checksums.txt.sig` is absent, invalid, or was signed by a
different key. This verifies release integrity without requiring an Apple,
Windows, or commercial code-signing identity.

Linux users can independently verify a detached signature after importing
the public key shipped with the release:

```bash
gpg --import ncc-release-signing.gpg
gpg --verify ncc-orchestrator-linux-amd64.asc ncc-orchestrator-linux-amd64
```

---

## Step 2 — Make the OS happy about an unsigned binary

Even when you've verified the SHA-256, the OS does not yet know that
*you* trust the binary. Each OS has its own one-time "unblock" gesture.

### macOS — Gatekeeper / quarantine

When a binary arrives via Safari, Mail, or `curl -O`, macOS adds a
`com.apple.quarantine` extended attribute. Gatekeeper then refuses to
run it ("cannot be opened because the developer cannot be verified")
**unless** the binary is notarized by Apple.

```bash
# 1. Make it executable.
chmod +x ncc-orchestrator-darwin-arm64

# 2. Strip the quarantine bit (one of the following two works).
xattr -d com.apple.quarantine ncc-orchestrator-darwin-arm64
# or recursively for an extracted stack:
xattr -dr com.apple.quarantine ncc-v2-stack/

# 3. Run.
./ncc-orchestrator-darwin-arm64 verify
```

If you'd rather use the GUI: in Finder, right-click the binary, choose
"Open", and click "Open" on the resulting dialog. macOS remembers your
decision for that file.

If your release is notarized, none of the above is required — Gatekeeper
will accept the binary on the first launch.

### Windows — SmartScreen / "Mark of the Web"

Windows attaches a "Mark of the Web" alternate data stream (`Zone.Identifier`)
to files downloaded from the Internet. SmartScreen then blocks the file
with "Windows protected your PC".

#### Method A: GUI (per file)

1. Right-click the `.exe` → **Properties**.
2. At the bottom of the **General** tab, tick **Unblock**.
3. Click **Apply** / **OK**.

#### Method B: PowerShell (scriptable)

```powershell
# unblock a single binary
Unblock-File .\ncc-orchestrator-windows-amd64.exe

# unblock everything in an extracted stack
Get-ChildItem -Recurse .\ncc-v2-stack-windows-amd64 | Unblock-File
```

#### Method C: SmartScreen prompt

When you double-click a blocked binary the first time, Windows shows a
"Windows protected your PC" dialog. Click **More info** → **Run anyway**.

If your release is signed with a code-signing certificate (especially an
EV certificate), SmartScreen accepts the binary without any of the above.

#### What controls the SmartScreen "Publisher" line?

The publisher name shown in the *"Windows protected your PC"* dialog and
the UAC prompt comes **only** from an Authenticode digital signature's
certificate subject. The embedded `VERSIONINFO` (CompanyName, ProductName,
etc., visible in **Properties → Details** and via
`(Get-Item file).VersionInfo.CompanyName`) is *not* used by SmartScreen.
So there is no metadata-only way to replace "Unknown publisher" — it
requires code-signing:

| Certificate | SmartScreen result |
| --- | --- |
| **EV code-signing** (CA-issued) | Real publisher, no warning immediately (instant reputation). |
| **OV / standard code-signing** (CA-issued) | Real publisher; warning persists until the cert/app builds download reputation. |
| **Self-signed** | "Unknown publisher" for the public; trusted only on machines that import the cert (see below). |
| **Unsigned** (default release) | "Unknown publisher"; verify via `verify` + `checksums.txt`. |

#### Optional: self-signed signing for managed fleets

For enterprises that deploy to machines they control, the repo ships
helpers that apply a **real Authenticode signature** using a self-signed
code-signing certificate, plus export the public certificate so it can be
trusted fleet-wide:

```bash
# From a macOS/Linux build host (needs openssl + osslsigncode):
./scripts/sign-windows.sh --dist dist
# -> signs dist/*-windows-*.exe and writes dist/ncc-codesign-public.cer
```

```powershell
# Or natively on Windows (PowerShell):
.\scripts\sign-windows.ps1 -Dist dist
# -> signs the .exe files and writes dist\ncc-codesign-public.cer
```

Then import `ncc-codesign-public.cer` into the **Trusted Publishers** (and,
for SmartScreen/Defender, the **Trusted Root Certification Authorities**)
store on the target machines:

```powershell
# Per machine (run elevated):
Import-Certificate -FilePath ncc-codesign-public.cer -CertStoreLocation Cert:\LocalMachine\TrustedPublisher
Import-Certificate -FilePath ncc-codesign-public.cer -CertStoreLocation Cert:\LocalMachine\Root

# Or fleet-wide via certutil / GPO / Intune:
certutil -addstore TrustedPublisher ncc-codesign-public.cer
certutil -addstore Root ncc-codesign-public.cer
```

Once the certificate is trusted, the binaries' signature validates
(`signtool verify /pa file.exe`, or **Properties → Digital Signatures**)
and the publisher name from the certificate subject is shown instead of
"Unknown publisher". Self-signed certificates are **not** trusted by
machines that have not imported them, so this is unsuitable for public
distribution — use a CA-issued (OV/EV) certificate for that, pointing
`scripts/binaryGO.txt`'s `NCC_WINDOWS_PFX_PATH` hook at the issued `.pfx`.

### Linux — executable bit

Linux does no signature verification by default. The only required
step is making the file executable:

```bash
chmod +x ncc-orchestrator-linux-amd64
./ncc-orchestrator-linux-amd64 verify
```

If your release ships GPG detached signatures (`<file>.asc`), verify
them as a sanity check:

```bash
gpg --verify ncc-orchestrator-linux-amd64.asc ncc-orchestrator-linux-amd64
```

---

## Step 3 — Confirm the binary's self-reported provenance

Every release embeds machine-readable build metadata via Go's link-time
flags and `-buildvcs=true`. The orchestrator surfaces it in two places:

### `ncc-orchestrator verify`

The most user-friendly form: prints version, git revision, executable
path, **and the SHA-256 of the binary on disk**, plus a URL pointing at
the matching GitHub release tag.

```text
$ ncc-orchestrator verify
ncc-orchestrator verify
-----------------------
version:           2.4.0
stream:            Release
build_date:        2026-09-25T20:00:00Z
go_version:        go1.27.1
os_arch:           darwin/arm64
git_revision:      914c71d27fb1...
git_dirty:         false
executable_path:   /usr/local/bin/ncc-orchestrator
executable_sha256: 23ee3cad876c...
license:           MIT
project_url:       https://github.com/lTSPV75BRO/Nutanix-ncc-orchestrator
affiliation:       independent open-source project; not affiliated with or endorsed by Nutanix, Inc.
verify:            compare executable_sha256 against checksums.txt at
                   https://github.com/lTSPV75BRO/Nutanix-ncc-orchestrator/releases/tag/v2.4.0
```

### `go version -m <binary>`

Works against any Go binary, no special tooling needed. Prints the Go
toolchain, module path, dependency tree, and the `vcs.*` settings from
`-buildvcs=true`:

```text
$ go version -m ncc-orchestrator-darwin-arm64
ncc-orchestrator-darwin-arm64: go1.27.1
        path    goncc
        mod     goncc   (devel)
        build   -buildmode=exe
        build   -trimpath
        build   vcs=git
        build   vcs.revision=914c71d2...
        build   vcs.time=2026-05-29T20:00:00Z
        build   vcs.modified=false
```

### Windows file Properties dialog

On Windows, right-click the `.exe` → **Properties** → **Details** tab.
Starting in v2.2.0 the dialog shows:

| Field | Value |
| ----- | ----- |
| File description | NCC Orchestrator (CLI + v2 lifecycle manager) |
| File version | 2.4.0.0 |
| Product name | NCC Orchestrator |
| Product version | 2.4.0 |
| Company | ncc-orchestrator (open-source project) |
| Copyright | (c) 2025-2026 Prajwal Vernekar and contributors. MIT licensed; see LICENSE. |
| Legal trademarks | NCC and Nutanix are trademarks of their respective owners; this project is not affiliated with or endorsed by Nutanix, Inc. |
| Original filename | ncc-orchestrator.exe |

The same metadata is embedded into `ncc-api-server.exe` and
`ncc-ui-server.exe`, so a cursory inspection from File Explorer is
enough to confirm the binaries originate from this open-source
project rather than from Nutanix or some other publisher.

---

## Step 4 — (Optional) Verify the signed git tag

Once we publish a maintainer GPG public key, every release tag is
GPG-signed. After importing that key:

```bash
git fetch --tags
git tag -v v2.4.0
# expected: "Good signature from <maintainer>"
```

This proves the **source revision** the release was built from is the
one the maintainer intended.

---

## How `release-attestation.json` fits in

`release-attestation.json` is shipped alongside `checksums.txt` and
contains the same hashes plus extra provenance fields the maintainer
controls — build host OS/arch, Go toolchain version, project URL, and
an explicit `affiliation` disclaimer — bound to the exact git revision
the release was built from. It's intended for IT-team automation that
wants to verify "this binary belongs to release X from this open-source
project" in one machine-readable file rather than parsing two text
blobs.

```json
{
  "product": "NCC Orchestrator",
  "version": "2.4.0",
  "stream": "Release",
  "git_revision": "914c71d27fb10cd4...",
  "git_dirty": false,
  "go_version": "go1.27.1",
  "project_url": "https://github.com/lTSPV75BRO/Nutanix-ncc-orchestrator",
  "license": "MIT (see LICENSE in the source repository)",
  "affiliation": "independent open-source project; not affiliated with or endorsed by Nutanix, Inc.",
  "artifacts": [
    {"name": "ncc-orchestrator-darwin-arm64", "size": 17481216, "sha256": "..."},
    {"name": "ncc-v2-stack-darwin-arm64.tar.gz", "size": 28567444, "sha256": "..."}
  ]
}
```

---

## Automatic verification during `update` and `v2-bootstrap`

The manual `checksums.txt` comparison in Step 1 is the canonical trust
anchor, but the binary also performs it for you whenever it downloads
release artifacts.

- **`ncc-orchestrator update`** — every download path (single-binary,
  the `ncc-v2-stack-*` package, and `--binary-url`) hashes the bytes it
  received and compares them against the release `checksums.txt` (for
  `--binary-url`, against the `--binary-sha256` you supply). It refuses
  to install on a mismatch, and refuses to install at all if the release
  ships no checksum manifest.
- **`ncc-orchestrator v2-bootstrap`** — as of v2.1.0, this verifies the
  `ncc-v2-stack-*` archive (or the api/ui binaries + frontend archive in
  the legacy fallback) against the release `checksums.txt` before
  extracting or installing, with the same hard-fail behavior.

### `--skip-checksum-verify` (use sparingly)

Both commands accept `--skip-checksum-verify` for air-gapped or
internally-mirrored installs where the release `checksums.txt` is not
reachable. When set, the command prints a clear warning that integrity
was **not** verified:

```text
warning: --skip-checksum-verify set; NOT verifying ncc-v2-stack-linux-amd64.tar.gz against release checksums.txt
```

Prefer mirroring `checksums.txt` alongside the artifacts and leaving
verification on. Only use the flag when you have already verified the
bytes out-of-band.

---

## Troubleshooting

### macOS: "killed: 9" right after launching

You stripped the quarantine bit but the binary still won't run on
Apple Silicon. Make sure you're using the `darwin-arm64` build (not
`darwin-amd64`); a Rosetta 2 mismatch usually surfaces as a SIGKILL.

```bash
file ncc-orchestrator
# should say: Mach-O 64-bit executable arm64
```

### macOS: notarization rejection

If you signed the binaries yourself and `xcrun notarytool submit` failed,
the most common cause is missing the `--options runtime` flag during
`codesign`. Re-sign with the hardened runtime and resubmit.

### Windows: SmartScreen still blocks after Unblock-File

Some enterprise SmartScreen policies require an EV (Extended Validation)
code-signing certificate before they allow new signatures to bypass the
warning. Either install your own CA's certificate as Trusted Publisher or
use the SmartScreen "More info → Run anyway" dialog.

### Windows: AV quarantines the binary

If your AV product quarantines `ncc-orchestrator.exe` immediately on
download, submit the file as a false positive (the embedded VERSIONINFO
metadata makes this fast for the AV vendor) and use a temporarily
allow-listed path until they update their definitions.

### Linux: SELinux / AppArmor blocks file write

If `ncc-api-server` fails with a permission error writing to
`outputfiles/`, check SELinux contexts (`ls -Z`) or AppArmor profiles.
The api-server only needs read access to `--config-path` and read+write
under `--output-dir`, `--log-dir`, and the token file path.

---

## Runtime security hardening (v2.1.0+)

The trust steps above cover the binary you run. These options cover how it
talks to Prism, SMTP, and webhook receivers at runtime, and who can change
state through the api-server.

For NIST CSF 2.0 and SP 800-218 (SSDF) mapping with evidence, the risk
register and the incident response plan, see [`docs/compliance/`](compliance/README.md).

### Prism TLS: prefer a CA bundle or pinning over `insecure-skip-verify`

`--insecure-skip-verify` accepts **any** certificate (including a
man-in-the-middle's). For self-signed or internal-CA Prism deployments, prefer:

- `--ca-bundle <file.pem>` — trust the internal CA. The server cert is verified
  against the system roots **plus** this bundle.
- `--pin-sha256 <fp[,fp...]>` — certificate pinning. The server cert is accepted
  only if its SHA-256 fingerprint matches one you supply (colons optional),
  independent of the system trust store. A MITM presenting a different cert is
  rejected.
- Import the internal CA into the operating system's trust store. Every
  outbound connection (Prism, email, webhooks, OIDC/SAML, and LDAP when no
  CA is pasted) then verifies against it; see
  [HTTPS and certificates → Trust your CA in the operating system](setup/HTTPS.md#trust-your-ca-in-the-operating-system).

Capture a fingerprint to pin with:

```bash
echo | openssl s_client -connect <prism>:9440 2>/dev/null \
  | openssl x509 -noout -fingerprint -sha256
```

### SMTP TLS verification is decoupled

`--smtp-insecure-skip-verify` controls SMTP STARTTLS verification independently
of the Prism `--insecure-skip-verify` flag, so a self-signed mail relay no
longer forces you to disable Prism certificate verification.

### Outbound webhook authenticity (HMAC)

Set `webhook-secret` (config/env only — `NCC_WEBHOOK_SECRET`, never a CLI flag)
to sign the webhook body with HMAC-SHA256. The orchestrator sends
`X-NCC-Signature: sha256=<hex>`; the receiver recomputes the HMAC over the raw
body with the shared secret and rejects mismatches.

### Notification dead-lettering

`--notification-deadletter-dir` persists any email/webhook/Slack payload that
fails to deliver after retries (channel, cluster, error, payload) as a
`0600` JSON file, so a transient outage does not silently lose an alert. Treat
that directory as sensitive — payloads can contain check details.

### systemd sandbox (Linux service)

Since LIN-02 (phase U5 of [UPGRADE_HELPER_PLAN.md](UPGRADE_HELPER_PLAN.md)) the
supervisor, API, UI, NCC runs, systemd schedules and log maintenance run as the
system user `ncc` (group `ncc`, no home, no login shell). `v2-install-service`
creates it with `useradd --system`; the update helper does the same when it
adopts an older install.

- Files: `bin/`, `frontend-dist/` and `helper/` stay root's and are mounted
  read-only for the service, so it cannot change the programs it runs. The
  install folder and `run/` are `root:ncc` with the sticky bit, so the service
  cannot rename or replace what root owns there (the update helper's
  `run/upgrade/` and the trusted-stack ledger `.ncc-trusted-stack.json`).
  Configuration, state, outputs, logs and TLS material belong to `ncc`; secrets
  stay owner-only (`0600`). Folders outside the install that the configuration
  names are not changed; the install prints a warning with the `chown` to run.
- Processes: `User=ncc`, `Group=ncc`, `CapabilityBoundingSet=` and
  `AmbientCapabilities=` empty (only `CAP_NET_BIND_SERVICE` when the saved API or
  UI port is below 1024), `NoNewPrivileges`, `RestrictSUIDSGID`, `LockPersonality`,
  `RestrictRealtime`, `RestrictNamespaces`, `SystemCallArchitectures=native`,
  `SystemCallFilter=@system-service`, `MemoryDenyWriteExecute`, `PrivateDevices`,
  `ProtectProc=invisible`, `RemoveIPC`, sockets limited to Unix, IPv4, IPv6 and
  netlink.
- Kernel: `ProtectKernelTunables`, `ProtectKernelModules`, `ProtectKernelLogs`,
  `ProtectControlGroups`, `ProtectClock`.
- File system: `ProtectSystem=strict` (everything read-only), `ProtectHome=read-only`
  and `PrivateTmp=yes`, with `ReadWritePaths=` for the install folder and the
  folders the configuration names when the unit is written (never a top-level
  folder or one under `/usr`, `/etc`, `/boot`, `/run` and the like), and
  `ReadOnlyPaths=` for the program folders. `PrivateTmp` is left out when the
  install or a configured folder is under `/tmp` or `/var/tmp`.

`systemd-analyze security ncc-orchestrator` gives 1.6 (systemd 257; it was 5.2
with the root service).

What needs root is done by root units that take no instructions from the
service other than request files they validate:

- the update helper (`ncc-orchestrator-upgrade.path`, `run/upgrade/`), as before;
- the service helper `ncc-orchestrator-ops.service`, started by
  `ncc-orchestrator-ops.path` when a file appears in `run/ops/req/`. It installs
  and removes schedule units (`ncc-sched-<task>`, units with our marker only),
  restarts the stack after a restore or a TLS change, and starts an upgrade,
  rollback or adoption (stage 1 of the update helper). A request is one JSON
  file of at most 16 KiB, opened without following links, owned by `ncc`, with
  a fixed schema (unknown fields are refused), a known operation, and names
  and paths checked against strict patterns (task names, `OnCalendar=`,
  absolute paths without quoting or `%` specifiers, the runner script
  `<install>/…/ncc-sched-<task>.sh`, pre-update backups in `<install>/backups`
  only). A package path (`--bundle`) is never taken from the service. The
  answer is written to `run/ops/res/`, which only root can write.
  `PUT /api/v1/schedule` with `apply=true` waits for the answer (up to 45 s)
  and returns its error.

A compromised service can therefore change configuration, reports and
schedules of its own install, but no longer the programs, other units, `/etc`
or anything root runs.

**Upgrades and rollback.** The update helper moves units of 2.3.x, 2.4.0-rc and
2.4.0 (root) to the `ncc` unit, gives the files to `ncc`, adds the service
helper, and moves a schedule from root's crontab to a systemd timer of `ncc`.
A rollback puts the units, the owners and root's crontab back exactly as they
were (the `ncc` user stays). A unit whose command or user was changed by hand
is kept as it is and reported. With `NCC_UPGRADE_ADOPT=0` run
`sudo ncc-orchestrator upgrade-adopt` or re-run `v2-install-service`.

**Staying root.** `v2-install-service --service-user root`, or for upgrades and
adoption the environment variable `NCC_SERVICE_USER=root` or the file
`/etc/ncc-orchestrator/service-user` containing `root`, keep the service as
root with the sandbox of 2.4.0 below. An install the `ncc` user cannot reach
(for example under `/root`) stays root and says why. A unit with `User=root`
stays root on upgrades.

Root mode (`--service-user root`) keeps the older sandbox: the process and kernel
settings above without the system call filter, `MemoryDenyWriteExecute`,
`PrivateDevices` and `ProtectProc`, capabilities such as `CAP_SYS_ADMIN`,
`CAP_SYS_MODULE`, `CAP_SYS_BOOT`, `CAP_SYS_TIME` and `CAP_NET_RAW` removed, and
`ProtectSystem=full` with `ReadWritePaths=` for the install folder,
`/etc/systemd/system` and the configured folders. This limits damage; it does
not contain a compromised service, which can still write files as root and
manage units.

**SELinux.** The service helper relabels the programs (`chcon -R -t bin_t` on `bin/`) when it
restarts the stack. An enforcing SELinux host has not been tested with the `ncc`
service: the self-heal fix-ups that run `chcon` or `systemctl` from the API fail
as `ncc` and are reported instead of applied.

If a setting breaks something on your host, override it with a drop-in, which
survives a reinstall. `226/NAMESPACE` in `systemctl status` means the host
cannot create the mount namespace the kernel settings need:

```ini
# sudo systemctl edit ncc-orchestrator     (same for ncc-log-maintenance, ncc-sched-<task>)
[Service]
ProtectKernelTunables=no
ProtectKernelModules=no
ProtectKernelLogs=no
ProtectControlGroups=no
ProtectClock=no
```

If you point an output, log or backup folder at a new place outside the install
after the unit was written, it stays read-only for the service until the unit is
written again (`sudo ncc-orchestrator upgrade-adopt` or `v2-install-service`) or
you allow it in the same drop-in: `ReadWritePaths=-/the/folder`; give the folder
to `ncc` too (`sudo chown -R ncc:ncc /the/folder`).

### api-server access control (RBAC + login)

The api-server supports three authorization levels, ordered
`viewer < operator < admin`:

| Role | May do | Denied |
| ---- | ------ | ------ |
| **viewer** | Read non-settings `GET` endpoints (runs, reports, artifacts, logs, health, metrics) and read the run schedule | `/api/v1/settings/*`, run trigger/cancel, any mutation |
| **operator** | Everything a viewer can, plus: trigger/cancel/preflight runs; **create/update/apply the run schedule** (`PUT /api/v1/schedule`); **list run config files** (`GET /api/v1/runs/configs` — not `/api/v1/settings/configs`); **send test notifications** (`POST /api/v1/settings/notifications/test`) and **read their delivery status** (`GET /api/v1/settings/notifications/status`); **read cluster topology** (`GET /api/v1/settings/clusters` and `GET /api/v1/settings/cluster-groups`) | Secret-bearing settings (config, users, SSO/LDAP, sessions, notifications config, backups, cluster-group **writes**), token rotation |
| **admin** | Everything | — |

The operator scope is deliberately limited to **operating** NCC (running it, scheduling it, verifying alerting, and seeing which clusters/groups exist to scope runs) without exposing or changing any secret. The carved-out operator endpoints either return no secrets (cluster topology is just names/membership; `/api/v1/runs/configs` is the same file list as Runs) or are run-adjacent actions; the test-notification path **redacts URLs** from delivery errors so a Slack/webhook secret can't leak to a non-admin (the full error is still logged server-side). In the UI, operators see Schedule, Status, Logs and Audit log besides the main pages; those call only viewer/operator endpoints. The secret-bearing pages (Clusters & config, Notifications, Access, Features, Health & repair, Updates & backups, Developer) stay admin-only.

A role can be presented four ways:

1. **Static admin token** (`NCC_API_TOKEN` or `NCC_API_STATIC_TOKEN`) — full admin. For automation/CI. Verified in memory (the on-disk `--token-file-path` copy is only for the UI proxy).
2. **Static viewer token** (`NCC_API_VIEWER_TOKEN`) — read-only. Hand to
   dashboards/scrapers. Must differ from the admin token.
3. **Interactive login** (browser) — a role-bearing, **stateless HS256 JWT**
   (`Authorization: Bearer` or HttpOnly `auth_token` cookie, `SameSite=Lax`,
   `Secure` when HTTPS is on) minted by local password accounts, SAML SSO, or
   LDAP/AD. Sign with a shared `NCC_JWT_SECRET` so every API replica can verify
   the same session without a local session file. Legacy HMAC `ncc_session`
   cookies remain valid when `--session-secret` / `NCC_JWT_SECRET` is shared.
   Kubernetes requires Secret key `jwt-secret`; the API will not start without
   it. Host/VM installs still generate an in-memory key (with a warning) if
   the env var is unset.
4. **Personal access token (PAT)** — a user-minted bearer credential that
   inherits the owner's role (see below).

`/api/v1/health` reports `rbac_enabled`, `login_enabled`, `local_login`, and
`saml_enabled`. Routes enforce a minimum role; insufficient roles get `403`.

#### Personal access tokens (PATs)

Interactive sessions live in an **httpOnly** cookie that a script can't read, so
to call the API from `curl`/Postman/CI a user previously needed the shared static
admin token. Instead, any signed-in user can mint their **own** personal access
tokens from the header user menu → **Personal access tokens**:

- A PAT is a bearer credential (prefixed `ncc_pat_`) presented as either
  `X-API-Token: <token>` or `Authorization: Bearer <token>`.
- It **inherits the creator's role** and can never exceed the privileges the
  owner held when minting it. For **local accounts the live role is re-resolved
  on every request**, so promoting/demoting the account, deleting it, or flagging
  it for a forced password change takes effect immediately (and a deleted or
  must-change account's PATs stop working). For directory (AD/SAML) owners the
  role and group snapshot captured at creation are used.
- Only a **SHA-256 hash** of the secret is stored — the plaintext is shown
  exactly **once**, at creation. Tokens carry a bounded expiry (7 days–1 year,
  default 90) or, by choosing **Never**, no expiry at all for long-lived
  automation credentials (a never-expiring token relies on explicit revocation —
  treat it as an admin/owner-managed risk). Each user is capped at 25 tokens, and
  every token records its last-used time.
- PAT auth is **exempt from CSRF** (it is a header credential, not a cookie),
  but the endpoints that *create/list/revoke* tokens from the browser are normal
  cookie-session mutations and so still require CSRF.
- Self-service: `GET/POST /api/v1/auth/tokens` and
  `DELETE /api/v1/auth/tokens/{id}` (aliases: `GET/POST /api/v1/users/me/pats` and
  `DELETE /api/v1/users/me/pats/{id}`) are reachable by **any** authenticated role
  (viewer included) and are scoped to the caller's **own** tokens. Admin-wide
  audit/revocation lives at `GET /api/v1/settings/tokens` and
  `DELETE /api/v1/settings/tokens/{id}` (Settings → Access → *Personal access
  tokens*), letting an admin list and revoke **any** user's token.
- Tokens persist inside `.ncc-api-users.json`, so they survive
  `v2-stop`/`v2-start` and are covered by backup/restore automatically.

Note that PATs are **independent of session revocation**: "sign out everywhere"
and admin force-sign-out invalidate *sessions* (via the token-generation bump)
but not PATs, which are explicit, individually revocable credentials. Revoke a
PAT directly (or delete the owning account) to kill it.

#### Cluster groups (membership-based access control)

On top of the role hierarchy, admins can segregate clusters into **cluster
groups** (Settings → Access → *Cluster groups*, or
`GET/PUT /api/v1/settings/cluster-groups`). Each group lists clusters plus
members, where membership is the union of:

- **local accounts** (by username),
- **identity-provider groups**: Active Directory groups (by CN or full DN,
  matched case-insensitively against the `memberOf` values captured in the
  user's session at login) and OIDC/SAML groups (by their exact session
  group-claim value), and
- **individual Active Directory users** (matched against the caller's canonical
  subject, i.e. their `sAMAccountName`; a UPN's local part is accepted too).

A group may also list **Prism Centrals** (URLs/addresses). Every cluster
registered under a listed PC is folded into the group automatically: the
api-server discovers the PC's clusters via the orchestrator's `discover-clusters`
(reusing the active run config's credentials — no extra secrets are stored), and
both the cluster **name and address** are granted so filtering matches whichever
identity the reports/runs use. Discovery results are cached and refreshed in the
background (≈10 min TTL), so newly-registered clusters become accessible without
an admin edit; admins can preview/refresh a PC's clusters via
`GET /api/v1/settings/pc-clusters?pc=<url>` (admin-only).

When assigning Active Directory principals, the UI offers **live directory
type-ahead**: as the admin types, it queries
`GET /api/v1/settings/ldap/search?q=<term>&type=group|user` (admin-only; binds
the configured service account) and returns matching groups (stored by full DN)
and users (stored by `sAMAccountName`). Enter an OIDC or SAML group's exact
claim value manually; the field also accepts manual AD entry when the directory
is unreachable.

A cluster may belong to multiple groups. The model is:

- **Admins and static-token callers are unrestricted** — they see, trigger, and
  act on every cluster.
- **Cluster groups are opt-in isolation.** A non-admin (viewer or operator) who
  is **not a member of any group** is **unrestricted**: it sees, and — subject to
  its role — acts on, every cluster. A plain viewer therefore gets read-only
  visibility into all clusters' alerts out of the box, with no group setup.
- **Membership scopes a caller down.** A non-admin who belongs to one or more
  groups is **confined to the union of those groups' clusters**. Run triggers are
  pinned to that set via `--clusters` (a member may narrow to a subset; a cluster
  outside their groups is dropped), report/dashboard data (`/api/v1/report/data`,
  the runs feed) is **filtered server-side** to the allowed clusters, and members
  cannot supply their own `--clusters` / `--cluster-file` to escape the scope.
  Scoping keys off **group membership**, not the resolved cluster count, so a
  member of a group that currently expands to zero clusters stays restricted (it
  does not silently become unrestricted). Assigning a user to a group therefore
  *restricts* them; leaving them ungrouped grants full visibility.
- **Raw multi-cluster artifacts are restricted to unrestricted callers.** The
  pre-rendered `index.html`, CSV/JSON exports, and NCC logs
  (`GET /api/v1/artifacts*`) embed every cluster and cannot be filtered after the
  fact, so a group-scoped member uses the filtered dashboard instead.

`GET /api/v1/auth/me` returns `cluster_access_unrestricted` and (when
restricted) `allowed_clusters`, so the UI can label the visible scope and hide
admin-only download buttons. Cluster groups live inside the user database
(`.ncc-api-users.json`), so they persist across `v2-stop`/`v2-start` and are
captured by backup/restore automatically.

**Concurrent runs across groups.** Different groups can run at the same time:
the run engine allows up to `--max-concurrent-runs` (default 4) orchestrator
processes at once and queues the rest. Because each group's run is pinned to its
own `--clusters` set, a run by group A and a run by group B proceed in parallel.
When their cluster sets **overlap**, the later run skips the clusters the earlier
run already claimed (tracked by a per-cluster in-flight owner map) and executes
only the remainder — a shared cluster is scanned **once**, never twice
simultaneously. Each run writes to an isolated per-run output directory and its
per-cluster results are merged latest-wins back into the canonical report on
completion, so each group continues to see only its own clusters' data through
the same server-side cluster-group filtering. This does not widen any
principal's visibility: skipped/shared clusters are still subject to each
caller's `allowed_clusters` when reading reports.

#### First-run admin bootstrap (zero-config)

When the api-server runs with a **writable user database** — `--users-db`
(or `$NCC_USERS_DB`), which defaults to `<root>/.ncc-api-users.json`
automatically when launched from inside a v2 stack — and that store is empty,
the server **provisions an initial `admin` account with a random password** on
first launch. The password is printed to the server log and also written to a
`0600` `.ncc-initial-admin-password` file next to the database:

```
==================================================================
 FIRST-RUN ADMIN CREATED
   username: admin
   password: 8s2Qd…(random)…Xv
   You MUST change this password on first login.
==================================================================
```

The bootstrap admin is flagged `must_change_password`: on first login the UI
forces a password change (and the API blocks every other action with
`403 NCC_API_PASSWORD_CHANGE_REQUIRED`) until `POST /api/v1/auth/change-password`
succeeds (new password ≥ 8 chars; current password + CSRF verified). Once
changed, the `.ncc-initial-admin-password` file is deleted. That admin can then
add more local users, assign roles, and configure SAML from the UI.

The **only** endpoint allowed through this forced-change block is a backup
restore (`POST /api/v1/settings/restore`): the first-login screen offers a
"Restore from backup…" button so a fresh deployment can recover an existing one
instead of setting a new password (the restored user database replaces the
bootstrap admin with the original account, `must_change_password=false`). The
exception is still gated by the admin role and CSRF, so a non-admin flagged
account cannot use it.

The database holds bcrypt password hashes, roles, the must-change flag, and the
runtime SAML config (including the SP private key). It can be persisted two ways:

- **`--users-db <path>`** — a local `0600` JSON file, written atomically. Used
  for file/dev/stack and `docker-compose` installs.
- **`--users-db-secret <name>`** (mutually exclusive with `--users-db`) — a
  **Kubernetes Secret**, read/created/patched by the api-server over the
  in-cluster API using its projected service-account token. The user-database
  JSON lives under the `users.json` key (override with `--users-db-secret-key`);
  the first-run admin password is written under `initial-admin-password` and
  removed once changed. The namespace defaults to the pod's own
  (`--users-db-secret-namespace` to override). This path uses a small built-in
  REST client — no `client-go`, so the static binary/image stays lean.

> **Encryption at rest — read this.** Kubernetes Secrets are only
> base64-encoded by default, **not encrypted**. For the Secret store to be
> "well encrypted," enable **etcd encryption-at-rest** on the cluster: an
> external **KMS v2** provider (recommended) or `secretbox`/`aescbc` via a
> kube-apiserver `EncryptionConfiguration`. See
> [`k8s/encryption-config.example.yaml`](../k8s/encryption-config.example.yaml).
> On managed clusters (EKS/GKE/AKS), enable the provider's KMS/envelope
> encryption for Secrets. After enabling, re-encrypt existing Secrets with
> `kubectl get secrets -A -o json | kubectl replace -f -`.

#### File-store envelope encryption (non-Kubernetes installs)

For **file-backed** installs (`--users-db`, the default outside Kubernetes) the
`0600` document is plaintext to anyone who can read the disk or a backup
archive — and it carries the most sensitive secrets the orchestrator holds: the
**SAML SP private key** and the **LDAP service-account bind password** (the
password hashes and PAT hashes are one-way, but the SP key and bind password are
not). To protect these at rest you can supply a **32-byte master key**; the
api-server then transparently wraps the whole document with **AES-256-GCM** on
save and unwraps it on load (a fresh random nonce per write, with the envelope
magic bound as additional-authenticated data):

- `NCC_MASTER_KEY` — the key as base64 (std/raw/url) or hex (takes precedence), or
- `--users-db-key-file <path>` / `NCC_MASTER_KEY_FILE` — a file holding the key.

Generate one with `openssl rand -base64 32`. **Keep the key off the protected
disk and out of the backup** (a tmpfs, a secret mount, or a value fetched from a
KMS/Vault at boot) so the key and the ciphertext are not co-located — otherwise
the encryption adds little over the existing `0600` permissions. With no key
configured the store stays plaintext (unchanged, fully backward compatible), and
enabling a key **cannot lock you out**: a legacy plaintext store is read as-is
and upgraded to ciphertext on the next write. The wrapper is transparent to
backup/restore — the archive simply carries the encrypted document, and a
restored stack needs the same key to read it.

The api-server is granted **least-privilege RBAC**
([`k8s/rbac.yaml`](../k8s/rbac.yaml)): `create` at the namespace scope (which
Kubernetes cannot restrict by name) plus `get`/`update`/`patch` limited to the
single `ncc-v2-users` Secret via `resourceNames`. It cannot read other Secrets.

The bundled deployments enable this by default. `docker-compose.yml` and
`build/docker/Dockerfile.api` use the file store on the persistent auth volume
(`/app/data/auth/.ncc-api-users.json`); `k8s/api-deployment.yaml` uses the
Kubernetes Secret store (`--users-db-secret ncc-v2-users`). Retrieve the
first-run password:

```bash
# docker compose (file store): from the logs
docker compose logs ncc-api-server | grep -A4 "FIRST-RUN ADMIN"

# Kubernetes (Secret store): from the Secret (or the pod logs)
kubectl -n ncc-orchestrator-v2 get secret ncc-v2-users \
  -o jsonpath='{.data.initial-admin-password}' | base64 -d
kubectl -n ncc-orchestrator-v2 logs deploy/ncc-v2-api | grep -A4 "FIRST-RUN ADMIN"
```

#### Windows file permissions

File modes such as `0600` do nothing on Windows, and folders under
`C:\ProgramData` let every local user read files and add new ones. `v2-start`
and `v2-supervise` therefore set NTFS permissions before the stack runs:

| Path | Ordinary users |
| ---- | -------------- |
| `.ncc-*` state files (API token, user database, initial admin password, start settings), `config*.yaml` and its copies, `*.env`, `secrets*`, the files named by `--config-path`, `--token-file`, `--users-db`, `secrets-file`, `--api-session-secret-file`, `NCC_MASTER_KEY_FILE` and `NCC_BACKUP_KEY_FILE` | no access |
| `backups\`, `tls\`, `configs\`, `config\`, `auth\`, `secrets\`, `logs\` | no access, new files included |
| `bin\`, `frontend-dist\`, `run\` and product binaries in the install folder | read and run only |

- Full control goes to SYSTEM, Administrators and the account that runs the
  stack. Access you gave to a specific user, service account or group stays;
  only broad groups (Everyone, Authenticated Users, Users, Guests, INTERACTIVE,
  NETWORK, Domain Users and the like) and CREATOR OWNER entries are removed. To
  run the stack later under another account that is not an administrator, grant
  that account access first.
- Nothing is changed when no broad group has access. Rewritten files keep their
  permissions. A failure, or a volume without permissions (FAT32, exFAT), is one
  warning and never stops the start.
- The install folder itself, `outputfiles\`, the NCC log folder and TLS keys
  outside the install folder are not changed. A start and the `secrets-perms`
  doctor check warn when the folder or such a key is open. To close the folder:

```powershell
icacls "C:\NCC" /inheritance:d
icacls "C:\NCC" /remove:g *S-1-1-0 *S-1-5-11 *S-1-5-32-545
```

Check with `ncc-orchestrator doctor --only-checks secrets-perms`; add `--fix` to
repair.

CI (`test-windows`) runs these permission tests under three identities: the
runner's standard `go test`, an elevated administrator (asserted with
`scripts/ci/assert-elevated.ps1`; includes taking over files owned by another
account), and SYSTEM through a one-shot scheduled task
(`scripts/ci/windows-acl-tests.ps1`), where `doctor --fix` on an installer-layout
folder must leave SYSTEM and Administrators with full control and Users with
read-only access. `NCC_TEST_EXPECT_ELEVATED=1` / `NCC_TEST_EXPECT_SYSTEM=1` make
a missing token fail those tests instead of skipping them. Someone who could write to the folder before the first start may have
left files of their own, so install into a new folder.

#### Restored program files (SEC-07)

Pre-update rollback points also hold the program files (`bin/ncc-*` and
`frontend-dist/`). A restore writes them back, and they then run as the
service account, so a crafted archive would be a way from "can restore a
backup" (an admin, or anyone holding the backup key) to code execution on the
host. To close that, the install dir keeps `.ncc-trusted-stack.json`: the
SHA-256 of every stack file set this host has installed or run, recorded when
the stack or supervisor starts, after a supervised upgrade, and on every
`v2-backup` (so rollback points are always covered). It keeps the newest 20
sets, is written `0600`, is never included in a backup and is never taken
from one.

On restore the stack is put back only when the program files on disk
afterwards would be exactly **one recorded set**, or exactly the files
installed now. A backup that mixes files of versions that each ran here (an
old API server with a newer UI) is refused, and so is part of a version unless
the installed binaries complete that same set. A restore replaces
`frontend-dist/` as a whole, so no installed asset stays; installed binaries
the backup does not hold do stay, so they count. Other spellings of a program
file's path (case, trailing dot, 8.3 name) count as program files. Otherwise
no program file is restored: the data is restored, the installed version keeps
running, and the output says so (`stack restored: no (program files not
trusted)`, then `reason: unknown version`, `mixed versions` or `incomplete
version`; the UI adds a note). `--verify-only` applies the same rule and
reports it as **Program files**. Trusting sets the host already ran adds no
code it was not running. An operator with a shell on the server can
override with `v2-restore --trust-stack`; the API never passes that flag.

#### Files a restore never takes (SEC-19)

A backup holds data and, for rollback points, the program files above. These
are never taken from an archive, whatever it holds (they are skipped with a
reason, and `--verify-only` lists them as **Protected files**): anything under
`run/`, `tls/` or `backups/`, anything else in `bin/`, scripts, executables and
libraries, and certificates and private keys (except `.ncc-api-*`). Links and special files are
refused, and a file cannot replace a folder. Restored data is never executable.
`--trust-stack` does not change this.

Before putting back a failed in-app update, the supervisor checks that its
saved copy (`run/upgrade-rollback/`) is what it saved, or exactly one recorded
set; otherwise the update ends as failed and the installed files stay. A restore
over an existing install keeps this server's listener, origin, backend and HTTPS
settings, even empty ones. Scheduler log paths and `log-file` may not name a
script or program, and scheduler log paths may not hold control characters.

#### Backup archive encryption

A backup is a **secrets bundle** — it bundles the API token, bcrypt/PAT hashes,
the SAML SP key, the LDAP bind password, and usually a `config.yaml` with a
plaintext Prism password. The on-disk archive is `0600`, but once it is
downloaded or copied off the host those secrets are plaintext. `v2-backup
--encrypt` seals the finished archive with **AES-256-GCM** and `v2-restore`
transparently detects and decrypts it (an unencrypted archive restores
unchanged). Verify-after-create runs on the plaintext first; only then is the
file sealed. The envelope header (magic + mode + per-archive salt) is bound as
GCM additional-authenticated data, so a wrong key/passphrase or any tampering
**fails closed** instead of restoring garbage.

Key material is **independent of the user-store master key** (`NCC_MASTER_KEY`),
so the two concerns stay separate. Two sources are supported (precedence in
order):

- **Passphrase** — `--passphrase` or `NCC_BACKUP_PASSPHRASE` (scrypt-derived,
  `N=2^15`, with a fresh random salt stored in the envelope). Best for ad-hoc,
  human-driven backups. There is **no recovery for a lost passphrase** — a typo
  yields an archive nobody can ever decrypt, so the web UI requires a
  confirmation field and a minimum length.
- **Raw 32-byte key** — `--key-file` / `NCC_BACKUP_KEY_FILE` (a file holding the
  key, base64 or hex), or inline `NCC_BACKUP_KEY`. Best for **automated**
  backups where no human is present to type a passphrase. Generate one with
  `openssl rand -base64 32` and keep it off the protected disk/backup.

The web UI wires this end to end (*System → Updates & backups → Backups*):
**Download backup** and **Create snapshot** take an optional passphrase (encrypted
output saves as `…tar.gz.enc`), and **Restore** prompts for the passphrase when
the archive is encrypted. Passphrases never touch argv or the URL — the UI sends
them in the request body (or the `X-NCC-Backup-Passphrase` header for downloads),
and the api-server hands them to the orchestrator child via
`NCC_BACKUP_PASSPHRASE` in the environment.

**Automated rollback points are sealed too.** When a backup key is configured in
the api-server's environment (`NCC_BACKUP_KEY_FILE`, `NCC_BACKUP_KEY`, or
`NCC_BACKUP_PASSPHRASE`), the in-app updater's pre-update snapshot is written
encrypted (`pre-update-<stamp>.tar.gz.enc`). The auto-rollback restore reads the
same environment key, so recovery stays transparent — but the rollback secrets
bundle is no longer left plaintext on disk.

**Policy (`NCC_BACKUP_ENCRYPTION`, default `required`).** The server refuses to
write a plaintext backup: a manual snapshot needs a per-request passphrase or a
server key, a download needs a passphrase (a server key would be useless to the
recipient), and scheduled and pre-update backups need the server key. Without
one the request fails with `412 NCC_BACKUP_ENCRYPTION_REQUIRED` and nothing is
written. After creating an archive the server checks the AES-GCM envelope and
deletes the file if it is not sealed, and the audit entry records the real
result and the key source (`request_passphrase` or `server_key`), never key
material. Set `NCC_BACKUP_ENCRYPTION=optional` only if plaintext archives are
acceptable; each one is then audited as `encrypted: false`. On Kubernetes add the
optional `backup-key` entry to the credentials Secret.

**Retiring old plaintext backups.** Archives made before this policy are not
protected by it. List `<install>/backups/*.tar.gz` (the ones without `.enc`) and
any copies taken off the host. For each one you still need: verify it
(`POST /api/v1/settings/backups/verify`), take a fresh encrypted snapshot, copy
that off the host, then delete the plaintext archives and their copies. Treat
secrets in a plaintext archive that left the host as exposed and rotate them
(API token, LDAP bind password, SAML SP key, Prism password). Keep a copy of the
backup key outside the host: an encrypted backup cannot be restored without it.
To rotate the key, set the new one, take a new snapshot, and keep the old key
until the old archives age out.

Server-side snapshots also honor an optional **retention cap**: set
`NCC_BACKUPS_RETAIN=<N>` to keep at most the N newest **manual** snapshots
(`manual-*`), pruning older ones after each create. Pre-update rollback points
are **never** pruned by this cap. Unset/`0` keeps all snapshots (the default).

#### Local password accounts

Admins manage accounts at runtime from **Settings → Access** (or the API):

- `GET /api/v1/settings/users` — list accounts (no hashes)
- `POST /api/v1/settings/users` — create `{username,password,role}` (the new
  account must change its password on first login by default)
- `PUT /api/v1/settings/users/<name>` — change role and/or reset password
- `DELETE /api/v1/settings/users/<name>` — remove an account

The last remaining admin cannot be demoted or deleted
(`409 NCC_API_LAST_ADMIN`). In addition, the built-in `admin` account is
reserved: its role is hardcoded to `admin` and can never be changed, and the
account can never be deleted (`409 NCC_API_RESERVED_ADMIN`), regardless of how
many other admins exist. A hand-edited store/Secret that demotes `admin` is
coerced back to `admin` on load. `POST /api/v1/auth/login` `{username,password}`
verifies the bcrypt hash and sets the session cookie; `POST /api/v1/auth/logout`
clears it; `GET /api/v1/auth/me` reports the caller's role and must-change state.

For automated/provisioned installs you can pre-seed accounts with a read-only
YAML file (`--users-file` / `$NCC_USERS_FILE`); it is imported **once** into the
database when the store is empty (and then ignored), bypassing the random-admin
bootstrap. Generate hashes with `ncc-api-server --hash-password`.

#### Password recovery

There are two recovery paths, depending on who is locked out.

**Lost admin (or any) password — offline CLI reset.** With host/cluster access
to the user store you can reset any local account without logging in. Use the
orchestrator wrapper (it locates the api binary and the stack's user store):

```bash
# Reset the built-in admin (defaults to --user admin)
ncc-orchestrator v2-reset-password

# Reset a specific user
ncc-orchestrator v2-reset-password --user alice

# Against a Kubernetes Secret store instead of a file
ncc-orchestrator v2-reset-password --user admin --users-db-secret ncc-v2-users
```

or call the api-server directly with the same store flags the server uses:

```bash
ncc-api-server --reset-admin --users-db /path/to/.ncc-api-users.json
ncc-api-server --reset-password alice --users-db-secret ncc-v2-users
```

The reset writes a **new random temporary password** to the store (printed to
the console), flags the account `must_change_password`, and **bumps the token
generation so every existing session for that account is invalidated**. If the
built-in `admin` was wiped from the store it is **recreated**. Because a running
api-server caches accounts in memory, **restart it** (`v2-stop` then `v2-start`,
or restart the pod) for the new password to take effect; the user then logs in
with the temporary password and is forced to change it.

**A user forgot their password — self-service request queue (no email).** The
login page has a **"Forgot password?"** link. Submitting a username calls the
public `POST /api/v1/auth/forgot-password`, which **always returns a generic
200** (it never reveals whether the account exists — no enumeration) and records
a request **only** for an existing local account. Admins see pending requests in
**Settings → Access → Password reset requests** (`GET /api/v1/settings/password-resets`),
verify each one out-of-band, and either **Reset password** (sharing the
temporary password securely — this clears the request automatically) or
**Dismiss** it (`DELETE /api/v1/settings/password-resets/<name>`). The queue is
persisted in the user store and is rate-limited via the global limiter; no admin
emails are stored, so the queue + the `auth.forgot_password` audit line are the
notification surface.

**The admin is locked out.** By default a forgot-password request for the
built-in `admin` is queued like any other (another admin can act on it) and
changes nothing; a locked-out sole admin recovers on the host with
`ncc-orchestrator v2-reset-password --user admin` (or
`ncc-api-server --reset-admin`).

**Optional: self-service via the same link (`--allow-admin-self-reset`, off by
default).** With the flag (or `NCC_ALLOW_ADMIN_SELF_RESET=true`), the server
instead self-resets the admin exactly like first-run setup: it generates a
**new random password**,
forces a change at next login, and **invalidates all existing admin sessions**
(token-generation bump). The new password is written only to the sibling
**`.ncc-initial-admin-password`** file (or the Kubernetes Secret's
`initial-admin-password` key); the server log records that a reset happened and
where to read the password, but never the password itself, since logs are often
forwarded to shared aggregators. It is **never returned over the network** (the HTTP response only confirms a reset was
generated and tells the operator where to look). Recovery therefore still
requires host/log access, the same trust boundary as the first-run bootstrap
password and the offline `v2-reset-password --user admin` command. The trade-off
is that an unauthenticated caller who can reach the login page can force-rotate
the admin password (a nuisance/DoS that repeatedly invalidates the real admin's
sessions) but **cannot learn the new password or take over the account**; every
attempt is recorded with `admin_self_reset` in the `auth.forgot_password` audit
line. A dedicated **per-IP cooldown (60s)** rejects rapid repeats with
`429 NCC_API_RATE_LIMITED` on top of the global rate limiter. That nuisance is
why the path is off by default: enable it only where the login page is not
reachable by untrusted clients, and front such deployments with network
controls to blunt rotation from many source IPs.

An authenticated admin can produce the same outcome from **Settings → Access →
Reset password** on the `admin` row: the dialog offers **Generate & reset**
(`PUT /api/v1/settings/users/admin` with `{"generate_password": true}`), which
generates a random password, forces a change, invalidates admin sessions, and
writes the bootstrap file — additionally returning the new password **once** in
the response so the acting admin can share it securely (this path is authorized
and CSRF-protected, unlike the anonymous login-screen route which never returns
the password).

#### Password policy (NIST SP 800-63B)

Local passwords are a single authentication factor, so the api-server applies
SP 800-63B rev. 4 whenever one is set (account creation, admin reset,
self-service change):

- at least **15 characters**, up to bcrypt's 72-byte limit; spaces and any
  printable characters allowed, no composition rules;
- rejected when the password contains the username, is one short pattern
  repeated or a sequence (`aaaa…`, `123456…`), or is made only of common or
  product words (`password`, `admin`, `nutanix`, …) with digits around them;
- no forced periodic rotation. Existing shorter passwords keep working until
  the next change; an admin can force a reset per user.

For multi-factor sign-in, use OIDC or SAML SSO with an identity provider that
enforces MFA.

#### Brute-force lockout and session revocation

Login attempts are protected at two layers. The global per-IP rate limiter
throttles bursts, and a **per-account lockout** (`--login-lockout-threshold`,
default 5 within `--login-lockout-window` 15m) temporarily locks an account for
`--login-lockout-duration` (15m), returning `429 NCC_API_ACCOUNT_LOCKED` with a
`Retry-After` header. Both 429s (lockout and rate limit) also carry
`retry_after_seconds` in the JSON body; the sign-in page uses it to count down
and re-enable the Sign in button. The lockout response has the same shape and
wording for existing and unknown usernames, and never reports attempts left.
Because it keys on the username rather than the IP, it
stops an attacker who rotates source IPs while grinding one account — something
the IP limiter alone cannot. A successful login or any password reset clears the
lockout; set the threshold to `0` to disable. The built-in `admin` is not
exempt (so it is also protected), and remains recoverable via the
offline `v2-reset-password` command (or, when enabled, the forgot-password
self-reset) if locked.

Every session is an HMAC token stamped with the account's **token generation**;
bumping that generation invalidates all outstanding sessions for the user at
once. Users can self-serve this with **Sign out everywhere**
(`POST /api/v1/auth/logout-all`), and admins can force it for any account from
Settings → Access (`PUT /api/v1/settings/users/<name>` with
`{"revoke_sessions": true}`) — useful for incident response without rotating the
user's password.

#### SAML SSO

Step-by-step setup for every sign-in method, with Entra ID, Okta, Google,
Keycloak and ADFS: [`setup/SIGN_IN.md`](setup/SIGN_IN.md).

SAML can be configured two ways:

1. **Startup flags** (read-only at runtime): `--saml-root-url`,
   `--saml-idp-metadata` (URL or file), `--saml-cert`, `--saml-key`.
2. **Runtime, in the UI** (Settings → Access, or `GET/PUT /api/v1/settings/sso`):
   paste/point at the IdP metadata and role mapping; the config is persisted in
   the user database and the SP is **hot-reloaded without a restart**. The SP
   signing keypair is **generated on the server** the first time SAML is enabled
   — the private key never leaves the server and is never uploaded through the
   browser. Hand your IdP the SP metadata URL shown in the UI
   (`<root>/saml/metadata`).

Either way the server exposes `/saml/metadata` and `/saml/acs`; `/saml/login`
starts the SP-initiated flow. Map IdP group/role attribute values to local roles
with the role attribute + role map (e.g. `ncc-admins=admin,ncc-ops=operator`);
unmatched users fall back to the default role (`viewer`). **Sign-in button
name** (`button_label`, or `--saml-button-label` with startup flags) names the
identity provider on the login page as "Sign in with …", like OIDC's; left
empty, the button says "Sign in with SAML" (or "single sign-on" when it is the
only one). A SAML user whose
name matches a local account is refused (audited as `auth.saml.login` with
reason `username_conflict`), so an IdP identity can never take over a local
account's name or the role its personal access tokens re-resolve to.

**Same-origin SP endpoints.** The SP endpoints must live on the same origin the
SPA runs on so the post-login session cookie lands on the right host, so
`ncc-ui-server` proxies `/saml/*` straight through to the api-server. Set the
SAML **root URL to the browser-facing UI origin** (e.g. `https://ncc.example.com`
or `https://<host>:8080`). Because the IdP returns its assertion as a top-level
**cross-site POST** to `/saml/acs`, the SP's request-tracking cookie is issued
`SameSite=None; Secure` (which requires HTTPS — see *UI TLS / HTTPS* below) and
`/saml/*` is exempt from the api-server's CORS origin allowlist (the signed
assertion plus the relay-state cookie are the security boundary there). SAML
therefore requires the UI to be served over TLS at the external root URL — which
is the default (self-signed HTTPS).

#### OpenID Connect (OIDC) SSO

OIDC sign-in works with any standards-compliant provider (Microsoft Entra ID,
Okta, Google Workspace, Keycloak, Auth0, Ping, ADFS 2019+). Configure it in
**Settings → Access → Sign-in → External authentication → OpenID Connect**, or
with `GET/PUT /api/v1/settings/oidc`. The config is stored in the user database
(encrypted with the master key when one is set, and included in encrypted
backups); every API replica picks up changes on the next sign-in.

| Field | Notes |
| --- | --- |
| Issuer URL | Must be `https` (plain `http` only for `localhost`). **Test discovery** checks it without saving. |
| Client ID / secret | From the app registration. The secret is write-only; leave it blank to keep the stored one, or for a public client (PKCE only) if the provider allows it. |
| Dashboard URL | The browser-facing address; the redirect URI is `<dashboard URL>/api/v1/auth/oidc/callback`. Register exactly that with the provider. |
| Groups claim / role mapping | `group=role` pairs, e.g. `ncc-admins=admin,ncc-ops=operator`. Groups are also used for cluster-group membership. |
| Role when no group matches | `viewer` by default; `none` refuses users outside the mapped groups (least privilege). |
| Sign-in button name | Shown as "Sign in with …" on the login page. |

**Provider notes.**

- **Microsoft Entra ID:** issuer `https://login.microsoftonline.com/<tenant-id>/v2.0`.
  Register a *Web* platform redirect URI, create a client secret, and under
  *Token configuration* add the **groups** claim. Entra sends group **object
  IDs**, so map those (`<object-id>=admin`). Conditional Access and MFA apply
  as usual.
- **Okta:** issuer `https://<org>.okta.com` (or a custom authorization server).
  Add a *Groups claim* to the ID token (filter e.g. *Starts with* `ncc-`).
- **Google Workspace:** issuer `https://accounts.google.com`. Google does not
  send groups, so set a default role (or `none` plus local/LDAP for admins).
- **Keycloak:** issuer `https://<host>/realms/<realm>`; add a *Group
  Membership* mapper with claim name `groups` (turn off *Full group path* for
  plain names).

**How it is secured.** Authorization-code flow with **PKCE (S256)** always,
plus `state` and `nonce`; those three travel in a 10-minute, single-use,
HMAC-signed `HttpOnly; SameSite=Lax` cookie, so no server-side session store is
needed. The ID token's signature (provider JWKS), issuer, audience, expiry and
nonce are verified; the provider's tokens are then discarded and the user gets
the same signed, role-bearing session as any other sign-in (session TTL,
revocation and audit apply). Sign-ins and failures are audited as
`auth.oidc.login` with a reason code; a user is refused when their username
matches a local account (so a directory identity can never act as a local one)
or, with default role `none`, when no group matches. Because the provider
enforces its own policies, **OIDC with an MFA-enforcing provider is the way to
get multi-factor sign-in.**

For local testing without a real provider, `go run ./tools/fakeoidc` starts a
throwaway IdP on `http://127.0.0.1:9800` with three test users.

#### LDAP / Active Directory

Users can sign in on the normal username/password login form with their AD/LDAP
credentials. Login is **local-first, then AD fallback**: the built-in `admin`
and any break-glass local accounts always work even if the directory is down or
misconfigured. AD users get a normal role session but no local password
(self-service password change is not offered for them).

Authentication uses a **service-account bind + search + rebind**: the server
binds the read-only service account, searches `base_dn` with the user filter
(default `(&(objectClass=user)(|(sAMAccountName=%s)(userPrincipalName=%s)))`, so
users can sign in with either `jdoe` or `jdoe@corp.example.com`), then re-binds as the found
user DN to verify the password. An empty password is rejected up front so an
LDAP anonymous bind can never be mistaken for a successful login, and the login
name is escaped into the search filter. If the directory's name for the user
(the **username attribute**, `sAMAccountName` by default) matches a local
account, the sign-in is refused with the generic "invalid username or
password" and audited as `auth.login` with error `username_conflict`: a
directory identity can never act as a local account, nor mint tokens that
re-resolve to the local account's role.

**Several domains.** Several URLs within one directory are failover servers
for the same directory, not a routing table. For child domains of one forest,
one directory pointing at a Global Catalog (port 3269 for LDAPS) with the
forest-root base DN and the username attribute set to `userPrincipalName`
keeps names unique across domains. A search that matches more than one entry
is refused ("matched N entries"), never resolved by picking one.

For separate forests, or domains with their own controllers, add **directory
profiles**: further directories, each with its own URLs, base DN, service
account, CA and role map, that claim UPN suffixes (`emea.corp.example.com`)
and NetBIOS domains (`EMEA`). The top-level config is the default profile; a
config saved before profiles existed is exactly that, and needs no migration.
The rules:

- **A name with a domain is routed to one directory.** `user@suffix` goes
  to the profile claiming the suffix, `NETBIOS\user` to the profile claiming
  the NetBIOS domain (with `user` as the search name), and an unclaimed
  domain to the default profile unchanged. No other directory is asked.
- **A short name is looked up in order, and the first directory that has
  the user decides.** The order is the default profile, then the profiles as
  listed. The router moves on only when a directory's search finds no such
  user. Once a directory finds the user, its bind result is final: a wrong
  password, or a locked or disabled account (AD rejects those binds as
  invalid credentials), fails the sign-in without trying later directories.
  An operational error (unreachable server, failed service-account bind, a
  search matching several entries) also stops the sequence. So a password is
  sent to at most one directory that holds an account of that name, failed
  attempts can't be multiplied into lockouts across forests, and an outage
  never redirects a forest's users to another forest. The cost: the service
  account of each earlier directory sees the searched short name (never the
  password) before a later directory is reached. A user whose short name
  also exists in an earlier directory signs in with the UPN or `NETBIOS\user`.
  The login throttle counts one failure per attempt, whichever directory
  answered.
- **Claims are exclusive.** A suffix or NetBIOS domain can belong to one
  profile only (checked on save and on load), and profile names are unique.
- **Canonical names are unique across directories.** A named profile's user
  is stored under their `userPrincipalName`, lowercased, and that UPN must end
  in a suffix the same profile claims; a user without a UPN or under an
  unclaimed suffix is refused (`upn_missing`, `upn_suffix_unclaimed`). A
  default-profile user keeps the username attribute's value, as before, but is
  refused (`directory_conflict`) when that value ends in a suffix another
  profile claims. So a name ending in `@suffix` can only come from the profile
  that owns the suffix, and a name without `@` only from the default profile.
- These refusals are handled like `username_conflict`: the user sees the
  generic "invalid username or password", and `auth.login` is audited with the
  code. Local-first sign-in and the local-account name check are unchanged.
- **Cluster groups.** A cluster-group user entry `jdoe@<suffix>` normally also
  matches the short name `jdoe`; that leniency is off for suffixes claimed by
  named profiles, so the default forest's `jdoe` never inherits the access of
  another forest's `jdoe@emea…`. Group CNs are not forest-qualified: use full
  group DNs in cluster groups when several forests are configured.
- **Secrets.** Each profile's bind password and CA certificate are write-only
  like the default's (never returned; omitted on PUT keeps the stored value;
  a renamed profile names its old name in `previous_name`). They live in the
  same user store, so the store's envelope encryption covers them.

Profiles are runtime-only: the `--ldap-*` startup flags configure the default
profile, and flag-managed LDAP stays read-only. Federating forests through an
OIDC or SAML identity provider is still an alternative.
Details: [`setup/SIGN_IN.md`](setup/SIGN_IN.md#several-domains-or-forests).

Configure it two ways:

1. **Startup flags** (read-only at runtime): `--ldap-url` (comma-separated for
   failover), `--ldap-base-dn`, `--ldap-bind-dn`, `--ldap-bind-password`,
   `--ldap-user-filter`, `--ldap-username-attribute`, `--ldap-group-attribute`,
   `--ldap-role-map`, `--ldap-default-role`, `--ldap-start-tls`,
   `--ldap-ca-file`, `--ldap-insecure-skip-verify`.
2. **Runtime, in the UI** (Settings → Access, or `GET/PUT /api/v1/settings/ldap`):
   the config is persisted in the user database and hot-reloaded without a
   restart. A **Test connection** button (`POST /api/v1/settings/ldap/test`)
   authenticates a sample user to verify connectivity and role mapping before
   saving.

Map AD groups to local roles by group DN or CN, one per line (or
semicolon-separated):
`CN=NCC-Admins,OU=Groups,DC=corp,DC=example,DC=com=admin`. Matching is
case-insensitive and the highest matching role wins; unmatched users fall back
to the default role (`viewer`). Prefer `ldaps://` (or StartTLS); the bind
password is a secret stored only in the `0600` user-store file or the Kubernetes
Secret (encrypted at rest) and is **never returned** by the API. `InsecureSkipVerify`
is supported but discouraged.

#### Session cookies and CSRF

Browser sessions use an **httpOnly, `SameSite=Strict`** cookie (`ncc_session`).
Mutating requests authenticated by cookie must echo a double-submit CSRF token:
the readable `ncc_csrf` cookie value in the `X-CSRF-Token` header (the UI does
this automatically). Static-token automation sends no cookie and is exempt.

The `Secure` attribute is set **automatically when the UI is served over HTTPS**
(the default — see *UI TLS / HTTPS* below) so the cookie is only sent over TLS.
When the UI is run over plain HTTP (`--ui-insecure-http`), the cookie is issued
without `Secure` so browsers will still store it on a non-localhost host. Two
flags let you force the behaviour on the api-server: `--cookie-secure` always
marks cookies `Secure`, and `--cookie-insecure` never does (`v2-start` wires the
right one based on whether UI TLS is active).

When local accounts, SAML, or LDAP/AD are configured, `auth-mode` is
auto-upgraded to `hybrid` so static tokens (automation) and cookie sessions
(browsers) both work.
The `ncc-ui-server` detects login is enabled (via health) and stops injecting
the shared admin token for browser traffic, forwarding each user's own session
cookie instead — preventing privilege escalation. Override with the ui-server's
`--login-mode {auto|on|off}`.

For unauthenticated Prometheus scraping of `/metrics` on a private network, use
the api-server's `--metrics-public` flag instead of sharing a token.

#### UI TLS / HTTPS

The browser-facing `ncc-ui-server` serves **HTTPS by default**. When no
certificate is supplied, `v2-start` generates a **self-signed** certificate
(ECDSA P-256, SANs for the listen host plus `localhost`/loopback; stored under
`<install-dir>/tls/`) and binds TLS automatically. Plain-HTTP requests to the
same port are **308-redirected to HTTPS** (a first-byte peek demultiplexes TLS
from HTTP on one port), so there is no separate HTTP listener to leak cookies.

- **Opt out:** `--ui-insecure-http` serves plain HTTP instead (only for a
  trusted loopback or a TLS-terminating proxy in front). The choice is persisted
  in `.ncc-v2-start.json` so restarts keep it.
- **Bring your own certificate / generate one from the UI:** Settings → Access →
  *HTTPS / TLS* (admin-only) manages the browser-facing certificate via
  `/api/v1/settings/tls`:
  - `POST /api/v1/settings/tls/generate` mints (or renews) a self-signed cert for
    the request host and restarts the stack — one click for an internal,
    IP-addressed host with no CA.
  - `PUT /api/v1/settings/tls` installs your own PEM **certificate + private
    key** (e.g. from an internal PKI or a publicly-trusted CA), restarts the
    stack to bind TLS, and marks session cookies `Secure`. The private key is
    stored `0600` on the server and never returned.
  - `DELETE /api/v1/settings/tls` removes the certificate and reverts to the
    default behaviour.
- Enabling HTTPS marks session cookies `Secure` and is what makes the
  `SameSite=None` SAML SP cookie valid, so **SSO works out of the box** on the
  default self-signed HTTPS. The installed certificate's metadata (subject,
  issuer, validity, SANs) is recorded in the user database so the UI can show
  what is installed without re-parsing the PEM; restore preserves host-specific
  TLS paths (see backup/restore).

**Kubernetes:** UI pods serve HTTPS from `/data/tls` (self-signed on first
start, same files as Linux `v2-start`). `GET /api/v1/settings/tls` returns
`managed_by=stack` with `mutation_supported=true`; generate/upload/revert
write those files and UI pods hot-reload. API pods pass `--cookie-secure`
so the `auth_token` cookie is stored on `https` origins. Optional Ingress
should passthrough (or use an HTTPS backend) so the browser sees that UI
certificate.

---

## Blocked dashboard versions

A release found to carry a known vulnerability can be refused by the API. A
dashboard that declares a blocked version (header `X-NCC-UI-Version`, and the UI
server's `X-NCC-UI-Server-Version`) gets HTTP 403 with error code
`NCC_API_UI_VERSION_BLOCKED`, the advisory ids, the severity and the version that
fixes it, and the dashboard shows an error screen with the same details. The
shipped list comes from scanning every tagged release (see
[`audit/release-scan.md`](audit/release-scan.md)); administrators can add entries
and decide whether dashboards that declare no version (every build before 2.4.0)
are refused, under System, Updates & backups, Blocked versions or
`PUT /api/v1/settings/ui-versions`. Every refusal is audited as `ui.blocked`.

Only our own tools are version-checked: the dashboard (`ncc-ui`) and
`ncc-mcp-server`. A custom dashboard or a third-party integration is never refused
for its version. A custom client should send `X-NCC-Client: <name>`; the API then
records it as `client_kind: custom` with that name instead of treating it as our
dashboard. Every non-dashboard client is watched: ten refusals (401, 403 or 429)
from one address within five minutes, or one token used from four addresses within
ten, raises an `access.suspicious` audit record (with the reasons) and a warning in
the server log, once per burst. Nothing is blocked by this; it is for review and
for alerting on the audit stream.

This is a guard against an outdated dashboard that is honest about what it is. It
checks headers the client sends, so it does not stop a hostile client; that is what
authentication, roles and the other controls on this page do.

## Reporting suspected tampering

If a binary you downloaded does not match `checksums.txt`, or
`ncc-orchestrator verify` reports a SHA-256 that does not appear in the
release manifest, **stop using it** and report it privately as described in
[`SECURITY.md`](../.github/SECURITY.md), including:

1. The exact filename you downloaded.
2. The SHA-256 you observed (from `shasum`/`Get-FileHash`).
3. The download URL, browser/CLI, and approximate time.
4. The output of `ncc-orchestrator verify` (if the binary still launches).

We will compare against the published manifest, audit the release page,
and either invalidate the affected build or document a benign explanation
(e.g. mid-publish snapshot).
