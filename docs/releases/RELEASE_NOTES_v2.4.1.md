# NCC Orchestrator — v2.4.1

**Status:** Unreleased.

## Self-heal update cache

Self-heal no longer treats the normal `.ncc-update-check.json` release-check
cache as a leftover temporary update file, so it is neither reported nor
deleted during cleanup.

## Fake SAML test page

The test-only fake SAML provider now shows its seeded users, group claims,
expected NCC roles and suggested cluster-group checks beside the NCC login
link. It also makes its known-credential and self-signed-certificate warning
prominent.

## Cluster-group SSO membership

The Cluster groups page now makes clear that identity-provider groups from
OIDC and SAML, as well as Active Directory groups, can restrict non-admin
users. Enter OIDC/SAML group claim values directly; Active Directory search
continues to be available.

## Scheduler detection on Ubuntu

The dashboard now recognizes an installed systemd schedule on hosts where the
optional `cron` package is not installed. This fixes a false **Not installed**
state for working systemd timers on minimal Ubuntu installations.

## Scheduler outcome

The schedule page now displays the newest terminal result from its log. A past
cluster failure no longer leaves the outcome marked **Failed** after a later
successful scheduled run.

## Runner logs

The dashboard now reads up to 4 MiB of runner logs. Large structured NCC
entries no longer reduce the visible history to roughly 20 lines.

## Prism Central discovery

Cluster discovery now reads credentials from the canonical
`runner.credentials` configuration section. This fixes empty-password errors
when discovering Prism Central clusters from Cluster Groups or other API
discovery flows.

## Updates

An update shows as one sequence of steps again: **Back up**, **Download**,
**Update helper**, **Install** and **Check**. In 2.4.0 the API server's backup
and the update helper's work were shown as two separate pieces with different
messages, and the **Update available** offer stayed on screen while the update
ran.

- The page follows the update through the restart of the services and reloads
  on the new version.
- If the update was handed over and nothing reports for two minutes, the page
  says so and points to `ncc-orchestrator upgrade --status` on the host.
- Updates & backups shows the newer release found by the daily check, the same
  one the banner shows, without pressing **Check for updates**.
- The three programs' versions show as one line when they agree.

## SAML sign-in button name

SAML now has a **Sign-in button name**, like OpenID Connect. Set it under
Settings → Access → SAML single sign-on (or with `--saml-button-label` when
SAML is configured by startup flags), and the sign-in page shows **Sign in
with Okta** instead of **Sign in with SAML**. Left empty, the wording stays as
before.

## Run IDs in the runner log

Every line of the runner log now names its run. Scheduled runs and runs
started by hand used to have no `run_id`, so their lines could not be told
apart from an overlapping run's. They now get an id such as
`20261202T101500Z-scheduled-4242`, which also names the run in Active Runs
and History. Cron schedules now mark their runs as scheduled; re-create a
cron schedule to update an existing entry.

## Alerts for sign-in providers, and more self-healing

With notifications on and **Run failure** selected, you are now told when
Active Directory / LDAP, the OpenID Connect provider or the SAML identity
provider stops answering (after two failed checks five minutes apart) and when
it is back. An expiring SAML certificate and a clock that drifts from the IdP
alert too. In the meantime the server repairs what it can on its own:

- the OpenID Connect provider is rebuilt after an outage;
- the SAML IdP metadata is fetched again after an outage and once a day, so a
  rotated IdP certificate is trusted without anyone re-entering it;
- AD/LDAP sign-ins start at the server that answered last and skip an
  unreachable one within 10 seconds.

The `doctor` checks (disk, certificates, backups, runs, clock, supervisor) now
run every 6 hours by default outside Kubernetes, report only, so their
failures reach the same alerts. Set `NCC_SELF_HEAL_INTERVAL=0` to turn this
off, or `NCC_DEPENDENCY_CHECK_INTERVAL=0` for the provider checks.

## Run now on Kubernetes

Starting a run from the web UI (Trigger, or Runs → New run) on Kubernetes
failed with exit code 2. The API server started the orchestrator without the
`--skip-preflight-check` flag the runner CronJob uses, and the preflight check
fails inside a pod. On Kubernetes the API server now passes the flag, and the
runner also honors `runner.execution.skip-preflight-check` in the config file.

## Findings on a phone

On screens narrower than 768 px the Findings page lists each finding as a
card with its severity, handling state, KB article, check, cluster and the
start of the detail, instead of a table wider than the screen. The page
scrolls as a whole, the bulk-action bar stays in reach, and a finding's
details open full width. Desktop is unchanged.
