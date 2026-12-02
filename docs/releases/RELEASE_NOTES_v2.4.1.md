# NCC Orchestrator — v2.4.1

**Status:** Unreleased.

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
