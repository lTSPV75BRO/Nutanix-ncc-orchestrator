# NCC Orchestrator — v2.4.1

**Status:** Unreleased.

## Scheduler detection on Ubuntu

The dashboard now recognizes an installed systemd schedule on hosts where the
optional `cron` package is not installed. This fixes a false **Not installed**
state for working systemd timers on minimal Ubuntu installations.
