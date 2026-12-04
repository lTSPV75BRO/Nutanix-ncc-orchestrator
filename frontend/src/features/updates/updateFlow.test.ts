import { describe, expect, it } from "vitest";
import type { UpdateJob, UpdateStatus, UpgradeJob } from "../../api/types";
import { HANDOVER_GRACE_MS, updateFlow } from "./updateFlow";

const at = "2026-12-01T10:00:00Z";
const t0 = Date.parse(at);

function st(job: Partial<UpdateJob>, upgrade?: UpgradeJob): UpdateStatus {
  return { current_version: "2.4.0", supervised_upgrades: true, job: { in_progress: false, phase: "idle", ...job }, upgrade } as UpdateStatus;
}

const HELPER: UpgradeJob = {
  id: "20261201T100000Z",
  phase: "swapping",
  runner: "helper",
  action: "upgrade",
  from_version: "2.4.0",
  to_version: "2.4.1",
  message: "Installing v2.4.1",
  started_at: at,
  updated_at: at,
};

describe("updateFlow", () => {
  it("is nothing before any update", () => {
    expect(updateFlow(undefined)).toBeNull();
    expect(updateFlow(st({}))).toBeNull();
  });

  it("shows the backup as the first step of the helper's steps", () => {
    const f = updateFlow(st({ in_progress: true, phase: "backing_up", message: "Backing up" }))!;
    expect(f.active).toBe(true);
    expect(f.steps.map((s) => s.title)).toEqual(["Back up", "Download", "Update helper", "Install", "Check"]);
    expect(f.current).toBe(0);
  });

  it("uses the short steps without a supervisor", () => {
    const s = { ...st({ in_progress: true, phase: "updating" }), supervised_upgrades: false };
    const f = updateFlow(s)!;
    expect(f.steps.map((x) => x.title)).toEqual(["Back up", "Download and install", "Restart"]);
    expect(f.current).toBe(1);
  });

  it("carries on through the hand-over until the helper reports", () => {
    const req = { phase: "supervised" as const, request_id: HELPER.id, started_at: at, finished_at: at };
    const waiting = updateFlow(st(req), t0 + 10_000)!;
    expect(waiting).toMatchObject({ active: true, handingOver: true, notStarted: false, current: 1 });
    expect(updateFlow(st(req), t0 + HANDOVER_GRACE_MS + 1)!.notStarted).toBe(true);

    // An older job of another upgrade is not this one.
    const old = { ...HELPER, id: "20261101T100000Z", phase: "done" as const };
    expect(updateFlow(st(req, old), t0 + 10_000)!.handingOver).toBe(true);

    const running = updateFlow(st(req, HELPER), t0 + 10_000)!;
    expect(running).toMatchObject({ active: true, handingOver: false, current: 3, job: HELPER });
  });

  it("matches the helper's job by time on older servers", () => {
    const req = { phase: "supervised" as const, started_at: at, finished_at: at };
    expect(updateFlow(st(req, { ...HELPER, started_at: "2026-12-01T10:00:20Z" }))!.handingOver).toBe(false);
    expect(updateFlow(st(req, { ...HELPER, started_at: "2026-11-01T10:00:00Z" }), t0)!.handingOver).toBe(true);
  });

  it("reports a request that failed before the hand-over", () => {
    const f = updateFlow(st({ phase: "error", error: "backup failed: disk full" }))!;
    expect(f).toMatchObject({ active: false, status: "error", requestError: "backup failed: disk full" });
  });

  it("ends finished, or at the step that failed", () => {
    const done = updateFlow(st({}, { ...HELPER, phase: "done" }))!;
    expect(done).toMatchObject({ active: false, status: "finish", current: 5 });
    const failed = updateFlow(st({}, { ...HELPER, phase: "rolled_back", steps: [{ phase: "starting", at, message: "" }, { phase: "restoring", at, message: "" }] }))!;
    expect(failed).toMatchObject({ status: "error", current: 4 });
  });
});
