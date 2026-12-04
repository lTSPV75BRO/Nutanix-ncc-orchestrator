import type { UpdateStatus, UpgradeJob, UpgradePhase } from "../../api/types";

/**
 * One view of an update, from "Back up and update" to the end.
 *
 * The server reports an update in two parts: the API server's own job
 * (`status.job`: the backup, then the hand-over) and the job of the update
 * helper or supervisor that does the rest (`status.upgrade`, which outlives the
 * API server). The page shows them as one sequence of steps, so the backup,
 * the hand-over and the helper's work never appear as separate updates.
 */

export type FlowStep = { title: string; description?: string };

export type UpdateFlow = {
  /** Something is running: the backup, the hand-over or the helper. */
  active: boolean;
  /** Backup saved and handed over; the helper has not reported yet. */
  handingOver: boolean;
  /** Handed over more than two minutes ago and still nothing. */
  notStarted: boolean;
  /** The helper's or supervisor's job this flow shows (current or last). */
  job?: UpgradeJob;
  /** The steps shown, the current one and how it stands. */
  steps: FlowStep[];
  current: number;
  status: "process" | "finish" | "error";
  /** The latest message, for the line under the steps. */
  message?: string;
  /** The API server's job failed before the hand-over (its error). */
  requestError?: string;
};

const FINISHED: UpgradePhase[] = ["done", "rolled_back", "failed"];

export function upgradeActive(job: UpgradeJob | undefined): boolean {
  return Boolean(job && !job.stale && !FINISHED.includes(job.phase));
}

/** Steps of an upgrade by the update helper (2.4 and later). */
const HELPER: FlowStep[] = [
  { title: "Back up", description: "Settings and this version" },
  { title: "Download", description: "Signature and checksums" },
  { title: "Update helper", description: "Installed and tested first" },
  { title: "Install", description: "Programs and service" },
  { title: "Check", description: "Supervisor, API and web UI" },
];

/** Steps of an upgrade by the supervisor of an older release. */
const SUPERVISOR: FlowStep[] = [
  { title: "Back up", description: "Settings and this version" },
  { title: "Install", description: "Checksum-verified" },
  { title: "Restart", description: "API, then web UI" },
  { title: "Check", description: "Health and versions" },
];

/** Steps of an update without a supervisor: install, then restart. */
const DIRECT: FlowStep[] = [
  { title: "Back up", description: "Settings and this version" },
  { title: "Download and install", description: "Checksum-verified" },
  { title: "Restart", description: "Loads the new version" },
];

const ROLLBACK: FlowStep[] = [
  { title: "Prepare", description: "Saved version found" },
  { title: "Put back", description: "Programs and service" },
  { title: "Check", description: "Supervisor, API and web UI" },
];

const ADOPT: FlowStep[] = [
  { title: "Prepare", description: "New definitions checked" },
  { title: "Update the service", description: "Definitions replaced" },
  { title: "Check", description: "Supervisor, API and web UI" },
];

const HELPER_STEP: Partial<Record<UpgradePhase, number>> = {
  preflight: 1,
  snapshot: 1,
  downloading: 1,
  helper_install: 2,
  helper_check: 2,
  handover: 2,
  staging: 3,
  saving: 3,
  stopping: 3,
  swapping: 3,
  migrating: 3,
  installing: 3,
  restarting: 3,
  starting: 4,
  checking: 4,
  verifying: 4,
};

const SUPERVISOR_STEP: Partial<Record<UpgradePhase, number>> = {
  preflight: 0,
  snapshot: 0,
  installing: 1,
  restarting: 2,
  verifying: 3,
};

const SHORT_STEP: Partial<Record<UpgradePhase, number>> = {
  preflight: 0,
  snapshot: 0,
  downloading: 0,
  helper_install: 0,
  helper_check: 0,
  handover: 0,
  staging: 0,
  saving: 0,
  stopping: 1,
  swapping: 1,
  migrating: 1,
  installing: 1,
  restoring: 1,
  rolling_back: 1,
  restarting: 1,
  starting: 2,
  checking: 2,
  verifying: 2,
};

/** The helper (and the preparation for it) carries this job out, not the supervisor of an older release. */
export function helperJob(job: UpgradeJob): boolean {
  return job.runner === "helper" || job.runner === "stage";
}

function stepsOf(job: UpgradeJob): { steps: FlowStep[]; index: Partial<Record<UpgradePhase, number>> } {
  if (job.action === "rollback") return { steps: ROLLBACK, index: SHORT_STEP };
  if (job.action === "adopt") return { steps: ADOPT, index: SHORT_STEP };
  return helperJob(job) ? { steps: HELPER, index: HELPER_STEP } : { steps: SUPERVISOR, index: SUPERVISOR_STEP };
}

/** Phases that only say how a job ended or is being undone: not where it was. */
const UNDO: UpgradePhase[] = ["failed", "rolling_back", "rolled_back", "restoring", "done"];

/** Index of the step a stopped job got to, from its last working phase. */
export function failedStep(job: UpgradeJob): number {
  const { index } = stepsOf(job);
  const steps = job.steps ?? [];
  for (let i = steps.length - 1; i >= 0; i--) {
    const p = steps[i].phase;
    if (!UNDO.includes(p)) return index[p] ?? 0;
  }
  return 0;
}

/** Phases from which on the stack was changed. */
const CHANGING: UpgradePhase[] = ["stopping", "swapping", "migrating", "starting", "checking", "restoring", "restarting", "verifying", "rolling_back"];

/** A failed job that ended before anything of the stack was changed. */
export function nothingChanged(job: UpgradeJob): boolean {
  return job.phase === "failed" && !(job.steps ?? []).some((s) => CHANGING.includes(s.phase));
}

/** Whether `job` is the upgrade the API server handed over in `status.job`. */
function isHandedOverJob(status: UpdateStatus, job: UpgradeJob | undefined): boolean {
  const req = status.job;
  if (!job || !req) return false;
  if (req.request_id) return job.id === req.request_id;
  // Older servers: the helper's job started after the request.
  const asked = Date.parse(req.started_at ?? "");
  const started = Date.parse(job.requested_at ?? job.started_at ?? "");
  return Number.isFinite(asked) && Number.isFinite(started) && started >= asked - 5000;
}

/** How long a hand-over may take before the page says so. */
export const HANDOVER_GRACE_MS = 120_000;

export function updateFlow(status: UpdateStatus | undefined, now = Date.now()): UpdateFlow | null {
  if (!status) return null;
  const req = status.job;
  const up = status.upgrade;
  const viaHelper = status.supervised_upgrades === true;

  // 1. The API server is still on its part: the backup (and, without a
  //    supervisor, the download and the restart).
  if (req?.in_progress) {
    const direct = !viaHelper || req.phase === "updating" || req.phase === "restarting";
    const steps = direct ? DIRECT : HELPER;
    const current = req.phase === "updating" ? 1 : req.phase === "restarting" ? 2 : 0;
    return { active: true, handingOver: false, notStarted: false, steps, current, status: "process", message: req.message };
  }

  // 2. Its part ended with an error: nothing was handed over.
  if (req?.phase === "error" && !(up && isHandedOverJob(status, up))) {
    return {
      active: false,
      handingOver: false,
      notStarted: false,
      steps: viaHelper ? HELPER : DIRECT,
      current: 0,
      status: "error",
      requestError: req.error ?? req.message,
    };
  }

  // 3. Handed over, and the helper has not written its job yet.
  if (req?.phase === "supervised" && !isHandedOverJob(status, up)) {
    const since = Date.parse(req.finished_at ?? req.started_at ?? "");
    return {
      active: true,
      handingOver: true,
      notStarted: Number.isFinite(since) && now - since > HANDOVER_GRACE_MS,
      steps: HELPER,
      current: 1,
      status: "process",
      message: req.message || "Backup saved. Starting the update…",
    };
  }

  // 4. The helper's or supervisor's job: running, or the last one.
  if (up) {
    const { steps, index } = stepsOf(up);
    const active = upgradeActive(up);
    const rolledBackByHand = up.action === "rollback" && up.phase === "rolled_back";
    if (up.phase === "done" || rolledBackByHand) {
      return { active: false, handingOver: false, notStarted: false, job: up, steps, current: steps.length, status: "finish", message: up.message };
    }
    if (up.phase === "failed" || up.phase === "rolled_back") {
      return { active: false, handingOver: false, notStarted: false, job: up, steps, current: failedStep(up), status: "error", message: up.message };
    }
    return { active, handingOver: false, notStarted: false, job: up, steps, current: index[up.phase] ?? 0, status: "process", message: up.message };
  }
  return null;
}
