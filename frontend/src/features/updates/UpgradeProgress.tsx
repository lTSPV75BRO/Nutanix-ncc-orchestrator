import { Alert, Button, Card, Collapse, Modal, Space, Steps, Tag, Timeline, Typography } from "antd";
import { RollbackOutlined } from "@ant-design/icons";
import { useQuery, useQueryClient } from "@tanstack/react-query";
import { Link } from "react-router";
import { api } from "../../api/client";
import type { RollbackOffer, UpdateStatus, UpgradeJob, UpgradePhase } from "../../api/types";
import { sectionHref } from "../../navigation";
import { notify, notifyError } from "../../notify";
import { formatDateTime, formatTime } from "../../utils/datetime";
import { failedStep, helperJob, nothingChanged, updateFlow, upgradeActive, type UpdateFlow } from "./updateFlow";

export { failedStep, nothingChanged, upgradeActive };

/**
 * Query key of GET /api/v1/settings/update. The Updates card and this panel
 * read the same query, so they always show the same state.
 */
export const UPGRADE_QUERY_KEY = ["updates", "upgrade"] as const;

/**
 * The update status, polled every 3 s while an update runs. When the API
 * server restarts in the middle, the last answer is kept and polling goes on
 * until it is back.
 */
export function useUpdateStatus() {
  return useQuery({
    queryKey: UPGRADE_QUERY_KEY,
    queryFn: () => api.updateStatus(),
    refetchInterval: (query) => (updateFlow(query.state.data)?.active ? 3000 : false),
    // Fresh every time the page opens: an update may have started elsewhere.
    staleTime: 0,
    retry: false,
  });
}

/**
 * Whether the previous version can still be put back by hand: after an upgrade,
 * an adoption (service definitions) or `update` (programs), for 24 hours. The
 * server's offer decides; without one (older servers) the job does.
 */
export function canRollBack(job: UpgradeJob | undefined, offer?: RollbackOffer, now = Date.now()): boolean {
  if (upgradeActive(job)) return false;
  if (offer) return Date.parse(offer.until) > now;
  return Boolean(
    job?.phase === "done" &&
      job.runner === "helper" &&
      (job.action === "upgrade" || job.action === "adopt") &&
      job.rollback_until &&
      Date.parse(job.rollback_until) > now,
  );
}

const PHASE_TAG: Record<UpgradePhase, { color: string; label: string }> = {
  preflight: { color: "processing", label: "Checking this host" },
  snapshot: { color: "processing", label: "Saving this version" },
  installing: { color: "processing", label: "Installing" },
  restarting: { color: "processing", label: "Restarting" },
  verifying: { color: "processing", label: "Checking" },
  done: { color: "success", label: "Complete" },
  rolling_back: { color: "warning", label: "Rolling back" },
  rolled_back: { color: "warning", label: "Rolled back" },
  failed: { color: "error", label: "Failed" },
  downloading: { color: "processing", label: "Downloading" },
  helper_install: { color: "processing", label: "Installing the update helper" },
  helper_check: { color: "processing", label: "Testing the update helper" },
  handover: { color: "processing", label: "Handing over" },
  staging: { color: "processing", label: "Unpacking" },
  saving: { color: "processing", label: "Saving this version" },
  stopping: { color: "processing", label: "Stopping the services" },
  swapping: { color: "processing", label: "Installing" },
  migrating: { color: "processing", label: "Updating the service" },
  starting: { color: "processing", label: "Starting" },
  checking: { color: "processing", label: "Checking" },
  restoring: { color: "warning", label: "Rolling back" },
};

const TITLES: Record<string, [string, string]> = {
  adopt: ["Service update in progress", "Last service update"],
  rollback: ["Rollback in progress", "Last rollback"],
};

function v(s?: string) {
  return s ? `v${s.replace(/^v/, "")}` : "";
}

/** The title row: what runs or ran, how it stands, and the versions. */
function heading(flow: UpdateFlow, status?: UpdateStatus) {
  const job = flow.job;
  if (!job) {
    const failed = Boolean(flow.requestError);
    const from = v(status?.current_version);
    const to = v(status?.job?.target_version || status?.latest_version);
    return {
      title: failed ? "Last update" : "Update in progress",
      tag: failed ? { color: "error", label: "Not started" } : { color: "processing", label: flow.handingOver ? "Starting" : "Backing up" },
      versions: to && to !== from ? `${from}${from ? " → " : ""}${to}` : "",
    };
  }
  const rollback = job.action === "rollback";
  const rolledBackByHand = rollback && job.phase === "rolled_back";
  const [activeTitle, lastTitle] = TITLES[job.action ?? ""] ?? ["Update in progress", "Last update"];
  const from = job.action === "adopt" ? "" : v(rollback ? undefined : job.from_version);
  const to = v(rollback ? job.from_version : job.to_version || job.target_version);
  const tag = PHASE_TAG[job.phase] ?? PHASE_TAG.failed;
  return {
    title: flow.active ? activeTitle : lastTitle,
    tag: rolledBackByHand ? { color: "success", label: tag.label } : tag,
    versions: `${from}${from && to ? " → " : ""}${to}`,
  };
}

/**
 * The update as one sequence of steps: the backup and hand-over by the API
 * server, then the update helper's work, through the restart of the API server,
 * to the result (including an automatic rollback) and the offer to roll back.
 */
export function UpgradeProgress() {
  const qc = useQueryClient();
  const q = useUpdateStatus();
  const status = q.data;
  const flow = updateFlow(status);
  const offer = status?.rollback;
  const job = flow?.job;

  const confirmRollback = () => {
    const definitionsOnly = offer?.of === "adopt" || (!offer && job?.action === "adopt");
    const back = v(offer?.to) || (job?.action === "adopt" ? "" : v(job?.from_version));
    Modal.confirm({
      title: definitionsOnly ? "Put the service definitions back?" : `Roll back to ${back || "the previous version"}?`,
      icon: <RollbackOutlined style={{ color: "var(--ui-accent)" }} />,
      content: definitionsOnly
        ? "The service definitions from before this version's first start are put back, and the services restart. The programs stay as they are."
        : "The programs, the web UI, the service definitions and the configuration layout from before the upgrade are put back, and the services restart. Runs and settings made since the upgrade are kept. This page follows the rollback and reloads when it is done.",
      okText: "Roll back",
      cancelText: "Cancel",
      onOk: async () => {
        try {
          const res = await api.rollbackUpdate();
          notify.info(res.message ?? "Rollback started.");
          void qc.invalidateQueries({ queryKey: UPGRADE_QUERY_KEY });
        } catch (e) {
          notifyError(e, "Couldn't start the rollback");
        }
      },
    });
  };
  const rollbackButton = (
    <Button size="small" icon={<RollbackOutlined />} onClick={confirmRollback}>
      Roll back
    </Button>
  );
  const offerText = offer
    ? offer.of === "adopt"
      ? `The service definitions from before v${offer.from} can be put back until ${formatDateTime(offer.until)}`
      : `${v(offer.to)} can be put back until ${formatDateTime(offer.until)}`
    : "";

  if (!flow) {
    if (offer && canRollBack(undefined, offer)) {
      return <Alert type="info" showIcon title={offerText} action={rollbackButton} />;
    }
    return null;
  }

  const head = heading(flow, status);
  const rollback = job?.action === "rollback";
  const rollBack = canRollBack(job, offer);
  const backupPath = job?.backup_path || status?.job?.backup_path;
  const backupLink = backupPath ? (
    <div style={{ marginTop: 4 }}>
      The pre-update backup is on <Link to={sectionHref("updates", { tab: "backups" })}>Backups</Link>.
    </div>
  ) : null;

  return (
    <Card
      size="small"
      className="page-card upgrade-flow"
      data-upgrade-phase={job?.phase ?? status?.job?.phase}
      title={
        <Space size={8} wrap>
          <Typography.Text strong>{head.title}</Typography.Text>
          <Tag color={head.tag.color}>{head.tag.label}</Tag>
          {head.versions ? <Typography.Text type="secondary">{head.versions}</Typography.Text> : null}
        </Space>
      }
      extra={job?.finished_at && !flow.active ? <Typography.Text type="secondary">{formatTime(job.finished_at)}</Typography.Text> : null}
    >
      <Space orientation="vertical" size={12} style={{ width: "100%" }}>
        <Steps size="small" current={flow.current} status={flow.status} items={flow.steps.map((s) => ({ title: s.title, content: s.description }))} />

        {flow.active && q.isError ? (
          <Alert type="info" showIcon title="The services are restarting" description="This page carries on when the API server answers again." />
        ) : null}
        {flow.active && !q.isError && flow.message ? (
          <Typography.Text type="secondary" aria-live="polite">
            {flow.message}
          </Typography.Text>
        ) : null}

        {flow.notStarted ? (
          <Alert
            type="warning"
            showIcon
            title="The update has not started"
            description="The backup was saved and the update was handed over, but nothing has reported for two minutes. On the host, ncc-orchestrator upgrade --status shows why."
          />
        ) : null}
        {job?.stale ? (
          <Alert
            type="warning"
            showIcon
            title={helperJob(job) ? "The update helper has not reported for a while" : "The supervisor is not running"}
            description={
              helperJob(job)
                ? "It continues on its own when the host starts again. On the host, ncc-orchestrator upgrade --status shows where it is, and ncc-orchestrator upgrade-helper continues it."
                : "This upgrade continues when the supervisor starts again (for example when the service restarts)."
            }
          />
        ) : null}

        {flow.requestError ? (
          <Alert
            type="error"
            showIcon
            title="The update did not start"
            description={
              <>
                {flow.requestError}
                <div>Nothing was changed.</div>
              </>
            }
          />
        ) : null}
        {job && job.phase === "rolled_back" && !rollback ? (
          <Alert type="warning" showIcon title="Rolled back; the previous version is running" description={job.error ? `Why: ${job.error}` : job.message} />
        ) : null}
        {job && rollback && job.phase === "rolled_back" ? <Alert type="success" showIcon title={job.message} /> : null}
        {job && job.phase === "failed" && nothingChanged(job) ? (
          <Alert
            type="info"
            showIcon
            title="Nothing was changed"
            description={
              <>
                {job.error ? `Why: ${job.error}` : job.message}
                {backupLink}
              </>
            }
          />
        ) : null}
        {job && job.phase === "failed" && !nothingChanged(job) ? (
          <Alert
            type="error"
            showIcon
            title={rollback ? "The rollback did not complete" : "The update did not complete"}
            description={
              <>
                {job.message}
                {backupLink}
              </>
            }
          />
        ) : null}
        {job && job.phase === "done" ? (
          <Alert
            type="success"
            showIcon
            title={job.message}
            description={
              job.doctor?.fixed?.length || job.doctor?.failing?.length || job.supervisor_restart_pending || job.migrations?.length ? (
                <>
                  {job.doctor?.fixed?.length ? <div>Fixed after the upgrade: {job.doctor.fixed.join(", ")}.</div> : null}
                  {job.doctor?.failing?.length ? (
                    <div>
                      Still failing: {job.doctor.failing.join(", ")} (see{" "}
                      <Link to={sectionHref("health", { tab: "checks" })}>Health &amp; repair</Link>).
                    </div>
                  ) : null}
                  {job.supervisor_restart_pending ? <div>The supervisor itself switches to the new version at the next service restart.</div> : null}
                  {job.migrations?.length ? (
                    <ul style={{ margin: "4px 0 0", paddingLeft: 18 }}>
                      {job.migrations.map((m) => (
                        <li key={m}>{m}</li>
                      ))}
                    </ul>
                  ) : null}
                </>
              ) : undefined
            }
          />
        ) : null}
        {!flow.active && rollBack ? (
          <Alert
            type="info"
            showIcon
            title={offerText || `${job?.action === "adopt" ? "The service definitions from before" : v(job?.from_version) || "The previous version"} can be put back until ${formatDateTime(job?.rollback_until)}`}
            action={rollbackButton}
          />
        ) : null}

        {job?.steps?.length ? (
          <Collapse
            size="small"
            ghost
            items={[
              {
                key: "steps",
                label: `Details (${job.steps.length} steps${job.resumed ? ", resumed after a restart" : ""})`,
                children: (
                  <Timeline
                    items={job.steps.map((s) => ({
                      color: s.phase === "failed" ? "red" : s.phase === "rolling_back" || s.phase === "restoring" || s.phase === "rolled_back" ? "orange" : s.phase === "done" ? "green" : "blue",
                      content: (
                        <>
                          <Typography.Text type="secondary" style={{ fontSize: 12 }}>
                            {formatTime(s.at)}
                          </Typography.Text>
                          <div>{s.message}</div>
                        </>
                      ),
                    }))}
                  />
                ),
              },
            ]}
          />
        ) : null}
      </Space>
    </Card>
  );
}
