import { useEffect, useRef, useState, type ReactNode } from "react";
import { Alert, Button, Card, Checkbox, Collapse, Modal, Space, Typography } from "antd";
import { CloudDownloadOutlined, ReloadOutlined } from "@ant-design/icons";
import { useQuery, useQueryClient } from "@tanstack/react-query";
import { UPGRADE_QUERY_KEY, UpgradeProgress, useUpdateStatus } from "../../updates/UpgradeProgress";
import { updateFlow } from "../../updates/updateFlow";
import { api } from "../../../api/client";
import type { ComponentsData, UpgradePlan } from "../../../api/types";
import { notify, notifyError } from "../../../notify";
import { IconTitle, KeyValueList, StatusBadge } from "../../../ui";
import { formatDateTime } from "../../../utils/datetime";

const ACTION_LABEL: Record<string, string> = {
  replace: "replaced",
  merge: "replaced, this host's lines kept",
  keep: "kept, edited on this host",
  create: "added",
};

/**
 * What the upgrade does to this host, in the confirm dialog: the checks, the
 * expected downtime and what changes, with the diff of each service definition.
 * Modal.confirm is outside the query provider, so it fetches by itself.
 */
export function UpgradePlanSummary({ onReplaceEdited }: { onReplaceEdited?: (replace: boolean) => void }) {
  const [plan, setPlan] = useState<UpgradePlan | null>(null);
  const [failed, setFailed] = useState(false);
  const [replace, setReplace] = useState(false);
  useEffect(() => {
    let cancelled = false;
    api
      .updatePlan(replace)
      .then((p) => !cancelled && setPlan(p))
      .catch(() => !cancelled && setFailed(true));
    return () => {
      cancelled = true;
    };
  }, [replace]);
  if (failed) return null;
  if (!plan) {
    return (
      <Typography.Paragraph type="secondary" aria-live="polite">
        Checking what changes on this host…
      </Typography.Paragraph>
    );
  }
  const problems = plan.problems ?? [];
  const checks = plan.checks ?? [];
  // Older servers send the one-line form only.
  const changes = plan.changes ?? (plan.definitions ?? []).map((d) => ({ title: d, action: "replace" as const, detail: undefined, diff: undefined }));
  const shown = changes.filter((c) => c.action !== "unchanged" && !c.title.endsWith(": unchanged"));
  const toggle = (on: boolean) => {
    setReplace(on);
    setPlan(null);
    onReplaceEdited?.(on);
  };
  return (
    <div className="upgrade-plan">
      {problems.length ? (
        <Alert
          type="warning"
          showIcon
          style={{ marginBottom: 12 }}
          title="This would stop the update"
          description={problems.map((p) => (
            <div key={p}>{p}</div>
          ))}
        />
      ) : null}
      {checks.length ? (
        <Typography.Paragraph>
          Checks
          <ul style={{ margin: 0, paddingLeft: 20 }} aria-label="Checks">
            {checks.map((c) => (
              <li key={c.title}>
                <StatusBadge tone={c.ok ? "ok" : "fail"}>{c.ok ? "Passed" : "Failed"}</StatusBadge> {c.title}
                {c.detail ? <Typography.Text type="secondary">{` (${c.detail})`}</Typography.Text> : null}
              </li>
            ))}
          </ul>
        </Typography.Paragraph>
      ) : null}
      {plan.downtime ? (
        <Typography.Paragraph>
          Expected downtime: <b>{plan.downtime}</b>
        </Typography.Paragraph>
      ) : null}
      {plan.programs?.length ? (
        <Typography.Paragraph>
          Replaced: {plan.programs.join(", ")}
          {plan.config?.length ? (
            <div>
              <Typography.Text type="secondary">Saved to be put back: {plan.config.join(", ")}</Typography.Text>
            </div>
          ) : null}
        </Typography.Paragraph>
      ) : null}
      {shown.length ? (
        <div style={{ marginBottom: 12 }}>
          Changes to the service{plan.service ? ` (${plan.service})` : ""}:
          <Collapse
            size="small"
            style={{ marginTop: 4 }}
            items={shown.map((c, i) => ({
              key: String(i),
              label: (
                <span>
                  {c.title}
                  {plan.changes ? `: ${ACTION_LABEL[c.action] ?? c.action}` : ""}
                  {c.detail ? <Typography.Text type="secondary">{` (${c.detail})`}</Typography.Text> : null}
                </span>
              ),
              collapsible: c.diff ? undefined : ("disabled" as const),
              showArrow: Boolean(c.diff),
              children: c.diff ? (
                <pre className="upgrade-diff" aria-label={`Changes to ${c.title}`} style={{ margin: 0, maxHeight: 240, overflow: "auto", fontSize: 12 }}>
                  {c.diff.split("\n").map((line, n) => (
                    <div
                      key={n}
                      style={{
                        color: line.startsWith("+") ? "var(--ui-ok-text)" : line.startsWith("-") ? "var(--ui-fail-text)" : undefined,
                      }}
                    >
                      {line || " "}
                    </div>
                  ))}
                </pre>
              ) : null,
            }))}
          />
        </div>
      ) : null}
      {plan.edited || plan.replace_edited ? (
        <Checkbox checked={replace} onChange={(e) => toggle(e.target.checked)} style={{ marginBottom: 12 }}>
          Replace definitions edited on this host (a rollback puts them back)
        </Checkbox>
      ) : null}
    </div>
  );
}

const COMPONENTS_QUERY_KEY = ["updates", "components"] as const;
const COMPONENT_NAMES = ["orchestrator", "api-server", "ui-server"] as const;
/** How long "Updated to vX" shows before the page reloads. */
const RELOAD_DELAY_MS = 3000;

/** The versions of the three programs: one line when they agree. */
function componentsValue(c: ComponentsData["components"]) {
  const versions = COMPONENT_NAMES.map((n) => (c[n].status === "ok" ? c[n].version : undefined));
  if (c.consistent && versions.every((x) => x && x === versions[0])) {
    return `Orchestrator, API server and UI server on v${versions[0]}`;
  }
  return (
    <Space size={12} wrap>
      {COMPONENT_NAMES.map((n) =>
        c[n].status === "ok" ? (
          <span key={n}>{`${n} v${c[n].version}`}</span>
        ) : (
          <span key={n}>
            {n} <StatusBadge tone="fail">Not found</StatusBadge>
          </span>
        ),
      )}
    </Space>
  );
}

/**
 * Software updates: the versions, the newer release when there is one, and
 * the update itself. The card and the progress panel read one status query,
 * so the backup, the hand-over and the update helper's work show as one
 * update. When the update finishes on a new version, the page reloads.
 */
export function UpdatesCard({ isKubernetes = false }: { isKubernetes?: boolean }) {
  const qc = useQueryClient();
  const q = useUpdateStatus();
  const status = q.data;
  const flow = updateFlow(status);
  const active = flow?.active === true;
  const comps = useQuery({ queryKey: COMPONENTS_QUERY_KEY, queryFn: () => api.components(), retry: false });
  const components = comps.data?.components;

  const [checking, setChecking] = useState(false);
  const [checkError, setCheckError] = useState<string>();
  const [starting, setStarting] = useState(false);
  const [reloadingTo, setReloadingTo] = useState<string>();
  // The choice made in the plan of the confirm dialog.
  const replaceEdited = useRef(false);

  // The version this page was loaded on, and whether an update ran since.
  const loadedVersion = useRef<string | undefined>(undefined);
  const sawActive = useRef(false);
  useEffect(() => {
    if (!status) return;
    loadedVersion.current ??= status.current_version;
    if (active) {
      sawActive.current = true;
      return;
    }
    if (!sawActive.current) return;
    sawActive.current = false;
    void qc.invalidateQueries({ queryKey: COMPONENTS_QUERY_KEY });
    const now = status.current_version;
    if (now && loadedVersion.current && now !== loadedVersion.current) setReloadingTo(now);
  }, [status, active, qc]);
  useEffect(() => {
    if (!reloadingTo) return;
    const t = setTimeout(() => window.location.reload(), RELOAD_DELAY_MS);
    return () => clearTimeout(t);
  }, [reloadingTo]);

  const supervisedUpgrades = status?.supervised_upgrades === true;
  const supported = status?.supported !== false;
  const checksOff = status?.disabled === true;
  const latest = status?.latest_version;
  const updateAvailable = status?.update_available === true && Boolean(latest);
  const lookupError = checkError ?? status?.check_error;
  const busy = active || starting || Boolean(reloadingTo);

  const handleCheck = async () => {
    setChecking(true);
    try {
      const s = await api.checkUpdate();
      qc.setQueryData(UPGRADE_QUERY_KEY, s);
      setCheckError(s.check_error || undefined);
      const c = await qc.fetchQuery({ queryKey: COMPONENTS_QUERY_KEY, queryFn: () => api.components(), staleTime: 0 });
      if (!c.components.consistent) notify.warning("NCC components are running different versions.");
    } catch (e) {
      notifyError(e, "Couldn't check for updates");
    } finally {
      setChecking(false);
    }
  };

  const doApply = async () => {
    setStarting(true);
    try {
      const res = await api.applyUpdate(replaceEdited.current ? { replace_edited: true } : undefined);
      notify.info(res.message ?? "Update started.");
      await qc.invalidateQueries({ queryKey: UPGRADE_QUERY_KEY });
    } catch (e) {
      notifyError(e, "Couldn't start the update");
    } finally {
      setStarting(false);
    }
  };

  const confirmApply = () => {
    replaceEdited.current = false;
    Modal.confirm({
      title: `Update to ${latest ? `v${latest}` : "the latest release"}?`,
      icon: <CloudDownloadOutlined style={{ color: "var(--ui-accent)" }} />,
      width: 560,
      content: (
        <div>
          <ol style={{ marginTop: 0, paddingLeft: 20 }} aria-label="Update steps">
            <li>
              <b>Back up</b> the configuration and this version (under <Typography.Text code>backups/</Typography.Text>), so the
              update can be undone.
            </li>
            {supervisedUpgrades ? (
              <>
                <li>
                  <b>Download</b> the release and check its signature and checksums.
                </li>
                <li>
                  <b>Install the new update helper</b> and test it before it changes anything.
                </li>
                <li>
                  <b>Install</b> the programs, the web UI and the service definitions, and restart the services.
                </li>
                <li>
                  <b>Check</b> that they come back healthy on the new version. If they do not, the previous version is put back
                  automatically.
                </li>
              </>
            ) : (
              <>
                <li>
                  <b>Download and install</b> the orchestrator, API, UI and web UI (checksum-verified).
                </li>
                <li>
                  <b>Restart</b> the services to load the new version.
                </li>
              </>
            )}
          </ol>
          {supervisedUpgrades ? <UpgradePlanSummary onReplaceEdited={(on) => (replaceEdited.current = on)} /> : null}
          <Typography.Paragraph type="secondary" style={{ marginBottom: 0 }}>
            This page follows the update and reloads on the new version. You may need to sign in again.
          </Typography.Paragraph>
        </div>
      ),
      okText: "Back up and update",
      cancelText: "Cancel",
      onOk: doApply,
    });
  };

  // What the card says about updates: exactly one of these.
  let notice: ReactNode = null;
  if (isKubernetes) {
    notice = (
      <Alert
        type="info"
        showIcon
        title="Update with Helm or Kustomize"
        description="On Kubernetes, change the image tags and let the Deployments roll out. Updating in place is turned off."
      />
    );
  } else if (checksOff) {
    notice = (
      <Alert
        type="info"
        showIcon
        title="Update checks are turned off"
        description="Nothing is looked up or installed from the release server. An administrator can turn it on under Settings → Features."
      />
    );
  } else if (!supported) {
    notice = (
      <Alert
        type="info"
        showIcon
        title="In-app updates are not available in this build: there is no ncc-orchestrator binary to replace. Update from the release package instead."
      />
    );
  } else if (reloadingTo) {
    notice = <Alert type="success" showIcon title={`Updated to v${reloadingTo}`} description="Reloading the page on the new version…" />;
  } else if (active || starting) {
    notice = null; // The progress panel below shows it.
  } else if (lookupError) {
    notice = <Alert type="warning" showIcon title="Couldn't check for updates" description={lookupError} />;
  } else if (updateAvailable) {
    notice = (
      <Alert
        type="warning"
        showIcon
        title={`Update available: v${latest}`}
        description={supervisedUpgrades ? "Backed up first, and put back on its own if the new version is not healthy" : "Backed up first, then installed and restarted"}
        action={
          <Button type="primary" icon={<CloudDownloadOutlined />} onClick={confirmApply}>
            Back up and update
          </Button>
        }
      />
    );
  } else if (status?.update_available === false && latest) {
    notice = <Alert type="success" showIcon title="You're on the latest release" />;
  }

  return (
    <Card
      className="page-card"
      title={<IconTitle icon={<CloudDownloadOutlined />}>Software updates</IconTitle>}
      extra={
        <Button icon={<ReloadOutlined />} onClick={handleCheck} loading={checking} disabled={isKubernetes || checksOff || !supported || (busy && !checking)}>
          Check for updates
        </Button>
      }
    >
      <Space orientation="vertical" size={12} style={{ width: "100%" }}>
        <Typography.Text type="secondary">
          {supervisedUpgrades
            ? "An update backs up first, then the update helper installs the release, restarts the services and checks them. If they are not healthy, it puts the previous version back."
            : "An update backs up first, checks the release checksums, installs every component together and restarts the services."}
        </Typography.Text>
        <KeyValueList
          items={[
            { label: "Installed", value: status?.current_version ? `v${status.current_version}` : "Unknown" },
            ...(latest
              ? [
                  {
                    label: "Latest",
                    value: (
                      <Space size={8} wrap>
                        {updateAvailable ? <StatusBadge tone="warn">{`v${latest} available`}</StatusBadge> : `v${latest}`}
                        {status?.checked_at ? (
                          <Typography.Text type="secondary">{`checked ${formatDateTime(status.checked_at)}`}</Typography.Text>
                        ) : null}
                      </Space>
                    ),
                  },
                ]
              : []),
            ...(components ? [{ label: "Components", value: componentsValue(components) }] : []),
          ]}
        />
        {components && !components.consistent ? (
          <Alert
            type="warning"
            showIcon
            title="Installed components are out of sync"
            description={[
              components.message,
              isKubernetes
                ? "Roll out matching image tags with Helm or Kustomize. Run now is blocked while the runner is on a different minor version."
                : "The orchestrator, API server and UI server must run the same version. Apply the update to bring them in line.",
            ]
              .filter(Boolean)
              .join(" ")}
          />
        ) : null}
        {notice}
        {!isKubernetes ? <UpgradeProgress /> : null}
      </Space>
    </Card>
  );
}
