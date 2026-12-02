import { lazy, Suspense, useEffect, useRef, useState, type ComponentProps } from "react";
import { useRunsActive, useRunsActivePoller } from "./hooks/useRunsActive";
import {
  BgColorsOutlined,
  CheckOutlined,
  InfoCircleOutlined,
  KeyOutlined,
  LockOutlined,
  LogoutOutlined,
  MoreOutlined,
  RocketOutlined,
  ThunderboltOutlined,
  UserOutlined,
} from "@ant-design/icons";
import { Alert, Button, Dropdown, Tooltip } from "antd";
import { useQuery, useQueryClient } from "@tanstack/react-query";
import { UpdateBanner } from "./features/updates/UpdateBanner";
import { Navigate, Route, Routes, useLocation } from "react-router";
import { AppShell } from "./components/AppShell";
import { DataLoader } from "./components/DataLoader";
import { BarsLoader } from "./components/Loaders";
import { AboutDialog } from "./components/AboutDialog";
import {
  canOpenSection,
  findingsRedirect,
  OVERVIEW_PATH,
  legacySettingsTarget,
  pageTitle,
  sectionByPath,
  aliasRedirect,
  settingsLanding,
  type Viewer,
} from "./navigation";
import { THEME_OPTIONS, useAppTheme, type AppThemeSelection } from "./theme";
import { api, ApiError, setOnUnauthorized, resetUnauthorizedRedirect } from "./api/client";
import type { MeData, RunActiveData, RunConflictData, UserRole } from "./api/types";
import { notify, notifyError } from "./notify";
import { AuthContext, useAuth, type AuthValue } from "./auth/AuthContext";
import { LoginPage, setLoginNotice } from "./pages/LoginPage";
import { ChangePasswordPage, ChangePasswordModal } from "./pages/ChangePasswordPage";
import { SessionIdleGuard, SessionTimeLeft } from "./components/SessionIdleGuard";
import { sessionDeadline } from "./utils/sessionTime";
import { openSetupChecklist, SetupHeaderButton } from "./features/onboarding/SetupChecklist";
import { CommandJump } from "./components/CommandJump";
import { formatDateTime, formatTime, localDateKey, parseInstant } from "./utils/datetime";

// The tokens dialog is the only thing on the first screens that needs antd's
// Table, Select and Popconfirm (about 280 kB), so it loads when first opened.
const PersonalTokensModal = lazy(() =>
  import("./features/tokens/PersonalTokensModal").then((m) => ({ default: m.PersonalTokensModal })),
);
const OverviewPage = lazy(() => import("./pages/OverviewPage").then((m) => ({ default: m.OverviewPage })));
const FindingsPage = lazy(() => import("./pages/FindingsPage").then((m) => ({ default: m.FindingsPage })));
const RunsPage = lazy(() => import("./pages/RunsPage").then((m) => ({ default: m.RunsPage })));
const RunDetailPage = lazy(() => import("./pages/RunDetailPage").then((m) => ({ default: m.RunDetailPage })));
const ClusterPage = lazy(() => import("./pages/ClusterPage").then((m) => ({ default: m.ClusterPage })));
const SettingsPage = lazy(() => import("./pages/SettingsPage").then((m) => ({ default: m.SettingsPage })));
const InsightsPage = lazy(() => import("./pages/InsightsPage").then((m) => ({ default: m.InsightsPage })));
const IntegrationsPage = lazy(() => import("./pages/IntegrationsPage").then((m) => ({ default: m.IntegrationsPage })));
const NotFoundPage = lazy(() => import("./pages/NotFoundPage").then((m) => ({ default: m.NotFoundPage })));

/** A Settings/System section route; sends viewers who may not open it to their landing. */
function SectionRoute({ viewer }: { viewer: Viewer }) {
  const location = useLocation();
  const moved = aliasRedirect(location.pathname, location.search);
  if (moved) return <Navigate to={moved} replace />;
  const s = sectionByPath(location.pathname);
  if (!s || !canOpenSection(s, viewer)) {
    const landing = settingsLanding(viewer);
    return <Navigate to={landing === location.pathname ? OVERVIEW_PATH : landing} replace />;
  }
  return <SettingsPage key={s.key} isAdmin={viewer.isAdmin} section={s.key} />;
}

/** `/` goes to the Overview, except that old shared Dashboard links (`/?sev=FAIL…`) open Findings. */
function RootRoute() {
  const location = useLocation();
  return <Navigate to={findingsRedirect(location.search) ?? OVERVIEW_PATH} replace />;
}

/** Signed out: `/` becomes `/login`; deep links keep their address so sign-in returns to them. */
function LoginRoute(props: ComponentProps<typeof LoginPage>) {
  const location = useLocation();
  if (location.pathname === "/") return <Navigate to={`/login${location.search}`} replace />;
  return <LoginPage {...props} />;
}

/** Old `/settings?tab=X` links (bookmarks, docs) keep working. */
function LegacySettingsRedirect({ viewer }: { viewer: Viewer }) {
  const location = useLocation();
  return <Navigate to={legacySettingsTarget(location.search, viewer)} replace />;
}

const APP_BASE_TITLE = "NCC Orchestrator v2";
const RUN_TOAST_KEY = "ncc-run-active";

type HealthStatePayload = {
  state: "ok" | "warn" | "err";
  label: string;
  authMode?: string;
};

function deriveHealthState(
  isError: boolean,
  data: { status?: string; auth_mode?: string } | undefined,
): HealthStatePayload {
  if (isError) return { state: "err", label: "API unreachable" };
  const status = data?.status;
  if (status === "ok") return { state: "ok", label: "API healthy", authMode: data?.auth_mode };
  if (status) return { state: "warn", label: `API ${status}`, authMode: data?.auth_mode };
  return { state: "warn", label: "Connecting…" };
}

/**
 * Keep `document.title` in sync with the page, API health and active-run state
 * ("● Findings · NCC Orchestrator v2"), so tabs, history and bookmarks say
 * where they lead and users notice issues even when the tab is in the
 * background.
 */
function useDocumentTitleSync(health: HealthStatePayload, runActive: boolean) {
  const { pathname } = useLocation();
  const page = pageTitle(pathname);
  useEffect(() => {
    let prefix = "";
    if (runActive) prefix = "● ";
    else if (health.state === "err") prefix = "⚠ ";
    document.title = `${prefix}${page ? `${page} · ` : ""}${APP_BASE_TITLE}`;
    return () => {
      document.title = APP_BASE_TITLE;
    };
  }, [health.state, runActive, page]);
}

const API_DOWN_TOAST_KEY = "ncc-api-unreachable";

/**
 * Tell the user when the dashboard cannot reach the API. The state itself
 * lives on the Status page; here a sticky notice appears once when the API stops
 * answering (with a Retry button) and is replaced by a short confirmation when it
 * is back, instead of a permanent indicator in the header.
 */
export function useApiReachabilityNotice(unreachable: boolean, retry: () => void) {
  const announced = useRef(false);
  const retryRef = useRef(retry);
  retryRef.current = retry;
  useEffect(() => {
    if (unreachable) {
      if (announced.current) return;
      announced.current = true;
      notify.error({
        key: API_DOWN_TOAST_KEY,
        message: "API unreachable",
        description: "This dashboard cannot reach the API server, so what you see may be out of date. It keeps trying every 10 seconds; the Status page has details.",
        duration: 0,
        btn: (
          <Button size="small" onClick={() => retryRef.current()}>
            Retry now
          </Button>
        ),
      });
      return;
    }
    if (announced.current) {
      announced.current = false;
      notify.close(API_DOWN_TOAST_KEY);
      notify.success({ message: "API reachable again", duration: 4 });
    }
  }, [unreachable]);
}

function BootstrapSplash({
  isError,
  onRetry,
  onSignIn,
}: {
  isError: boolean;
  onRetry: () => void;
  onSignIn: () => void;
}) {
  const [slow, setSlow] = useState(false);
  useEffect(() => {
    const t = window.setTimeout(() => setSlow(true), 6000);
    return () => window.clearTimeout(t);
  }, []);
  const showActions = slow || isError;
  return (
    <div
      style={{
        minHeight: "100vh",
        display: "flex",
        alignItems: "center",
        justifyContent: "center",
        padding: 24,
      }}
    >
      <div style={{ maxWidth: 420, width: "100%", textAlign: "center" }}>
        <DataLoader label="Connecting to the API" />
        <div style={{ marginTop: 16, fontWeight: 600 }}>Connecting to the API through this UI…</div>
        {showActions ? (
          <div style={{ marginTop: 16, textAlign: "left" }}>
            <Alert
              type="warning"
              showIcon
              title="The API did not answer in time"
              description="The UI may have restarted after a certificate change, or the API proxy is still coming up. Retry, or open sign-in."
              style={{ marginBottom: 12 }}
            />
            <div style={{ display: "flex", gap: 8, justifyContent: "center" }}>
              <Button type="primary" onClick={onRetry}>
                Retry
              </Button>
              <Button onClick={onSignIn}>Sign in</Button>
            </div>
          </div>
        ) : null}
      </div>
    </div>
  );
}

/**
 * Compact build chip for the brand block. Shows "v2.0.0" by default and a rich
 * tooltip with build date, stream, Go toolchain, and OS/arch. Useful when
 * users open support tickets — copy/pasting the tooltip captures the exact
 * binary in use.
 */
function BrandVersionTag({
  version,
  buildDate,
  stream,
  goVersion,
  os,
  arch,
}: {
  version?: string;
  buildDate?: string;
  stream?: string;
  goVersion?: string;
  os?: string;
  arch?: string;
}) {
  if (!version) {
    return <span className="brand-version">v2</span>;
  }
  const shortVersion = version.split("-")[0];
  const built = (() => {
    if (!buildDate || buildDate === "unknown") return "";
    return localDateKey(buildDate) || buildDate;
  })();
  const tooltip = (
    <div style={{ fontSize: 12, lineHeight: 1.5 }}>
      <div><strong>{version}</strong></div>
      {built ? <div>Built {built}</div> : null}
      {stream ? <div>Stream: {stream}</div> : null}
      {goVersion ? <div>Go: {goVersion}</div> : null}
      {os || arch ? <div>{[os, arch].filter(Boolean).join("/")}</div> : null}
    </div>
  );
  return (
    <Tooltip title={tooltip}>
      <span className="brand-version" aria-label={`API server ${version}`}>
        v{shortVersion}
      </span>
    </Tooltip>
  );
}

/** Format milliseconds as "5m 23s" / "1h 12m 4s" / "42s". Mirrors the helper
 *  used by the Settings → Runs section so the header pill reads the same way. */
function formatElapsedShort(ms: number): string {
  if (!Number.isFinite(ms) || ms < 0) return "0s";
  const totalSec = Math.floor(ms / 1000);
  const s = totalSec % 60;
  const m = Math.floor(totalSec / 60) % 60;
  const h = Math.floor(totalSec / 3600);
  if (h > 0) return `${h}h ${m}m ${s}s`;
  if (m > 0) return `${m}m ${s}s`;
  return `${s}s`;
}

function HeaderTriggerRunButton() {
  const queryClient = useQueryClient();
  const { canOperate } = useAuth();
  // Reads the shared /runs/active cache; the app-shell poller owns the timer.
  const active = useRunsActive();

  const isActive = Boolean(active.data?.active);
  const startMsRef = useRef<number | null>(null);
  const wasActiveRef = useRef<boolean | null>(null);

  // Tick once per second while active so the rendered "Running · Xs" label
  // updates smoothly even though the polled `active` data is only refreshed
  // every 3s. Mirrors RunsSection's elapsed-tick.
  const [, setElapsedTick] = useState(0);
  useEffect(() => {
    if (!isActive) return;
    const id = window.setInterval(() => setElapsedTick((n) => n + 1), 1000);
    return () => window.clearInterval(id);
  }, [isActive]);

  // Detect transitions and emit lifecycle toasts mirroring the Runs page.
  useEffect(() => {
    if (wasActiveRef.current === null) {
      // First poll: if a run was already in progress when the page loaded
      // (e.g. user refreshed mid-run), seed startMsRef from the API so the
      // header pill can display elapsed time without waiting for the next
      // transition.
      if (isActive && active.data?.started_at) {
        startMsRef.current = parseInstant(active.data.started_at)?.getTime() ?? null;
      }
      wasActiveRef.current = isActive;
      return;
    }
    const wasActive = wasActiveRef.current;
    if (isActive && !wasActive) {
      const startedAt = active.data?.started_at;
      startMsRef.current = startedAt ? (parseInstant(startedAt)?.getTime() ?? Date.now()) : Date.now();
    }
    if (!isActive && wasActive) {
      const elapsedMs = startMsRef.current ? Date.now() - startMsRef.current : 0;
      startMsRef.current = null;
      const errorText = (active.data?.last_error || "").trim();
      notify.close(RUN_TOAST_KEY);
      const seconds = Math.max(1, Math.round(elapsedMs / 1000));
      if (errorText) {
        notify.error({
          message: "Run failed",
          description: `${errorText.split(/\r?\n/)[0].slice(0, 200)} · Elapsed ${seconds}s`,
          duration: 10,
        });
      } else {
        notify.success({
          message: "Run completed",
          description: `Finished in ${seconds}s. Reports will refresh shortly.`,
          duration: 5,
        });
      }
      // Invalidate downstream queries so dashboards refresh.
      void queryClient.invalidateQueries({ queryKey: ["report-data"] });
      void queryClient.invalidateQueries({ queryKey: ["runs"] });
      void queryClient.invalidateQueries({ queryKey: ["artifacts"] });
    }
    wasActiveRef.current = isActive;
  }, [isActive, active.data, queryClient]);

  const triggerNow = async () => {
    if (isActive) {
      notify.warning({
        message: "A run is already in progress",
        description: "Wait for the current run to finish before triggering another",
      });
      return;
    }
    notify.loading({
      key: RUN_TOAST_KEY,
      message: "Starting run…",
      description: "Triggering an NCC run from the header",
    });
    try {
      const out = await api.runTrigger({ extra_args: [] });
      notify.loading({
        key: RUN_TOAST_KEY,
        message: "Run accepted",
        description: `PID ${out.pid} · Started ${
          out.started_at ? formatTime(out.started_at) : "just now"
        }. Live logs are on the Runs page.`,
      });
      startMsRef.current = out.started_at ? (parseInstant(out.started_at)?.getTime() ?? Date.now()) : Date.now();
      void active.refetch();
    } catch (e) {
      notify.close(RUN_TOAST_KEY);
      // If the backend rejected because a run is already in flight, render a
      // structured warning toast with the running run's start time, elapsed
      // duration, PID and runner log path instead of a generic error.
      if (e instanceof ApiError && e.status === 409 && e.data && typeof e.data === "object") {
        const d = e.data as Partial<RunConflictData>;
        const startedAt = d.started_at ? formatDateTime(d.started_at) : "—";
        const elapsed = d.elapsed_human || (d.elapsed_seconds != null ? `${d.elapsed_seconds}s` : "—");
        const lines: string[] = [
          `Started: ${startedAt}`,
          `Elapsed: ${elapsed}`,
        ];
        if (d.pid && d.pid > 0) lines.push(`PID: ${d.pid}`);
        if (d.overdue) lines.push("Status: exceeded expected duration");
        if (d.hint) lines.push(d.hint);
        notify.warning({
          message: "Cannot start another run — one is already in progress",
          description: lines.join(" · "),
          duration: 10,
        });
        void active.refetch();
        return;
      }
      notifyError(e, "Couldn't start the run");
    }
  };

  // Viewers (read-only role) cannot trigger runs, so hide the button entirely.
  if (!canOperate) return null;

  // While a run is active, show the processing-bars loader + live
  // elapsed time so the header matches the "Running · 5m 23s" pill rendered
  // on Settings → Runs. When idle, show the lightning bolt + "Trigger".
  const elapsedMs = isActive && startMsRef.current ? Date.now() - startMsRef.current : 0;
  const tooltipTitle = isActive
    ? `A run is currently in progress · ${formatElapsedShort(elapsedMs)} elapsed`
    : "Trigger NCC run with the active config";

  return (
    <Tooltip title={tooltipTitle}>
      <Button
        type={isActive ? "default" : "primary"}
        icon={isActive ? <BarsLoader /> : <ThunderboltOutlined />}
        onClick={triggerNow}
        disabled={isActive}
        className={`header-trigger-btn${isActive ? " header-trigger-btn-running" : ""}`}
      >
        {isActive ? `Running · ${formatElapsedShort(elapsedMs)}` : "Trigger"}
      </Button>
    </Tooltip>
  );
}

/** Header control showing the signed-in user, their role, and a logout action.
 *  Rendered only when interactive login is enabled. */
/** Theme choices as menu entries, with a tick on the selected one. */
function themeMenuItems(selected: AppThemeSelection) {
  return THEME_OPTIONS.map((opt) => ({
    key: `theme:${opt.value}`,
    label: opt.label,
    icon: opt.value === selected ? <CheckOutlined /> : <span className="ui-menu-icon-spacer" />,
  }));
}

function HeaderUserMenu({
  username,
  role,
  canChangePassword,
  selectedTheme,
  onTheme,
  onChangePassword,
  onManageTokens,
  onLogout,
  onLogoutEverywhere,
  onAbout,
  canSeeSetup,
  sessionEndsAt,
}: {
  /** When the session ends (epoch ms); null for sessions without a known end. */
  sessionEndsAt?: number | null;
  username: string;
  role: UserRole;
  canChangePassword: boolean;
  selectedTheme: AppThemeSelection;
  onTheme: (t: AppThemeSelection) => void;
  onChangePassword: () => void;
  onManageTokens: () => void;
  onLogout: () => void;
  onLogoutEverywhere: () => void;
  onAbout: () => void;
  canSeeSetup?: boolean;
}) {
  const items = [
    {
      key: "who",
      label: (
        <span>
          Signed in as <strong>{username || "user"}</strong>
          {sessionEndsAt ? <SessionTimeLeft expiresAt={sessionEndsAt} /> : null}
        </span>
      ),
      disabled: true,
    },
    { type: "divider" as const },
    { key: "theme", icon: <BgColorsOutlined />, label: "Theme", children: themeMenuItems(selectedTheme) },
    { key: "tokens", icon: <KeyOutlined />, label: "Personal access tokens" },
    ...(canChangePassword
      ? [{ key: "change-password", icon: <LockOutlined />, label: "Change password" }]
      : []),
    ...(canSeeSetup ? [{ key: "setup", icon: <RocketOutlined />, label: "Setup checklist" }] : []),
    { key: "about", icon: <InfoCircleOutlined />, label: "About NCC Orchestrator" },
    { type: "divider" as const },
    { key: "logout", icon: <LogoutOutlined />, label: "Sign out" },
    ...(canChangePassword
      ? [{ key: "logout-all", icon: <LogoutOutlined />, label: "Sign out everywhere", danger: true }]
      : []),
  ];
  return (
    <Dropdown
      placement="bottomRight"
      trigger={["click"]}
      menu={{
        items,
        onClick: ({ key }) => {
          if (key.startsWith("theme:")) onTheme(key.slice("theme:".length) as AppThemeSelection);
          else if (key === "logout") onLogout();
          else if (key === "logout-all") onLogoutEverywhere();
          else {
            // The menu item that was clicked is about to disappear. Put focus
            // back on the menu button first, so the dialog (or drawer) opened
            // below remembers it and gives focus back there when it closes.
            document.querySelector<HTMLElement>(".header-user-btn")?.focus();
            if (key === "change-password") onChangePassword();
            else if (key === "tokens") onManageTokens();
            else if (key === "about") onAbout();
            else if (key === "setup") openSetupChecklist();
          }
        },
      }}
    >
      <Button className="header-user-btn" icon={<UserOutlined />}>
        <span className="header-user-name">{username || "user"}</span>
        <span className="header-user-role">{role || "user"}</span>
      </Button>
    </Dropdown>
  );
}

export default function App() {
  const queryClient = useQueryClient();
  const { selectedTheme, setTheme } = useAppTheme();
  const themeLabel = THEME_OPTIONS.find((opt) => opt.value === selectedTheme)?.label ?? "Theme";

  const [forceLogin, setForceLogin] = useState(false);
  const meQuery = useQuery({
    queryKey: ["me"],
    queryFn: api.me,
    staleTime: 30_000,
    retry: 1,
    // Keep the session state fresh so the app maintains the logged-in view and
    // flips to the login screen promptly once the session expires. When a
    // session expiry is known, re-check shortly after it lapses (clamped so we
    // never poll faster than every 15s or slower than every 5 min).
    refetchInterval: (q) => {
      const data = q.state.data as MeData | undefined;
      if (!data?.login_enabled) return 5 * 60_000;
      const left = data.expires_in_sec;
      if (typeof left === "number") {
        return Math.min(5 * 60_000, Math.max(15_000, (left + 2) * 1000));
      }
      return 60_000;
    },
    refetchOnWindowFocus: true,
  });
  const me = meQuery.data as MeData | undefined;
  // When this session ends, measured from when /auth/me answered.
  const sessionEndsAt = me?.authenticated ? sessionDeadline(me, meQuery.dataUpdatedAt) : null;
  const loginEnabled = Boolean(me?.login_enabled);
  const authenticated = Boolean(me?.authenticated);
  const role: UserRole = (me?.role as UserRole) ?? "";
  // When login is disabled (single-user/token deployments) every visitor has
  // full access, matching the pre-RBAC behavior.
  const isAdmin = loginEnabled ? Boolean(me?.is_admin) : true;
  const canOperate = loginEnabled ? Boolean(me?.can_operate) : true;
  const authValue: AuthValue = { me: me ?? null, role, isAdmin, canOperate, loginEnabled, authenticated };
  const [changePwOpen, setChangePwOpen] = useState(false);
  const [tokensOpen, setTokensOpen] = useState(false);
  // Mount the (lazy) tokens dialog on first open and keep it, so closing animates.
  const [tokensMounted, setTokensMounted] = useState(false);
  if (tokensOpen && !tokensMounted) setTokensMounted(true);

  const handleLogout = async () => {
    try {
      await api.logout();
    } catch {
      // ignore; we clear client state regardless (cookies may already be gone)
    }
    // Drop every cached (authenticated) query so no stale data lingers, then do
    // a clean re-bootstrap. A hard navigation guarantees the UI returns to the
    // login screen regardless of any in-flight query or cached auth state.
    setLoginNotice({ type: "info", text: "You have been signed out." });
    queryClient.clear();
    resetUnauthorizedRedirect();
    window.location.assign("/login");
  };

  const handleLogoutEverywhere = async () => {
    try {
      await api.logoutAll();
      notify.success("Signed out of all sessions on every device.");
    } catch (e) {
      notifyError(e, "Couldn't sign out other sessions");
    }
    setLoginNotice({ type: "info", text: "You have been signed out on every device." });
    queryClient.clear();
    resetUnauthorizedRedirect();
    window.location.assign("/login");
  };

  useEffect(() => {
    setOnUnauthorized(() => {
      const previous = queryClient.getQueryData<MeData>(["me"]);
      if (previous?.authenticated) {
        setLoginNotice({ type: "warning", text: "Your session ended. Sign in again to continue where you left off." });
      }
      queryClient.setQueryData<MeData>(["me"], {
        authenticated: false,
        login_enabled: previous?.login_enabled ?? true,
        local_enabled: previous?.local_enabled ?? true,
        saml_enabled: previous?.saml_enabled ?? false,
        saml_label: previous?.saml_label,
        oidc_enabled: previous?.oidc_enabled,
        oidc_label: previous?.oidc_label,
        ldap_enabled: previous?.ldap_enabled,
      });
      void queryClient.cancelQueries();
      queryClient.removeQueries({
        predicate: (q) => q.queryKey[0] !== "me" && q.queryKey[0] !== "health",
      });
    });
    return () => setOnUnauthorized(undefined);
  }, [queryClient]);

  const healthQuery = useQuery({
    queryKey: ["health"],
    queryFn: api.health,
    // Poll faster while the API is not answering so the notice clears soon after it returns.
    refetchInterval: (query) => (query.state.status === "error" ? 10_000 : 30_000),
    staleTime: 15_000,
    retry: 1,
  });
  const healthState = deriveHealthState(
    healthQuery.isError,
    healthQuery.data as { status?: string; auth_mode?: string } | undefined,
  );

  // Don't fire authenticated data queries until we know the viewer may access
  // them: either login is disabled (single-user/token deployments) or the
  // session is authenticated. Otherwise polling endpoints like /runs/active
  // 401 on every tick before login and flood the browser console.
  const appReady = !meQuery.isLoading && (authenticated || !loginEnabled);
  const canSeeSettings = isAdmin || canOperate;

  // The old browser-local first-time setup modal kept its progress under
  // these keys; the server-derived setup checklist replaces it.
  useEffect(() => {
    try {
      for (const k of ["ux.firstSetup.status", "ux.firstSetup.pausedUntilMs", "ux.firstSetup.doneTabs", "ux.firstSetup.currentStep"]) {
        window.localStorage.removeItem(k);
      }
    } catch {
      // storage unavailable (private mode); nothing to clean
    }
  }, []);

  // The single /runs/active poller for the whole UI (see hooks/useRunsActive).
  const runActiveQuery = useRunsActivePoller(appReady);
  const runActive = Boolean((runActiveQuery.data as RunActiveData | undefined)?.active);
  const [aboutOpen, setAboutOpen] = useState(false);

  const healthRecord = healthQuery.data as
    | {
        version?: string;
        build_date?: string;
        stream?: string;
        go_version?: string;
        os?: string;
        arch?: string;
      }
    | undefined;

  useDocumentTitleSync(healthState, runActive);
  useApiReachabilityNotice(healthQuery.isError, () => void healthQuery.refetch());

  // Wait for /auth/me before routing. While it is in flight, login_enabled is
  // unknown (falsy), so rendering the app would mount Dashboard queries that
  // 401 and bounce /login → / forever. After 6s (or on error) offer Retry /
  // Sign in so a hung /me after Generate cert does not spin forever.
  if ((meQuery.isLoading || meQuery.isPending) && !forceLogin) {
    return (
      <BootstrapSplash
        isError={meQuery.isError}
        onRetry={() => void meQuery.refetch()}
        onSignIn={() => setForceLogin(true)}
      />
    );
  }

  // Login gate: when the backend requires login and this browser has no
  // authenticated session, show the full-screen login instead of the app.
  // A failed /me is treated as signed-out (not as "login disabled") so a 401
  // cannot open the dashboard.
  if ((loginEnabled || meQuery.isError || forceLogin) && !authenticated) {
    return (
      <LoginRoute
        localEnabled={me?.local_enabled ?? true}
        ldapEnabled={Boolean(me?.ldap_enabled)}
        samlEnabled={Boolean(me?.saml_enabled)}
        samlLabel={me?.saml_label}
        oidcEnabled={Boolean(me?.oidc_enabled)}
        oidcLabel={me?.oidc_label}
        bootstrapPending={Boolean(me?.bootstrap_pending)}
        apiUnreachable={meQuery.isError}
        onRetryBootstrap={() => {
          setForceLogin(false);
          void meQuery.refetch();
        }}
        onSuccess={() => {
          setForceLogin(false);
          resetUnauthorizedRedirect();
          void queryClient.invalidateQueries();
          void meQuery.refetch();
        }}
        onBootstrapReset={() => void meQuery.refetch()}
      />
    );
  }

  // Forced password-change gate: the bootstrap admin (and admin-reset accounts)
  // must set a new password before doing anything else.
  if (loginEnabled && authenticated && me?.must_change_password) {
    return (
      <ChangePasswordPage
        forced
        username={me?.username}
        offerRestore={Boolean(me?.is_admin && me?.bootstrap_pending)}
        onSuccess={() => {
          resetUnauthorizedRedirect();
          void queryClient.invalidateQueries();
          void meQuery.refetch();
        }}
      />
    );
  }

  // Sections are filtered by role in navigation.tsx: operators get the
  // operational ones, the secret-bearing ones stay admin-only, viewers none.
  const viewer: Viewer = { isAdmin, canOperate, loginEnabled };
  const signedIn = loginEnabled && authenticated;

  return (
    <AuthContext.Provider value={authValue}>
    <AppShell
      viewer={viewer}
      notice={appReady && isAdmin ? <UpdateBanner /> : null}
      brand={
        <BrandVersionTag
          version={healthRecord?.version}
          buildDate={healthRecord?.build_date}
          stream={healthRecord?.stream}
          goVersion={healthRecord?.go_version}
          os={healthRecord?.os}
          arch={healthRecord?.arch}
        />
      }
      actions={
        <>
          <CommandJump viewer={viewer} />
          {appReady && canSeeSettings ? <SetupHeaderButton /> : null}
          <HeaderTriggerRunButton />
          {signedIn ? (
            <HeaderUserMenu
              username={me?.username ?? ""}
              role={role}
              canChangePassword={Boolean(me?.is_local)}
              selectedTheme={selectedTheme}
              onTheme={setTheme}
              onChangePassword={() => setChangePwOpen(true)}
              onManageTokens={() => setTokensOpen(true)}
              onLogout={handleLogout}
              onLogoutEverywhere={handleLogoutEverywhere}
              onAbout={() => setAboutOpen(true)}
              canSeeSetup={appReady && canSeeSettings}
              sessionEndsAt={sessionEndsAt}
            />
          ) : (
            // No user menu without sign-in: theme and About get a small menu.
            <Dropdown
              placement="bottomRight"
              trigger={["click"]}
              menu={{
                items: [
                  { key: "theme", icon: <BgColorsOutlined />, label: `Theme: ${themeLabel}`, children: themeMenuItems(selectedTheme) },
                  { type: "divider" as const },
                  ...(appReady && canSeeSettings ? [{ key: "setup", icon: <RocketOutlined />, label: "Setup checklist" }] : []),
                  { key: "about", icon: <InfoCircleOutlined />, label: "About NCC Orchestrator" },
                ],
                onClick: ({ key }) => {
                  if (key === "about") setAboutOpen(true);
                  else if (key === "setup") openSetupChecklist();
                  else if (key.startsWith("theme:")) setTheme(key.slice("theme:".length) as AppThemeSelection);
                },
              }}
            >
              <Button aria-label="More options" title="More options" icon={<MoreOutlined />} className="header-icon-btn" />
            </Dropdown>
          )}
        </>
      }
    >
          <Suspense
            fallback={
              <div className="ui-route-loading">
                <DataLoader label="Loading page" />
              </div>
            }
          >
            <Routes>
              <Route path="/" element={<RootRoute />} />
              <Route path={OVERVIEW_PATH} element={<OverviewPage />} />
              <Route path="/findings" element={<FindingsPage />} />
              <Route path="/login" element={<Navigate to={OVERVIEW_PATH} replace />} />
              <Route path="/insights" element={<InsightsPage />} />
              <Route path="/integrations" element={<IntegrationsPage />} />
              <Route path="/integrations/:id" element={<IntegrationsPage />} />
              <Route path="/runs" element={<RunsPage />} />
              <Route path="/runs/:id" element={<RunDetailPage />} />
              <Route path="/clusters/:key" element={<ClusterPage />} />
              <Route path="/settings" element={<LegacySettingsRedirect viewer={viewer} />} />
              <Route path="/settings/:section" element={<SectionRoute viewer={viewer} />} />
              <Route path="/system/:section" element={<SectionRoute viewer={viewer} />} />
              <Route path="*" element={<NotFoundPage />} />
            </Routes>
          </Suspense>
      <ChangePasswordModal
        open={changePwOpen}
        onClose={() => setChangePwOpen(false)}
        onSuccess={() => {
          notify.success("Password changed.");
          void meQuery.refetch();
        }}
      />
      {tokensMounted ? (
        <Suspense fallback={null}>
          <PersonalTokensModal open={tokensOpen} onClose={() => setTokensOpen(false)} role={role} />
        </Suspense>
      ) : null}
      {loginEnabled && authenticated && !me?.must_change_password ? (
        <SessionIdleGuard
          onLogout={handleLogout}
          onStayLoggedIn={() => void meQuery.refetch()}
          expiresAt={sessionEndsAt}
        />
      ) : null}
      <AboutDialog
        open={aboutOpen}
        onClose={() => setAboutOpen(false)}
        build={{
          version: healthRecord?.version,
          buildDate: healthRecord?.build_date,
          stream: healthRecord?.stream,
          goVersion: healthRecord?.go_version,
          os: healthRecord?.os,
          arch: healthRecord?.arch,
        }}
      />
    </AppShell>
    </AuthContext.Provider>
  );
}
