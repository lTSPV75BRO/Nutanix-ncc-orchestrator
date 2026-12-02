export type Envelope<T> = {
  success: boolean;
  message?: string;
  data?: T;
  error?: string;
  error_code?: string;
  /** Set on errors; quote it to an administrator to find the matching log/audit line. */
  request_id?: string;
  /** On 429s (sign-in lockout, rate limit): seconds until a retry can succeed. */
  retry_after_seconds?: number;
};

export type HealthData = {
  status: string;
  runtime?: {
    mode?: "host" | "kubernetes" | string;
    kubernetes?: boolean;
    controller_managed_restart?: boolean;
    controller_managed_schedule?: boolean;
    immutable_updates?: boolean;
    pvc_storage?: boolean;
    namespace?: string;
    service_account?: boolean;
  };
  time: string;
  config_path: string;
  output_dir: string;
  log_dir?: string;
  token_file?: string;
  token_source?: string;
  auth_mode?: string;
  repo_root?: string;
  schedule_state?: string;
  orchestrator_bin?: string;
  orchestrator_cmd?: string;
  /** API server version, e.g. "2.0.0" or "2.0.0-<sha>". */
  version?: string;
  /** Build timestamp (RFC3339) injected via -ldflags at build time. */
  build_date?: string;
  /** Release stream, e.g. "Release", "Beta", "dev". */
  stream?: string;
  /** Go toolchain that built the binary. */
  go_version?: string;
  os?: string;
  arch?: string;
  /** Whether interactive login (local accounts or SAML) is enabled. */
  login_enabled?: boolean;
  local_login?: boolean;
  saml_enabled?: boolean;
  /** Name of the SAML identity provider on its sign-in button. */
  saml_label?: string;
  /** OpenID Connect sign-in is configured; oidc_label names the provider. */
  oidc_enabled?: boolean;
  oidc_label?: string;
  ldap_enabled?: boolean;
  /** Settings → Features "Opening title"; public so the sign-in page can honour it. */
  intro_title?: boolean;
  /** True when session cookies carry the Secure attribute (HTTPS or --cookie-secure). */
  cookie_secure?: boolean;
};

export type UserRole = "admin" | "operator" | "viewer" | "";

export type MeData = {
  authenticated: boolean;
  login_enabled: boolean;
  local_enabled: boolean;
  saml_enabled: boolean;
  saml_label?: string;
  oidc_enabled?: boolean;
  oidc_label?: string;
  ldap_enabled?: boolean;
  auth_mode?: string;
  /** True while the built-in admin still has its initial bootstrap password (unchanged). */
  bootstrap_pending?: boolean;
  username?: string;
  role?: UserRole;
  is_admin?: boolean;
  can_operate?: boolean;
  must_change_password?: boolean;
  /** True when the session is backed by a local password account (eligible for self-service password change). */
  is_local?: boolean;
  /** Effective session lifetime (seconds) configured for new logins. */
  session_ttl_sec?: number;
  /** When the current session expires (RFC3339), if authenticated via session. */
  expires_at?: string;
  /** Seconds remaining before the current session expires. */
  expires_in_sec?: number;
  /** False when the caller is confined to cluster groups (non-admin); true for admins/static tokens. */
  cluster_access_unrestricted?: boolean;
  /** When restricted, the clusters the caller may see/act on. */
  allowed_clusters?: string[];
  /** User's preferred run config path. */
  run_config_path?: string;
};

export type SessionPolicy = {
  ttl_sec: number;
  ttl_min: number;
  default_ttl_sec: number;
  min_sec: number;
  max_sec: number;
  source: "runtime" | "default";
};

export type LoginData = {
  username: string;
  role: UserRole;
  must_change_password?: boolean;
  expires_at: string;
  ttl_sec: number;
};

export type UserAccount = {
  username: string;
  role: UserRole;
  must_change_password?: boolean;
  created_at?: string;
  updated_at?: string;
};

export type PasswordResetRequest = {
  username: string;
  requested_at: string;
  client_ip?: string;
};

/** A personal access token's metadata (the secret is never returned after creation). */
export type PersonalToken = {
  id: string;
  name: string;
  owner: string;
  owner_local?: boolean;
  role: string;
  created_at?: string;
  expires_at?: string;
  last_used_at?: string;
  created_ip?: string;
};

/** Response from creating a personal access token; `token` is shown only once. */
export type CreatedToken = {
  id: string;
  name: string;
  role: string;
  token: string;
  created_at?: string;
  expires_at?: string;
};

/** The admin-managed HTTPS/TLS policy for the UI server (no private key is ever returned). */
export type TLSPolicy = {
  https_enabled: boolean;
  subject?: string;
  issuer?: string;
  not_before?: string;
  not_after?: string;
  dns_names?: string[];
  updated_at?: string;
  managed_by?: "stack" | "ingress";
  secret_name?: string;
  mutation_supported?: boolean;
  message?: string;
  fingerprint_sha256?: string;
  self_signed?: boolean;
};

/** Unauthenticated UI certificate metadata for login-page trust (no private key). */
export type PublicTLSInfo = {
  https_enabled: boolean;
  fingerprint_sha256?: string;
  subject?: string;
  issuer?: string;
  not_before?: string;
  not_after?: string;
  dns_names?: string[];
  self_signed?: boolean;
  cert_pem?: string;
  message?: string;
};

/** Response from enabling/disabling HTTPS — the stack restarts to apply it. */
export type TLSApplyResult = {
  tls: TLSPolicy;
  restarting: boolean;
  restart_required: boolean;
};

export type UpdatePhase =
  | "idle"
  | "backing_up"
  | "updating"
  | "restarting"
  | "done"
  | "error"
  | "supervised";

/** Live status of an in-app software update job. */
export type UpdateJob = {
  in_progress: boolean;
  phase: UpdatePhase;
  message?: string;
  error?: string;
  target_version?: string;
  backup_path?: string;
  /** The id of the upgrade handed over; the helper's job (UpdateStatus.upgrade) has the same id. */
  request_id?: string;
  started_at?: string;
  finished_at?: string;
};

/** GET /api/v1/settings/update/notice: the update banner, from a lookup cached for a day. */
export type UpdateNotice = {
  current_version: string;
  latest_version?: string;
  update_available: boolean;
  checked_at?: string;
  /** Settings → Features "Update checks" is off. */
  disabled?: boolean;
};

/** Result of GET /api/v1/settings/update (version check + current job). */
export type UpdateStatus = {
  current_version: string;
  latest_version?: string;
  latest_overall?: string;
  has_package?: boolean;
  update_available?: boolean;
  supported?: boolean;
  check_error?: string;
  /** The latest tag was found, but release assets were unavailable (usually API rate limiting). */
  check_degraded?: boolean;
  check_skipped?: string;
  /** When latest_version was looked up (a manual check or the daily one). */
  checked_at?: string;
  /** Settings → Features "Update checks" is off: no release lookup or install. */
  disabled?: boolean;
  raw?: string;
  job: UpdateJob;
  /** The running supervisor carries out upgrades (health checks, automatic rollback). */
  supervised_upgrades?: boolean;
  /** The supervisor's current or last upgrade (run/v2-upgrade-state.json). */
  upgrade?: UpgradeJob;
  /** The previous version that Roll back puts back, kept for 24 hours. */
  rollback?: RollbackOffer;
};

export type RollbackOffer = {
  /** The version that comes back. */
  to: string;
  /** The version installed now. */
  from: string;
  /** What is undone: an upgrade, an adoption (service definitions only) or `update` (programs). */
  of: "upgrade" | "adopt" | "update";
  until: string;
};

export type UpgradePhase =
  | "preflight"
  | "snapshot"
  | "installing"
  | "restarting"
  | "verifying"
  | "done"
  | "rolling_back"
  | "rolled_back"
  | "failed"
  // Phases of the update helper (and of the preparation for it).
  | "downloading"
  | "helper_install"
  | "helper_check"
  | "handover"
  | "staging"
  | "saving"
  | "stopping"
  | "swapping"
  | "migrating"
  | "starting"
  | "checking"
  | "restoring";

export type UpgradeJob = {
  id: string;
  phase: UpgradePhase;
  message: string;
  error?: string;
  target_version?: string;
  from_version?: string;
  to_version?: string;
  backup_path?: string;
  requested_by?: string;
  requested_at?: string;
  started_at: string;
  updated_at: string;
  finished_at?: string;
  resumed?: boolean;
  stale?: boolean;
  steps: { at: string; phase: UpgradePhase; message: string }[] | null;
  doctor?: { summary?: Record<string, number>; fixed?: string[]; failing?: string[]; error?: string };
  supervisor_restart_pending?: boolean;
  /** "adopt": same version, new service definitions. */
  action?: "upgrade" | "adopt" | "rollback";
  /** "helper": the update helper; "stage": preparation for it; none: the supervisor of an older release. */
  runner?: "stage" | "helper";
  /** What changed besides the programs (service definitions, configuration). */
  migrations?: string[];
  /** Until when the previous version can be put back. */
  rollback_until?: string;
};

/** GET /api/v1/settings/update/plan: what an upgrade would do. */
export type UpgradePlan = {
  current_version: string;
  target_version?: string;
  up_to_date?: boolean;
  service?: string;
  kind?: string;
  helper: "ready" | "missing" | "off" | "unavailable";
  problems?: string[];
  definitions?: string[];
  disk_needed_bytes?: number;
  disk_free_bytes?: number;
  rollback_to?: string;
  rollback_until?: string;
  rollback_of?: "upgrade" | "adopt" | "update";
  release_problem?: string;
  /** What was checked before anything happens. */
  checks?: { title: string; ok: boolean; detail?: string }[];
  /** Each service definition and what the upgrade does to it, with its diff. */
  changes?: { title: string; action: "unchanged" | "replace" | "merge" | "keep" | "create"; detail?: string; diff?: string }[];
  /** Definitions edited on this host, kept unless replace_edited. */
  edited?: number;
  replace_edited?: boolean;
  /** Programs replaced, and configuration files saved to be put back. */
  programs?: string[];
  config?: string[];
  /** Expected downtime, such as "under a minute". */
  downtime?: string;
};

/** One archive in the server-side backups directory. */
export type BackupEntry = {
  name: string;
  kind: "pre-update" | "manual" | "other";
  size: number;
  mod_time: string;
  rollback_candidate?: boolean;
  encrypted?: boolean;
  includes_stack?: boolean;
};

/** One check from POST /settings/backups/verify (v2-restore --verify-only). */
export type BackupVerifyCheck = {
  name: string;
  status: "pass" | "warn" | "fail";
  message: string;
};

/** The verify endpoint's report: checks, secret names (never values), versions. */
export type BackupVerifyReport = {
  archive: string;
  encrypted: boolean;
  backup_version?: string;
  running_version: string;
  created_at?: string;
  files: number;
  bytes: number;
  secrets: string[];
  checks: BackupVerifyCheck[];
  ok: boolean;
};

export type BackupScheduleState = {
  enabled: boolean;
  every: string;
  encrypt: boolean;
  retain: number;
  last_run_at?: string;
  last_status?: "ok" | "error";
  last_error?: string;
  last_file?: string;
  updated_at?: string;
};

export type BackupScheduleResponse = {
  schedule: BackupScheduleState;
  key_configured: boolean;
  next_run?: string;
};

export type NotificationEvents = {
  run_success?: boolean;
  run_failure?: boolean;
  policy_violations?: boolean;
};

export type SlackNotificationConfig = {
  enabled?: boolean;
  webhook_url?: string;
  channel?: string;
  username?: string;
};

export type WebhookNotificationConfig = {
  enabled?: boolean;
  url?: string;
};

export type EmailNotificationConfig = {
  enabled?: boolean;
  smtp_host?: string;
  smtp_port?: number;
  username?: string;
  password?: string;
  from?: string;
  to?: string;
};

export type QuietHoursConfig = {
  enabled?: boolean;
  start?: string;
  end?: string;
  timezone?: string;
  allow_failures?: boolean;
};

export type MaintenanceWindow = {
  start: string;
  end: string;
  note?: string;
};

export type NotificationThrottle = {
  dedup_window_sec?: number;
  min_interval_sec?: number;
};

export type DigestConfig = {
  enabled?: boolean;
  every?: string;
  last_sent_at?: string;
};

/** One channel of GET /api/v1/settings/notifications/status (runner and server deliveries). */
export type NotificationChannelStatus = {
  channel: "email" | "webhook" | "slack";
  enabled: boolean;
  state: "ok" | "failing" | "never";
  last_attempt_at?: string;
  last_success_at?: string;
  /** URL-redacted. */
  last_error?: string;
  /** Tries the last delivery took. */
  attempts?: number;
  /** "runner" (run reports) or "api" (alerts, digests, tests). */
  source?: string;
  event?: string;
  /** Undelivered messages waiting in notification-deadletter-dir. */
  dead_letters: number;
};

export type NotificationStatusResponse = {
  channels: NotificationChannelStatus[];
  dead_letter_configured: boolean;
  updated_at?: string;
};

export type NotificationDeliveryStatus = {
  last_attempt_at?: string;
  last_success_at?: string;
  last_event?: string;
  last_error?: string;
  success?: boolean;
  total_success?: number;
  total_failure?: number;
};

export type NotificationState = {
  enabled?: boolean;
  events?: NotificationEvents;
  slack?: SlackNotificationConfig;
  webhook?: WebhookNotificationConfig;
  email?: EmailNotificationConfig;
  quiet?: QuietHoursConfig;
  maintenance?: MaintenanceWindow[];
  throttle?: NotificationThrottle;
  digest?: DigestConfig;
  /** How the runner reports each run (config.yaml notify-digest / notify-on-regression). */
  run_reports?: { per_run?: boolean; only_on_regression?: boolean };
  last_delivery?: Record<string, NotificationDeliveryStatus>;
  updated_at?: string;
};

export type SSOConfig = {
  enabled: boolean;
  managed_by: "flags" | "runtime";
  sp_metadata_url?: string;
  root_url?: string;
  entity_id?: string;
  idp_metadata_url?: string;
  has_idp_metadata_xml?: boolean;
  username_attribute?: string;
  role_attribute?: string;
  role_map?: string;
  default_role?: string;
  allow_idp_initiated?: boolean;
  /** Name on the sign-in button ("Sign in with …"). */
  button_label?: string;
  sp_cert_pem?: string;
};

export type SSOConfigInput = {
  enabled: boolean;
  root_url: string;
  entity_id?: string;
  idp_metadata_xml?: string;
  idp_metadata_url?: string;
  username_attribute?: string;
  role_attribute?: string;
  role_map?: string;
  default_role?: string;
  allow_idp_initiated?: boolean;
  button_label?: string;
};

export type OIDCConfig = {
  enabled: boolean;
  issuer_url?: string;
  client_id?: string;
  has_client_secret?: boolean;
  root_url?: string;
  /** Callback URL to register with the provider (root URL + /api/v1/auth/oidc/callback). */
  redirect_url?: string;
  scopes?: string;
  username_claim?: string;
  groups_claim?: string;
  role_map?: string;
  default_role?: string;
  button_label?: string;
};

export type OIDCConfigInput = {
  enabled: boolean;
  issuer_url: string;
  client_id: string;
  /** Write-only; empty keeps the stored secret. */
  client_secret?: string;
  root_url: string;
  scopes?: string;
  username_claim?: string;
  groups_claim?: string;
  role_map?: string;
  default_role?: string;
  button_label?: string;
};

export type OIDCTestResult = {
  authorization_endpoint: string;
  token_endpoint: string;
  scopes_supported?: string[];
  claims_supported?: string[];
  pkce_s256: boolean;
  signing_algs?: string[];
};

export type LDAPConfig = {
  enabled: boolean;
  managed_by: "flags" | "runtime";
  url?: string;
  start_tls?: boolean;
  insecure_skip_verify?: boolean;
  has_ca_cert?: boolean;
  bind_dn?: string;
  has_bind_password?: boolean;
  base_dn?: string;
  user_filter?: string;
  username_attribute?: string;
  group_attribute?: string;
  role_map?: string;
  default_role?: string;
  /** Login domains the default directory claims (jdoe@suffix, NETBIOS\jdoe). */
  upn_suffixes?: string[];
  netbios_names?: string[];
  /** Further directories, each picked by the login name's domain. */
  profiles?: LDAPProfile[];
};

/** A named directory profile as returned by GET /settings/ldap (no secrets). */
export type LDAPProfile = {
  name: string;
  upn_suffixes: string[];
  netbios_names: string[];
  url: string;
  start_tls?: boolean;
  insecure_skip_verify?: boolean;
  has_ca_cert?: boolean;
  bind_dn?: string;
  has_bind_password?: boolean;
  base_dn: string;
  user_filter?: string;
  username_attribute?: string;
  group_attribute?: string;
  role_map?: string;
  default_role?: string;
};

export type LDAPProfileInput = {
  name: string;
  /** The stored name when renaming, so the stored secrets carry over. */
  previous_name?: string;
  upn_suffixes: string[];
  netbios_names?: string[];
  url: string;
  start_tls?: boolean;
  insecure_skip_verify?: boolean;
  /** Write-only. Omit to keep the stored CA; empty string clears it. */
  ca_cert_pem?: string;
  bind_dn?: string;
  /** Write-only. Omit to keep the stored secret; empty string clears it. */
  bind_password?: string;
  base_dn: string;
  user_filter?: string;
  username_attribute?: string;
  group_attribute?: string;
  role_map?: string;
  default_role?: string;
};

export type LDAPConfigInput = {
  enabled: boolean;
  url: string;
  start_tls?: boolean;
  insecure_skip_verify?: boolean;
  ca_cert_pem?: string;
  bind_dn?: string;
  /** Write-only. Omit (undefined) to keep the stored secret; empty string clears it. */
  bind_password?: string;
  base_dn: string;
  user_filter?: string;
  username_attribute?: string;
  group_attribute?: string;
  role_map?: string;
  default_role?: string;
  /** Omit to keep the stored values (older clients); [] clears. */
  upn_suffixes?: string[];
  netbios_names?: string[];
  profiles?: LDAPProfileInput[];
};

export type LDAPTestInput = LDAPConfigInput & {
  test_username: string;
  test_password: string;
};

export type LDAPTestResult = {
  username: string;
  /** The directory profile the login name was routed to ("default" or a profile name). */
  directory?: string;
  role: UserRole;
  groups?: string[];
};

export type ClusterGroup = {
  name: string;
  clusters?: string[];
  prism_centrals?: string[];
  local_users?: string[];
  ad_groups?: string[];
  ad_users?: string[];
};

export type PCCluster = {
  name: string;
  address: string;
};

export type PCDiscoverResult = {
  prism_central: string;
  count: number;
  clusters: PCCluster[];
};

export type DirectoryEntry = {
  type: "group" | "user";
  value: string;
  name: string;
  dn: string;
  upn?: string;
  /** The directory profile it came from; absent for the default directory. */
  directory?: string;
};

export type DirectorySearchResult = {
  ldap_enabled: boolean;
  results: DirectoryEntry[];
};

export type AuditLogEntry = {
  ts: string;
  action: string;
  success: boolean;
  path?: string;
  method?: string;
  client?: string;
  auth_mode?: string;
  user_agent?: string;
  /** Acting principal (set by withAuth-attributed entries). */
  user?: string;
  role?: string;
  /** How the request authenticated (personal-access-token, session-cookie, …). */
  auth?: string;
  /** Personal access token id when auth used a PAT. */
  pat_id?: string;
  /** Operator-supplied PAT label. */
  pat_name?: string;
  error?: string;
  error_code?: string;
  remediation?: string;
  channel?: string;
  mcp_tool?: string;
  client_kind?: string;
  ui_version?: string;
  ui_server_version?: string;
  ui_compromised?: boolean;
  /** Some auth-flow entries (login/password change) carry an explicit username. */
  username?: string;
  /** All other audit fields land here. */
  [key: string]: unknown;
};

export type BlockedUIVersion = {
  version: string;
  component?: string;
  reason: string;
  advisories?: string[];
  severity?: string;
  fixed_in?: string;
  builtin?: boolean;
};

export type UIVersionPolicy = {
  block_unversioned: boolean;
  builtin: BlockedUIVersion[];
  extra: BlockedUIVersion[];
  blocked: BlockedUIVersion[];
};

export type AuditLogData = {
  path: string;
  size: number;
  mod_time: string;
  limit: number;
  count: number;
  max_bytes: number;
  entries: AuditLogEntry[];
  filters: {
    action: string;
    failures: boolean;
  };
};

export type ConfigData = {
  path: string;
  content: string;
};

export type ConfigListItem = {
  path: string;
  resolved: string;
  exists: boolean;
  is_active?: boolean;
};

/** A run environment: runner settings laid over the main config. */
export type EnvironmentInfo = {
  name: string;
  description?: string;
  /** Repo-relative file, configs/environments/<name>.yaml. */
  path: string;
  /** Target mode from the file: "clusters" or "pc". */
  mode?: string;
  /** Clusters listed in the file (and its clusters-file); empty for Prism Central discovery. */
  clusters?: string[];
  cluster_count: number;
  prism_centrals?: string[];
  updated_at?: string;
  /** Set when the file can't be used (for example, it holds server settings). */
  error?: string;
};

export type EnvironmentListData = {
  items: EnvironmentInfo[];
  main_config: string;
  dir: string;
};

export type EnvironmentDetail = {
  name: string;
  path: string;
  content: string;
  info: EnvironmentInfo;
};

export type EnvironmentSchedule = {
  id: string;
  environment: string;
  enabled: boolean;
  /** 15m, 4h, 1d, 7d */
  every: string;
  /** HH:MM, server time, for whole-day intervals. */
  at?: string;
  created_at?: string;
  last_run_at?: string;
  last_run_id?: string;
  last_result?: string;
  next_run_at?: string;
};

export type EnvironmentScheduleData = {
  items: EnvironmentSchedule[];
  server_timezone?: string;
  utc_offset_min?: number;
};

export type ConfigListData = {
  items: ConfigListItem[];
  default_path?: string;
};

export type ConfigBatchOperation = {
  action: "add" | "update" | "remove" | "delete";
  path: string;
  content?: string;
};

export type ConfigBatchResult = {
  action: string;
  path: string;
  resolved?: string;
  exists?: boolean;
  ok: boolean;
  error?: string;
  validate_output?: string;
};

export type ConfigBatchData = {
  total: number;
  ok: number;
  failed: number;
  results: ConfigBatchResult[];
};

export type ConfigRelatedFileInfo = {
  key: string;
  path: string;
  resolved_path: string;
  exists: boolean;
  size?: number;
};

export type ConfigRelatedFilesData = {
  items: ConfigRelatedFileInfo[];
};

export type ConfigRelatedFileData = {
  key: string;
  path: string;
  resolved: string;
  exists: boolean;
  content: string;
};

export type ConfigRelatedFileBatchOperation = {
  action: "add" | "update" | "remove" | "delete";
  path: string;
  content?: string;
};

export type ConfigRelatedFileBatchResult = {
  action: string;
  path: string;
  key?: string;
  resolved?: string;
  exists?: boolean;
  ok: boolean;
  error?: string;
};

export type ConfigRelatedFilesBatchData = {
  total: number;
  ok: number;
  failed: number;
  results: ConfigRelatedFileBatchResult[];
};

export type ScheduleState = {
  type: string;
  action: string;
  cron?: string;
  every?: string;
  config: string;
  log_path?: string;
  with_lock?: boolean;
  task_name?: string;
  print_only: boolean;
  updated_at: string;
  /** The version the schedule was read at (Kubernetes: the CronJob resourceVersion; host: a hash of the saved file, "none" when nothing is saved). Sent back on save so a stale form cannot overwrite a newer change (409). */
  resource_version?: string;
};

/** PUT /api/v1/schedule result (host scheduler fields absent on Kubernetes). */
export type ScheduleSaveResult = {
  schedule?: ScheduleState;
  applied?: boolean;
  preview?: boolean;
  command?: string[];
  output?: string;
  apply_error?: string;
};

export type DiagnosticCheck = {
  id: string;
  title: string;
  category: string;
  status: "ok" | "warn" | "fail";
  message: string;
  hint?: string;
  fixed?: boolean;
  fix_message?: string;
  source: "orchestrator" | "api";
  disruptive?: boolean;
  duration_ms?: number;
  /** After a fix: whether the runner's read-only re-check passed. */
  verified?: boolean;
  /** Fixes of this check in the last 24 hours, this one included. */
  fixes_24h?: number;
  /** Fixed often enough that something keeps undoing the repair. */
  recurring?: boolean;
};

export type DiagnosticsData = {
  generated_at: string;
  fix_applied: boolean;
  overall: "ok" | "warn" | "fail";
  summary: { ok: number; warn: number; fail: number };
  checks: DiagnosticCheck[];
  auto_fix_loop?: boolean;
  orchestrator_error?: string;
  fix_history?: {
    fixed_ids?: string[];
    fixed_titles?: string[];
    count?: number;
  };
  guardrails?: {
    no_disruptive?: boolean;
    active_run_guard?: boolean;
    allow_disruptive_requested?: boolean;
    allow_disruptive_applied?: boolean;
  };
  verification_runs?: number;
  verified_stable?: boolean;
  /** Fixed checks that did not stay healthy on the last re-scan. */
  unresolved_ids?: string[];
  actionable?: {
    count?: number;
    auto_fixable?: number;
    manual_action?: number;
    disruptive_skipped?: number;
  };
};

export type HealHistoryEntry = {
  at: string;
  id: string;
  title: string;
  category: string;
  fix_message: string;
  verified?: boolean;
  status: string;
};

export type HealHistoryData = {
  entries: HealHistoryEntry[];
  total: number;
  by_check: { id: string; title: string; fixes_24h: number; fixes_7d: number; last: string; recurring: boolean }[];
  unverified_7d: number;
  recurring_after: number;
};

export type SupervisedChild = {
  name: string;
  state: "starting" | "running" | "backoff" | "cooldown" | "stopped";
  pid?: number;
  started_at?: string;
  restarts_total: number;
  restarts_in_window: number;
  next_start_at?: string;
  probe_failures: number;
  last_probe_at?: string;
  last_probe_ms?: number;
  last_probe_ok?: boolean;
  last_exit_at?: string;
  last_exit_reason?: "crashed" | "unhealthy" | "requested" | "port-in-use" | "start-failed";
  last_exit_detail?: string;
  last_exit_log_tail?: string[];
  probed: boolean;
};

export type SupervisorEvent = { at: string; child: string; event: string; detail?: string };

export type SupervisorState = {
  pid: number;
  version?: string;
  features?: string[];
  started_at: string;
  updated_at: string;
  policy: Record<string, string | number>;
  children: Record<string, SupervisedChild>;
  events: SupervisorEvent[] | null;
};

export type SupervisorData = {
  mode: "supervised" | "manual" | "kubernetes";
  running: boolean;
  pid?: number;
  message?: string;
  state?: SupervisorState;
  upgrade?: UpgradeJob;
};

export type PlatformData = {
  host: {
    os: string;
    arch: { binary: string; native?: string; emulated: boolean; known: boolean };
    cpus: number;
    gomaxprocs: number;
    go_version: string;
    memory: { total_bytes?: number; available_bytes?: number };
    cgroup: { cgroup_version?: number; memory_limit_bytes?: number; memory_usage_bytes?: number; cpu_limit?: number; oom_kills?: number };
    kubernetes: boolean;
    service_manager: string;
  };
  api_process: {
    pid: number;
    uptime_seconds: number;
    goroutines: number;
    heap_alloc_bytes: number;
    sys_bytes: number;
    gc_cycles: number;
    memory_limit: number;
    tuning: { memory_limit_bytes?: number; memory_limit_source: "GOMEMLIMIT" | "cgroup" | "none"; gomaxprocs: number };
    open_files?: number;
    file_limit_soft?: number;
    file_limit_hard?: number;
  };
};

export type AutoHealer = {
  id: string;
  title: string;
  description: string;
  state: "on" | "off" | "partial";
  detail?: string;
  how_to_change?: string;
  stats?: Record<string, unknown>;
};

export type ConfigDuplicate = {
  flat: string;
  paths: string[];
  winner: string;
  value: string;
  shadowed_values?: string[];
  differs: boolean;
};

export type ConfigMigrationResult = {
  config_path: string;
  layout: "empty" | "flat" | "nested" | "mixed";
  changed: boolean;
  applied: boolean;
  moved?: { from: string; to: string }[];
  duplicates?: ConfigDuplicate[];
  removed?: string[];
  kept_flat?: string[];
  backup?: string;
  content?: string;
  message: string;
};

/** One cluster's data age, from GET /api/v1/freshness. */
export type ClusterFreshness = {
  address: string;
  /** Newest run that tried the cluster. */
  last_checked_at: string;
  /** That run's result for the cluster. */
  ok: boolean;
  error?: string;
  error_class?: string;
  /** "" = main config. */
  environment?: string;
  /** Newest run that returned data; missing when none did. */
  last_success_at?: string;
  /** Newest consecutive runs that failed for it. */
  failed_runs?: number;
  fail_count: number;
  warn_count: number;
  err_count: number;
  health_score?: number;
};

export type ScheduleFreshness = {
  kind: "main" | "environment";
  id?: string;
  environment?: string;
  every: string;
  interval_s: number;
  last_run_at?: string;
  since?: string;
  overdue: boolean;
  missed_runs?: number;
  overdue_by_s?: number;
};

export type FreshnessData = {
  generated_at: string;
  clusters: ClusterFreshness[];
  schedules: ScheduleFreshness[];
  schedule_overdue: boolean;
};

export type ScheduleHealthData = {
  configured: boolean;
  saved?: boolean;
  installed?: boolean;
  state_file_exists?: boolean;
  task_name?: string;
  type?: string;
  action?: string;
  with_lock?: boolean;
  log_path?: string;
  lock_path?: string;
  last_updated_at?: string;
  last_run?: string;
  last_success?: string;
  last_error?: string;
  log_exists?: boolean;
  log_size?: number;
  log_mod_time?: string;
  detector?: string;
  install_check_error?: string;
  error?: string;
};

export type ArtifactInfo = {
  name: string;
  size: number;
  mod_time: string;
};

export type RunInfo = {
  id: string;
  path?: string;
  mod_time: string;
  has_index: boolean;
  source?: "history" | "summary" | "trigger";
  timestamp?: string;
  duration_s?: number;
  clusters_ok?: number;
  clusters_failed?: number;
  total_checks?: number;
  avg_health_score?: number;
  min_health_score?: number;
  fail_total?: number;
  warn_total?: number;
  err_total?: number;
  info_total?: number;
  exit_code?: number;
  success?: boolean;
  /** Explicit outcome from the API (v2.2.1+). */
  status?: "success" | "partial" | "failed" | "running" | "queued" | "pending" | "cancelled" | "triggered" | "trigger_failed" | "unknown";
  /** How `status` was derived: exit_code, legacy_summary, audit, or none. */
  status_source?: string;
  run_source?: string;
  /** Environment the run used; absent for the main config. */
  environment?: string;
  client?: string;
  user_agent?: string;
  auth_mode?: string;
};

// ActiveRunEntry is one queued or running entry in the concurrent run engine.
export type ActiveRunEntry = {
  id: string;
  status: "queued" | "running" | "done";
  group?: string;
  started_at: string;
  queued_at?: string;
  elapsed_sec?: number;
  pid?: number;
  clusters?: string[];
  skipped?: string[];
  skipped_owner?: Record<string, string>;
  all_clusters?: boolean;
  live_output?: string;
  /** 1-based position in the FIFO queue (queued runs only). */
  queue_position?: number;
  /** How the run was launched ("scheduled" | "manual" | "external"). */
  source?: string;
  /** True for runs not launched by the api-server (e.g. systemd-timer scheduled runs). */
  external?: boolean;
};

export type RunActiveData = {
  active: boolean;
  started_at: string;
  elapsed_seconds?: number;
  elapsed_human?: string;
  expected_deadline?: string;
  overdue?: boolean;
  pid?: number;
  last_error: string;
  last_output?: string;
  live_output?: string;
  runner_log?: string;
  output_dir: string;
  config_path: string;
  command?: string[];
  work_dir?: string;
  env?: Record<string, string>;
  // Concurrent run engine.
  runs?: ActiveRunEntry[];
  running_count?: number;
  queued_count?: number;
  max_concurrent?: number;
  /** Mean wall-clock duration of completed runs this process has seen (queue ETA basis). */
  avg_run_duration_sec?: number;
};

export type RunConflictData = {
  active: boolean;
  started_at: string;
  elapsed_seconds: number;
  elapsed_human: string;
  pid: number;
  config_path: string;
  runner_log: string;
  run_timeout: string;
  expected_deadline: string;
  overdue: boolean;
  hint: string;
  poll_endpoint: string;
};

export type RunCancelData = {
  run_id?: string;
  pid?: number;
  cancelled?: number;
  started_at?: string;
  elapsed_seconds?: number;
  elapsed_human?: string;
  poll_endpoint: string;
};

export type RunByIdData = {
  run: RunInfo;
  artifacts: Record<string, unknown>;
};

export type TriggerRunData = {
  run_id?: string;
  started?: boolean;
  queued?: boolean;
  queue_position?: number;
  started_at?: string;
  config_path?: string;
  used_password?: boolean;
  clusters?: string[];
  skipped_clusters?: string[];
  skipped_owner?: Record<string, string>;
  running_count?: number;
  // Legacy field (no longer populated; kept for backward compatibility).
  pid?: number;
  command?: string[];
};

export type PreflightCheck = {
  id: string;
  status: "pass" | "fail" | "warn";
  title: string;
  message: string;
  remediation_code?: string;
  hint?: string;
  output?: string;
};

export type RunPreflightData = {
  ok: boolean;
  failed: number;
  warn: number;
  config_path: string;
  checks: PreflightCheck[];
  actionableHints: string[];
};

export type RunnerLogData = {
  path: string;
  content: string;
  exists: boolean;
};

export type LogLevelName = "debug" | "info" | "warn" | "error";

/** One log the Logs page can show (GET /api/v1/logs). */
export type LogSource = {
  id: string;
  label: string;
  description: string;
  /** "json": one JSON object per line; "text": plain lines. */
  format: "json" | "text";
  /** Repo-relative files; the first is the current one. */
  files: string[] | null;
  admin_only: boolean;
};

export type LogSourcesData = {
  sources: LogSource[];
  /** The API server's current log level. */
  level: LogLevelName;
};

export type LogFileData = {
  source: string;
  path: string;
  content: string;
  exists: boolean;
  format: "json" | "text";
  size?: number;
  mod_time?: string;
  /** Only the end of the file was returned. */
  truncated?: boolean;
};

export type LoggingSettings = {
  level: LogLevelName;
  server_log?: string;
  runner_log?: string;
  persistence?: string;
};

/** State of the server's report cache (GET /api/v1/report/data `cache`). */
export type ReportCacheState = "cold" | "warm" | "refreshing" | "stale" | "failed";

export type ReportCacheInfo = {
  state: ReportCacheState;
  /** When the oldest part of the served report was built. */
  built_at?: string;
  /** Set while a newer report is being built. */
  refresh_started_at?: string;
  /** Why the last refresh failed (state "failed"). */
  last_error?: string;
  failed_at?: string;
  source_run_id?: string;
  source_run_time?: string;
  /** Set by the client when /report/data failed and the report was read from the saved files instead. */
  fallback?: boolean;
};

export type ReportData = {
  run_summary: unknown;
  ncc_summary_counts?: Record<string, number>;
  ncc_cluster_summary?: Array<Record<string, unknown>>;
  checks_snapshot: unknown;
  drilldown_diff: unknown;
  flaky_checks: unknown;
  regression_summary: unknown;
  slo_dashboard: unknown;
  policy_violations: string[];
  agg_rows?: unknown[];
  diff_flags?: Record<string, unknown>;
  flaky_keys?: Record<string, unknown>;
  cluster_links?: unknown[];
  artifact_links?: Record<string, string>;
  report_meta?: Record<string, unknown>;
  ncc_logs?: Array<{ name: string; path: string }>;
  /** Report cache state (absent from servers before v2.4.0). */
  cache?: ReportCacheInfo;
  pagination?: Record<
    string,
    {
      total: number;
      offset: number;
      limit: number;
      count: number;
      has_more: boolean;
    }
  >;
};

export type AlertSource = "NCC" | "PC";

export type ComponentStatus = {
  version?: string;
  status: string;
};

export type ComponentsData = {
  components: {
    orchestrator: ComponentStatus;
    "api-server": ComponentStatus;
    "ui-server": ComponentStatus;
    consistent: boolean;
    /** Which components differ from the API server, when not consistent. */
    message?: string;
  };
};

export type NCCDispositionEvent = {
  status: string;
  by: string;
  at: string;
  run_at?: string;
  note?: string;
  reason?: string;
};

export type NCCAlertEvent = {
  id: string;
  alert_id: string;
  correlation_key: string;
  type: string;
  at: string;
  actor: string;
  run_at?: string;
  from_state?: string;
  to_state?: string;
  from_severity?: string;
  to_severity?: string;
  note?: string;
  reason?: string;
  seq: number;
};

/** One NCC alert instance from the lifecycle store (GET /api/v1/alerts/ncc). */
export type NCCAlert = {
  id: string;
  finding_id: string;
  correlation_key: string;
  source: string;
  type: string;
  cluster: string;
  cluster_name?: string;
  check: string;
  severity?: string;
  state: "open" | "acknowledged" | "resolved";
  detection: "detected" | "not_detected" | "unknown";
  closed: boolean;
  closed_at?: string;
  close_reason?: "resolved_not_detected" | "recurred";
  first_seen_at?: string;
  first_seen_run?: string;
  last_seen_at?: string;
  last_seen_run?: string;
  not_detected_since_run?: string;
  acknowledged_at?: string;
  acknowledged_by?: string;
  resolved_at?: string;
  resolved_by?: string;
  resolved_run?: string;
  note?: string;
  reopened?: boolean;
  reopen_reason?: string;
  previous_id?: string;
  next_id?: string;
  created_at: string;
  updated_at: string;
  revision: number;
  legacy_migrated?: boolean;
  last_actor?: string;
  last_state_change_at?: string;
};

export type NCCAlertList = {
  items: NCCAlert[];
  count: number;
  next_cursor: string;
  last_run: string;
};

export type NCCAlertListQuery = {
  cluster?: string;
  check?: string;
  finding_id?: string;
  include_closed?: boolean;
  limit?: number;
  cursor?: string;
};

export type NCCAlertDetail = {
  alert: NCCAlert;
  events: NCCAlertEvent[];
  instances: Array<{ id: string; state: string; created_at: string; closed_at: string; close_reason: string }>;
};

export type NCCDisposition = {
  cluster: string;
  check: string;
  status: "acknowledged" | "resolved" | "reopened" | "";
  by: string;
  at: string;
  note?: string;
  run_at?: string;
  reason?: string;
  history?: NCCDispositionEvent[];
  /** Server-generated UUIDv4 of this alert instance (v2.2.1+). */
  id?: string;
  /** Stable identity of the underlying finding across runs and instances. */
  finding_id?: string;
  /** Whether the latest run that covered this cluster still reported the check. */
  detection?: "detected" | "not_detected" | "unknown";
  severity?: string;
  first_seen_at?: string;
  last_seen_at?: string;
};

export type FeatureFlags = {
  insights: boolean;
  pc_alerts: boolean;
  run_comparison: boolean;
  flaky_checks: boolean;
  slo: boolean;
  ncc_log_index: boolean;
  pc_discovery: boolean;
  alert_handling: boolean;
  self_heal: boolean;
  update_checks: boolean;
  intro_title: boolean;
};

export type NCCDispositionInput = {
  action: "acknowledge" | "resolve" | "reopen";
  note?: string;
  run_at?: string;
  cluster?: string;
  check?: string;
  items?: Array<{ cluster: string; check: string; id?: string }>;
};

export type PCAlertsData = {
  alerts: Array<Record<string, unknown>>;
  source: "PC";
  fetched_at?: string;
  cache_hit?: boolean;
  cache_ttl_s?: number;
  errors?: string[];
  configured?: boolean;
  cluster_map?: Record<string, { name?: string; address?: string; ext_id?: string }>;
};

export type TrendPoint = {
  timestamp: string;
  duration_s: number;
  clusters_ok: number;
  clusters_failed: number;
  total_checks: number;
  avg_health_score: number;
  min_health_score: number;
  fail_total: number;
  warn_total: number;
  err_total: number;
  info_total: number;
};

export type ReportTrendsData = {
  points: TrendPoint[];
  count: number;
  limit: number;
  report_source_dir: string;
};

/** One item of the server-derived setup checklist (GET /api/v1/onboarding). */
export type OnboardingStep = {
  id: string;
  title: string;
  description: string;
  done: boolean;
  /** An admin marked the step as not applicable; it counts toward progress. */
  skipped?: boolean;
  optional?: boolean;
  detail?: string;
  /** Settings tab where the step is completed. */
  tab: string;
  action_label: string;
  /** Operators cannot complete this step themselves. */
  admin_only?: boolean;
};

export type OnboardingStatus = {
  steps: OnboardingStep[];
  required_done: number;
  required_total: number;
  /** Required steps done or skipped, or an admin finished setup. */
  completed: boolean;
  /** An admin marked setup complete with steps left. */
  finished?: boolean;
  finished_at?: string;
  finished_by?: string;
  dismissed: boolean;
  dismissed_at?: string;
  dismissed_by?: string;
};

export type OnboardingUpdate = {
  dismissed?: boolean;
  finished?: boolean;
  skip_step?: string;
  unskip_step?: string;
};

/** One run option accepted in extra_args (GET /api/v1/runs/extra-args). */
export type ExtraArgOption = {
  flag: string;
  takes_value: boolean;
  label: string;
  help: string;
  example?: string;
  choices?: string[];
  multi?: boolean;
  path?: boolean;
  admin_only?: boolean;
  advanced?: boolean;
};

/** One file or run folder a retention rule would remove. */
export type RetentionPreviewItem = {
  path: string;
  name: string;
  bytes: number;
  modified?: string;
};

/** GET /api/v1/settings/retention/preview: one rule's settings and what is past it. */
export type RetentionPreviewRule = {
  id: "runs" | "artifacts" | "raw-logs" | string;
  title: string;
  dir: string;
  enabled: boolean;
  settings: Record<string, number>;
  count: number;
  bytes: number;
  items: RetentionPreviewItem[];
  error?: string;
};

export type RetentionPreview = {
  dry_run: boolean;
  generated_at: string;
  rules: RetentionPreviewRule[];
  total_count: number;
  total_bytes: number;
  errors?: string[];
};
