import React from "react";
import ReactDOM from "react-dom/client";
import {
  Activity,
  AlertTriangle,
  ArrowRight,
  ArrowDown,
  ArrowDownUp,
  ArrowUp,
  BarChart3,
  Bell,
  Building2,
  Check,
  ChevronDown,
  ClipboardCheck,
  Clock3,
  Download,
  Eye,
  Filter,
  Gauge,
  History,
  Inbox,
  Loader2,
  Lock,
  LogOut,
  Mail,
  Minus,
  Plus,
  RefreshCcw,
  Send,
  Search,
  Settings,
  Share2,
  ShieldCheck,
  SlidersHorizontal,
  Sparkles,
  Table2,
  X
} from "lucide-react";
import acquireLogoUrl from "./assets/acquire-logo-loader.svg";
import acquireSidebarLogoUrl from "./assets/acquire-logo-sidebar.svg";
import sleepBadgeUrl from "./assets/sleep-badge.svg";
import "./styles.css";

type AlertSection = "GOING_LIVE_SOON" | "NOT_LIVE" | "STOPPED_IMPRESSIONS" | "MISSING_OUR_REF" | "ENDED_BUT_IMPRESSIONS";
type PacingSection = "UNDERPACING" | "OVERSPENDING" | "UNDERSPENDING";
type Page = "margin" | "pacing:underpacing" | "pacing:overspending" | "pacing:underspending" | "alerts:going_live_soon" | "alerts:not_live" | "alerts:stopped_impressions" | "alerts:missing_our_ref" | "alerts:ended_but_impressions" | "qa:pacing_overview" | "qa:video_on_trademe" | "qa:missing_inclusion_list" | "tickets" | "trafficking" | "automation:runs" | "automation:job_details" | "reporting" | "admin";
type AnyRow = Record<string, string | number | boolean | null>;
type ApiEnvelope<T> = { rows: T[]; meta: Record<string, string> };
type OpsBootstrapEnvelope = { alerts: ApiEnvelope<AnyRow>; going_live_soon: ApiEnvelope<AnyRow>; margin: ApiEnvelope<AnyRow>; pacing: ApiEnvelope<AnyRow> };
type ReportPayload = {
  rows: AnyRow[];
  meta: Record<string, string>;
  report: {
    campaign: Record<string, string | number | boolean>;
    summary: Record<string, number>;
    channels: AnyRow[];
    trend: AnyRow[];
    line_items: AnyRow[];
  } | null;
};
type ReportCreateResponse = { token: string; job_number: string; share_url: string };
type ReportDateRange = { startDate: string; endDate: string };
type ApiRefreshOptions = { silent?: boolean };
type DataFreshnessPayload = { last_updated_at: string; last_data_date: string; source_table: string };
type DataFreshnessState = DataFreshnessPayload & { loading: boolean; error: string; refresh: () => Promise<void> };
type RowUpdater = (rows: AnyRow[]) => AnyRow[];
type SortDirection = "asc" | "desc";
type SortState = { key: string; direction: SortDirection } | null;
type UserInfo = { username: string; displayName: string; campaignIntelligenceAccess: boolean };
type MarginView = "Campaign" | "Advertiser" | "Line item";
type AutomationDefaults = {
  campaign_alert: {
    recipients: string;
    subject: string;
    dashboard_base_url: string;
    script: string;
  };
  daily_trafficking: {
    report_email_to: string;
    dry_run_mode: string;
    script: string;
  };
  trafficking_bigquery_sync: {
    table: string;
    buy_view: string;
    master_view: string;
    script: string;
  };
  qa_video_on_trademe: {
    subject_contains: string;
    table: string;
    script: string;
  };
  qa_missing_inclusion: {
    partner_id: string;
    sdf_version: string;
    table: string;
    script: string;
  };
  supermetrics_sync: {
    source: string;
    destination: string;
    script: string;
    job: string;
  };
};
type AutomationResult = {
  status: string;
  exit_code: number;
  output: string;
  started_at: string;
  finished_at: string;
};
type JobLookupType = "job_number" | "our_ref";
type IntelligenceStatus = "NEEDS_VERIFICATION" | "VERIFIED" | "REJECTED" | "SUPERSEDED";
type IntelligenceClaim = {
  claim_id: string;
  job_number: string;
  category: "DECISION" | "CHANGE" | "ACTION" | "DEADLINE" | "BLOCKER" | string;
  summary: string;
  detail?: string;
  status: IntelligenceStatus;
  confidence?: number;
  field_name?: string;
  current_value?: string;
  proposed_value?: string;
  item_status?: string;
  priority?: string;
  owner?: string;
  due_at?: string;
  evidence_excerpt?: string;
  reasoning?: string;
  first_seen_at?: string;
  last_confirmed_at?: string;
  supersedes_claim_id?: string;
  source_subject?: string;
  source_sender_name?: string;
  source_sender_email?: string;
  source_received_at?: string;
  source_web_link?: string;
};
type IntelligenceHistoryEvent = {
  event_id: string;
  claim_id: string;
  action: string;
  previous_status?: string;
  new_status?: string;
  previous_summary?: string;
  new_summary?: string;
  note?: string;
  actor: string;
  event_at: string;
};
type IntelligencePayload = {
  claims: IntelligenceClaim[];
  history: IntelligenceHistoryEvent[];
  actions: CampaignAction[];
  current_summary: Record<string, IntelligenceClaim[]>;
  meta: { job_number: string; claim_count: number; needs_verification: number; history_count: number; action_count: number };
};
type CampaignActionStatus = "NEEDS_VERIFICATION" | "OPEN" | "IN_PROGRESS" | "DONE" | "DISMISSED";
type CampaignAction = {
  action_id: string;
  claim_id: string;
  job_number: string;
  title: string;
  detail?: string;
  category: string;
  status: CampaignActionStatus;
  priority?: string;
  owner?: string;
  due_at?: string;
  confidence?: number;
  evidence_excerpt?: string;
  reasoning?: string;
  source_subject?: string;
  source_sender_name?: string;
  source_sender_email?: string;
  source_received_at?: string;
  source_web_link?: string;
  asana_task_gid?: string;
  asana_task_url?: string;
};
type ActionInboxPayload = {
  actions: CampaignAction[];
  meta: { total: number; needs_verification: number; open: number; done: number };
};
const TOKEN_KEY = "acquire_ops_token";
const ADMIN_USERNAME = "ashwin@acquirenz.com";
const DELIVERY_PACING_HELP = "Delivery pacing shows how the campaign is doing against expected delivery. A delivery pacing of 50% means that the campaign is only delivering 50% of the goal impressions/clicks/views that it should be delivering to hit the target. Delivery pacing should be above 100% to hit the campaign goal";
const OVERSPENDING_PACING_HELP = "Spend pacing compares cumulative actual spend with the line item's linear expected spend to date. Rows appear here once they are at least 3 days or 20% into the campaign, whichever comes first, and spend pacing is at least 120%.";
const UNDERSPENDING_PACING_HELP = "Spend pacing compares cumulative actual spend with the line item's linear expected spend to date. Rows appear here once they are at least 3 days or 20% into the campaign, whichever comes first, and spend pacing is 80% or less.";
const ALERT_SECTIONS: Array<{ key: AlertSection; page: Page; label: string }> = [
  { key: "GOING_LIVE_SOON", page: "alerts:going_live_soon", label: "Going live soon" },
  { key: "NOT_LIVE", page: "alerts:not_live", label: "Not live" },
  { key: "STOPPED_IMPRESSIONS", page: "alerts:stopped_impressions", label: "Stopped impressions" },
  { key: "MISSING_OUR_REF", page: "alerts:missing_our_ref", label: "Missing OUR_REF" },
  { key: "ENDED_BUT_IMPRESSIONS", page: "alerts:ended_but_impressions", label: "Ended but impressions" }
];
const PACING_SECTIONS: Array<{ key: PacingSection; page: Page; label: string }> = [
  { key: "UNDERPACING", page: "pacing:underpacing", label: "Underpacing" },
  { key: "OVERSPENDING", page: "pacing:overspending", label: "Overspending" },
  { key: "UNDERSPENDING", page: "pacing:underspending", label: "Underspending" }
];
const QA_SECTIONS: Array<{ page: Page; label: string }> = [
  { page: "qa:pacing_overview", label: "Overview" },
  { page: "qa:video_on_trademe", label: "Video on TradeMe" },
  { page: "qa:missing_inclusion_list", label: "Missing Inclusion List" }
];
const QA_VIDEO_TRADEME_ALERT_TYPE = "QA_VIDEO_ON_TRADEME";
const QA_MISSING_INCLUSION_ALERT_TYPE = "QA_MISSING_INCLUSION_LIST";
const MARGIN_VIEWS: MarginView[] = ["Campaign", "Advertiser", "Line item"];
const ALERT_PAGE_SIZE = 100;
const EMPTY_ALERT_COUNTS: Record<AlertSection, number> = {
  GOING_LIVE_SOON: 0,
  NOT_LIVE: 0,
  STOPPED_IMPRESSIONS: 0,
  MISSING_OUR_REF: 0,
  ENDED_BUT_IMPRESSIONS: 0
};
const API_CACHE = new Map<string, ApiEnvelope<AnyRow>>();
const DataFreshnessContext = React.createContext<DataFreshnessState>({
  last_updated_at: "",
  last_data_date: "",
  source_table: "",
  loading: true,
  error: "",
  refresh: async () => undefined
});
const OPS_LOADING_STAGES = [
  "Loading ops data",
  "Querying BigQuery",
  "Rolling up OUR_REFs",
  "Calculating margin",
  "Calculating pacing",
  "Checking snoozes",
  "Filtering alerts",
  "Preparing dashboard"
];
const REPORT_CHANNELS = [
  { name: "Display", intent: "Reach and verified attention", impressions: "20.7M", clicks: "149.3K", ctr: "0.72%", delivery: 108, trend: "+7.1%", tone: "good" },
  { name: "Video", intent: "Consideration and completion quality", impressions: "5.6M", clicks: "67.7K", ctr: "57.22% VCR", delivery: 92, trend: "-4.2%", tone: "watch" },
  { name: "Search", intent: "High-intent capture", impressions: "190.7K", clicks: "21.1K", ctr: "11.08%", delivery: 116, trend: "+15.9%", tone: "good" },
  { name: "Social", intent: "Demand creation and retargeting", impressions: "16.6M", clicks: "210.9K", ctr: "1.27%", delivery: 87, trend: "-3.6%", tone: "watch" },
  { name: "Native", intent: "Prospecting in-market readers", impressions: "832.9K", clicks: "13.6K", ctr: "1.63%", delivery: 124, trend: "+28.9%", tone: "good" },
  { name: "Audio", intent: "Incremental frequency", impressions: "431.9K", clicks: "784", ctr: "0.18%", delivery: 103, trend: "+9.9%", tone: "good" }
];
const REPORT_LINES = [
  { id: "33269", name: "Malaysia/Vietnam/Indonesia | Programmatic Video", channel: "Video", delivery: 243, tracking: 668, status: "Ahead", clicks: "51,616", vcr: "54.87%" },
  { id: "33543", name: "Specific Geo | Programmatic Video", channel: "Video", delivery: 107, tracking: 269, status: "On track", clicks: "13", vcr: "54.26%" },
  { id: "33396", name: "Geo-Targeted | Programmatic Video", channel: "Video", delivery: 188, tracking: 286, status: "Ahead", clicks: "58", vcr: "29.50%" },
  { id: "33003", name: "Fiji | Meta Remarketing", channel: "Social", delivery: 788, tracking: 885, status: "Ahead", clicks: "2,364", vcr: "26.89%" },
  { id: "33359", name: "NZ National", channel: "Social", delivery: 6, tracking: 6, status: "Behind", clicks: "243", vcr: "4.16%" },
  { id: "33318", name: "Fiji | Meta | Prospecting and Remarketing", channel: "Social", delivery: 66, tracking: 101, status: "Watch", clicks: "12,674", vcr: "4.15%" },
  { id: "33310", name: "AU selected locations | Meta Remarketing", channel: "Social", delivery: 65, tracking: 73, status: "Watch", clicks: "581", vcr: "-" },
  { id: "33204", name: "Geo-Targeted | YouTube", channel: "Video", delivery: 13, tracking: 126, status: "Behind", clicks: "0", vcr: "29.83%" },
  { id: "33347", name: "Specific Geo | Auckland, Gisborne and Waikato", channel: "Video", delivery: 51, tracking: 77, status: "Watch", clicks: "44", vcr: "16.14%" },
  { id: "33471", name: "National | Video - Retargeting", channel: "Video", delivery: 4, tracking: 25, status: "Behind", clicks: "55", vcr: "81.51%" },
  { id: "33486", name: "Specific Geo | Prog Video - Hero Videos", channel: "Video", delivery: 0, tracking: 1, status: "Tracking issue", clicks: "0", vcr: "8.29%" },
  { id: "32770", name: "Auckland | Programmatic Display", channel: "Display", delivery: 164, tracking: 184, status: "Ahead", clicks: "353", vcr: "40.41%" }
];
const REPORT_POINTS = [
  { day: "Sep 1", impressions: 2.94, clicks: 37.5 },
  { day: "Sep 2", impressions: 3.08, clicks: 40.6 },
  { day: "Sep 3", impressions: 3.06, clicks: 39.4 },
  { day: "Sep 4", impressions: 3.01, clicks: 36.5 },
  { day: "Sep 5", impressions: 2.98, clicks: 35.8 },
  { day: "Sep 6", impressions: 3.18, clicks: 40.4 },
  { day: "Sep 7", impressions: 3.08, clicks: 37.1 },
  { day: "Sep 8", impressions: 2.88, clicks: 29.1 },
  { day: "Sep 9", impressions: 2.86, clicks: 29.4 },
  { day: "Sep 10", impressions: 2.68, clicks: 29.7 },
  { day: "Sep 11", impressions: 2.72, clicks: 28.6 },
  { day: "Sep 12", impressions: 2.70, clicks: 30.8 },
  { day: "Sep 13", impressions: 2.71, clicks: 31.4 },
  { day: "Sep 14", impressions: 2.82, clicks: 31.2 },
  { day: "Sep 15", impressions: 2.64, clicks: 29.3 },
  { day: "Sep 16", impressions: 2.63, clicks: 27.4 },
  { day: "Sep 17", impressions: 2.55, clicks: 27.5 },
  { day: "Sep 18", impressions: 2.42, clicks: 25.8 },
  { day: "Sep 19", impressions: 2.34, clicks: 25.1 }
];
class ApiError extends Error {
  status: number;

  constructor(message: string, status: number) {
    super(message);
    this.status = status;
  }
}

function currency(value: unknown) {
  const number = Number(value || 0);
  return new Intl.NumberFormat("en-NZ", {
    style: "currency",
    currency: "NZD",
    maximumFractionDigits: 0
  }).format(number);
}

function unitCurrency(value: unknown) {
  const number = Number(value || 0);
  return new Intl.NumberFormat("en-NZ", {
    style: "currency",
    currency: "NZD",
    minimumFractionDigits: Math.abs(number) < 10 ? 2 : 0,
    maximumFractionDigits: 2
  }).format(number);
}

function currencyCode(value: unknown, code: unknown) {
  const number = Number(value || 0);
  const currencyCode = String(code || "NZD");
  try {
    return new Intl.NumberFormat("en-NZ", {
      style: "currency",
      currency: currencyCode,
      maximumFractionDigits: Math.abs(number) < 10 ? 2 : 0
    }).format(number);
  } catch {
    return `${num(number)} ${currencyCode}`;
  }
}

function costPerUnit(value: unknown, unit: unknown) {
  if (value === null || value === undefined || value === "") return "N/A";
  return `${unitCurrency(value)} ${String(unit || "CPU")}`;
}

function pct(value: unknown) {
  if (value === null || value === undefined || value === "") return "N/A";
  return `${(Number(value) * 100).toFixed(1)}%`;
}

function wholePct(value: unknown) {
  if (value === null || value === undefined || value === "") return "N/A";
  return `${Math.round(Number(value) * 100)}%`;
}

function num(value: unknown) {
  return new Intl.NumberFormat("en-NZ").format(Number(value || 0));
}

function compactNum(value: unknown) {
  return new Intl.NumberFormat("en-NZ", {
    notation: "compact",
    maximumFractionDigits: 1
  }).format(Number(value || 0));
}

function downloadCsv(filename: string, rows: AnyRow[]) {
  if (!rows.length) return;
  const headers = Object.keys(rows[0]);
  const csv = [
    headers.join(","),
    ...rows.map((row) =>
      headers
        .map((header) => {
          const raw = row[header] ?? "";
          return `"${String(raw).replaceAll('"', '""')}"`;
        })
        .join(",")
    )
  ].join("\n");
  const blob = new Blob([csv], { type: "text/csv;charset=utf-8" });
  const url = URL.createObjectURL(blob);
  const a = document.createElement("a");
  a.href = url;
  a.download = filename;
  a.click();
  URL.revokeObjectURL(url);
}

function rowsForCsv(
  rows: AnyRow[],
  columns: Array<[string, string]>,
  format: (key: string, value: unknown, row: AnyRow) => string
) {
  return rows.map((row) => Object.fromEntries(
    columns
      .filter(([key]) => key !== "__PROGRESS")
      .map(([key, label]) => [label, format(key, row[key], row)])
  ));
}

function LinkedCell(props: { href?: unknown; children: React.ReactNode }) {
  const href = String(props.href || "");
  if (!href) return <span>{props.children}</span>;
  return (
    <a className="table-link" href={href} target="_blank" rel="noreferrer">
      {props.children}
    </a>
  );
}

function todayInTimeZone(timeZone: string) {
  const parts = new Intl.DateTimeFormat("en-NZ", {
    timeZone,
    year: "numeric",
    month: "2-digit",
    day: "2-digit"
  }).formatToParts(new Date());
  const values = Object.fromEntries(parts.map((part) => [part.type, part.value]));
  return `${values.year}-${values.month}-${values.day}`;
}

function addDays(isoDate: string, offset: number) {
  if (!isoDate) return "";
  const date = new Date(`${isoDate}T00:00:00Z`);
  date.setUTCDate(date.getUTCDate() + offset);
  return date.toISOString().slice(0, 10);
}

function readReportDateRange(): ReportDateRange {
  const params = new URLSearchParams(window.location.search);
  return {
    startDate: params.get("start_date") || "",
    endDate: params.get("end_date") || ""
  };
}

function writeReportDateRange(range: ReportDateRange) {
  const url = new URL(window.location.href);
  if (range.startDate) url.searchParams.set("start_date", range.startDate);
  else url.searchParams.delete("start_date");
  if (range.endDate) url.searchParams.set("end_date", range.endDate);
  else url.searchParams.delete("end_date");
  window.history.replaceState(null, "", `${url.pathname}${url.search}${url.hash}`);
}

async function apiFetch<T>(path: string, options: RequestInit = {}): Promise<T> {
  const token = localStorage.getItem(TOKEN_KEY);
  const headers = new Headers(options.headers);
  headers.set("Content-Type", "application/json");
  if (token) headers.set("Authorization", `Bearer ${token}`);

  const response = await fetch(path, { ...options, headers });
  if (!response.ok) {
    const body = await response.json().catch(() => ({}));
    throw new ApiError(body.detail || `Request failed: ${response.status}`, response.status);
  }
  return response.json() as Promise<T>;
}

function invalidateApiCache(prefix: string) {
  for (const key of API_CACHE.keys()) {
    if (key.startsWith(prefix)) API_CACHE.delete(key);
  }
}

function pageToAlertType(page: Page): AlertSection | null {
  if (page === "alerts:not_live") return "NOT_LIVE";
  if (page === "alerts:stopped_impressions") return "STOPPED_IMPRESSIONS";
  if (page === "alerts:missing_our_ref") return "MISSING_OUR_REF";
  if (page === "alerts:ended_but_impressions") return "ENDED_BUT_IMPRESSIONS";
  return null;
}

function pageToPacingType(page: Page): PacingSection | null {
  if (page === "pacing:underpacing") return "UNDERPACING";
  if (page === "pacing:overspending") return "OVERSPENDING";
  if (page === "pacing:underspending") return "UNDERSPENDING";
  return null;
}

function buildAlertsPath(alertType: AlertSection, status: string, query: string, page: number) {
  const params = new URLSearchParams({
    alert_type: alertType,
    state: status,
    page: String(page),
    page_size: String(ALERT_PAGE_SIZE)
  });
  if (query.trim()) params.set("query", query.trim());
  return `/api/alerts?${params.toString()}`;
}

function currentReportToken() {
  const match = window.location.pathname.match(/^\/reports\/([^/]+)$/);
  return match ? decodeURIComponent(match[1]) : "";
}

function useApiRows<T extends AnyRow>(path: string, enabled = true) {
  const [rows, setRows] = React.useState<T[]>([]);
  const [meta, setMeta] = React.useState<Record<string, string>>({});
  const [loading, setLoading] = React.useState(enabled);
  const [hasLoaded, setHasLoaded] = React.useState(false);
  const hasLoadedRef = React.useRef(false);
  const [error, setError] = React.useState("");
  const refresh = React.useCallback(async () => {
    if (!enabled) {
      setRows([]);
      setMeta({});
      setLoading(false);
      hasLoadedRef.current = false;
      setHasLoaded(false);
      setError("");
      return;
    }
    setLoading(!hasLoadedRef.current);
    setError("");
    try {
      const data = await apiFetch<ApiEnvelope<T>>(path);
      API_CACHE.set(path, data as ApiEnvelope<AnyRow>);
      setRows(data.rows);
      setMeta(data.meta || {});
      hasLoadedRef.current = true;
      setHasLoaded(true);
    } catch (err) {
      setError(err instanceof Error ? err.message : "Unknown error");
    } finally {
      setLoading(false);
    }
  }, [enabled, path]);

  React.useEffect(() => {
    if (!enabled) {
      setRows([]);
      setMeta({});
      setLoading(false);
      hasLoadedRef.current = false;
      setHasLoaded(false);
      setError("");
      return;
    }
    const cached = API_CACHE.get(path) as ApiEnvelope<T> | undefined;
    if (cached) {
      setRows(cached.rows);
      setMeta(cached.meta || {});
      setLoading(false);
      hasLoadedRef.current = true;
      setHasLoaded(true);
      setError("");
      return;
    }
    void refresh();
  }, [enabled, path, refresh]);

  const updateRows = React.useCallback((updater: (rows: T[]) => T[]) => {
    setRows((currentRows) => updater(currentRows));
  }, []);

  return { rows, meta, loading, hasLoaded, error, refresh, updateRows };
}

function useDataFreshness(enabled: boolean): DataFreshnessState {
  const [payload, setPayload] = React.useState<DataFreshnessPayload>({
    last_updated_at: "",
    last_data_date: "",
    source_table: ""
  });
  const [loading, setLoading] = React.useState(enabled);
  const [error, setError] = React.useState("");

  const refresh = React.useCallback(async () => {
    if (!enabled) {
      setLoading(false);
      return;
    }
    setLoading(true);
    try {
      setPayload(await apiFetch<DataFreshnessPayload>("/api/data-freshness"));
      setError("");
    } catch (err) {
      setError(err instanceof Error ? err.message : "Freshness unavailable");
    } finally {
      setLoading(false);
    }
  }, [enabled]);

  React.useEffect(() => {
    void refresh();
    if (!enabled) return undefined;
    const interval = window.setInterval(() => void refresh(), 120_000);
    return () => window.clearInterval(interval);
  }, [enabled, refresh]);

  return { ...payload, loading, error, refresh };
}

function useOpsBootstrap(enabled: boolean) {
  const [alertRows, setAlertRows] = React.useState<AnyRow[]>([]);
  const [alertMeta, setAlertMeta] = React.useState<Record<string, string>>({});
  const [goingLiveSoonRows, setGoingLiveSoonRows] = React.useState<AnyRow[]>([]);
  const [goingLiveSoonMeta, setGoingLiveSoonMeta] = React.useState<Record<string, string>>({});
  const [marginRows, setMarginRows] = React.useState<AnyRow[]>([]);
  const [marginMeta, setMarginMeta] = React.useState<Record<string, string>>({});
  const [pacingRows, setPacingRows] = React.useState<AnyRow[]>([]);
  const [pacingMeta, setPacingMeta] = React.useState<Record<string, string>>({});
  const [loading, setLoading] = React.useState(enabled);
  const [hasLoaded, setHasLoaded] = React.useState(false);
  const hasLoadedRef = React.useRef(false);
  const [error, setError] = React.useState("");
  const [lastLoadedAt, setLastLoadedAt] = React.useState("");

  const refresh = React.useCallback(async (options: ApiRefreshOptions = {}) => {
    if (!enabled) {
      setAlertRows([]);
      setAlertMeta({});
      setGoingLiveSoonRows([]);
      setGoingLiveSoonMeta({});
      setMarginRows([]);
      setMarginMeta({});
      setPacingRows([]);
      setPacingMeta({});
      setLoading(false);
      hasLoadedRef.current = false;
      setHasLoaded(false);
      setError("");
      setLastLoadedAt("");
      return;
    }
    if (!options.silent) setLoading(!hasLoadedRef.current);
    setError("");
    try {
      const data = await apiFetch<OpsBootstrapEnvelope>("/api/dashboard/bootstrap");
      setAlertRows(data.alerts.rows);
      setAlertMeta(data.alerts.meta || {});
      setGoingLiveSoonRows(data.going_live_soon.rows);
      setGoingLiveSoonMeta(data.going_live_soon.meta || {});
      setMarginRows(data.margin.rows);
      setMarginMeta(data.margin.meta || {});
      setPacingRows(data.pacing.rows);
      setPacingMeta(data.pacing.meta || {});
      API_CACHE.set("/api/alerts/bootstrap", data.alerts);
      API_CACHE.set("/api/alerts/going-live-soon", data.going_live_soon);
      API_CACHE.set("/api/margin", data.margin);
      API_CACHE.set("/api/pacing", data.pacing);
      hasLoadedRef.current = true;
      setHasLoaded(true);
      setLastLoadedAt(new Date().toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" }));
    } catch (err) {
      setError(err instanceof Error ? err.message : "Unknown error");
    } finally {
      if (!options.silent) setLoading(false);
    }
  }, [enabled]);

  React.useEffect(() => {
    void refresh();
  }, [refresh]);

  React.useEffect(() => {
    if (!enabled) return undefined;
    const interval = window.setInterval(() => {
      void refresh({ silent: true });
    }, 120_000);
    return () => window.clearInterval(interval);
  }, [enabled, refresh]);

  const updateAlertRows = React.useCallback((updater: RowUpdater) => {
    setAlertRows((currentRows) => updater(currentRows));
  }, []);

  const updatePacingRows = React.useCallback((updater: RowUpdater) => {
    setPacingRows((currentRows) => updater(currentRows));
  }, []);

  const updateMarginRows = React.useCallback((updater: RowUpdater) => {
    setMarginRows((currentRows) => updater(currentRows));
  }, []);

  return {
    alerts: {
      rows: alertRows,
      meta: alertMeta,
      loading,
      hasLoaded,
      error,
      refresh,
      updateRows: updateAlertRows,
      lastLoadedAt
    },
    goingLiveSoon: {
      rows: goingLiveSoonRows,
      meta: goingLiveSoonMeta,
      loading,
      hasLoaded,
      error,
      refresh,
      updateRows: () => undefined,
      lastLoadedAt
    },
    margin: {
      rows: marginRows,
      meta: marginMeta,
      loading,
      hasLoaded,
      error,
      refresh,
      updateRows: updateMarginRows
    },
    pacing: {
      rows: pacingRows,
      meta: pacingMeta,
      loading,
      hasLoaded,
      error,
      refresh,
      updateRows: updatePacingRows
    }
  };
}

function normalizeAlertStatus(status: string) {
  return status === "SNOOZED" ? "ACTIVE" : status;
}

function isBlankSortValue(value: unknown) {
  return value === null || value === undefined || String(value).trim() === "";
}

function parseSortNumber(value: unknown) {
  const text = String(value).trim();
  if (!/^-?[$]?\d[\d,]*(\.\d+)?%?$/.test(text)) return null;
  const number = Number(text.replace(/[$,%]/g, ""));
  return Number.isFinite(number) ? number : null;
}

function parseSortDate(value: unknown) {
  const text = String(value).trim();
  if (!/^\d{4}-\d{2}-\d{2}/.test(text)) return null;
  const time = Date.parse(text);
  return Number.isFinite(time) ? time : null;
}

function compareSortValues(left: unknown, right: unknown) {
  const leftBlank = isBlankSortValue(left);
  const rightBlank = isBlankSortValue(right);
  if (leftBlank && rightBlank) return 0;
  if (leftBlank) return 1;
  if (rightBlank) return -1;

  const leftNumber = parseSortNumber(left);
  const rightNumber = parseSortNumber(right);
  if (leftNumber !== null && rightNumber !== null) return leftNumber - rightNumber;

  const leftDate = parseSortDate(left);
  const rightDate = parseSortDate(right);
  if (leftDate !== null && rightDate !== null) return leftDate - rightDate;

  return String(left).localeCompare(String(right), undefined, { numeric: true, sensitivity: "base" });
}

function sortRows(rows: AnyRow[], sort: SortState) {
  if (!sort) return rows;
  const direction = sort.direction === "asc" ? 1 : -1;
  return rows
    .map((row, index) => ({ row, index }))
    .sort((left, right) => {
      const leftBlank = isBlankSortValue(left.row[sort.key]);
      const rightBlank = isBlankSortValue(right.row[sort.key]);
      if (leftBlank && rightBlank) return left.index - right.index;
      if (leftBlank) return 1;
      if (rightBlank) return -1;
      const comparison = compareSortValues(left.row[sort.key], right.row[sort.key]);
      if (comparison !== 0) return comparison * direction;
      return left.index - right.index;
    })
    .map(({ row }) => row);
}

function nextSort(current: SortState, key: string): SortState {
  if (current?.key !== key) return { key, direction: "asc" };
  return { key, direction: current.direction === "asc" ? "desc" : "asc" };
}

function openAlertCounts(rows: AnyRow[]) {
  const counts: Record<AlertSection, number> = { ...EMPTY_ALERT_COUNTS };
  for (const row of rows) {
    const type = String(row.ALERT_TYPE || "") as AlertSection;
    if (type in counts && row.LIVE_ALERT_STATE === "OPEN") counts[type] += 1;
  }
  return counts;
}

function pacingAlertCounts(rows: AnyRow[]) {
  return {
    UNDERPACING: rows.filter((row) => row.PACING_BUCKET === "UNDERPACING").length,
    OVERSPENDING: rows.filter((row) => row.PACING_BUCKET === "OVERSPENDING").length,
    UNDERSPENDING: rows.filter((row) => row.PACING_BUCKET === "UNDERSPENDING").length
  };
}

function alertStateCounts(rows: AnyRow[]) {
  return {
    open: rows.filter((row) => row.LIVE_ALERT_STATE === "OPEN").length,
    snoozed: rows.filter((row) => row.LIVE_ALERT_STATE === "ACTIVE").length,
    dismissed: rows.filter((row) => row.LIVE_ALERT_STATE === "DISMISSED").length
  };
}

function qaOpenRowCount(rows: AnyRow[]) {
  return rows.filter((row) => String(row.QA_SNOOZE_STATE || "OPEN") === "OPEN").length;
}

function App() {
  const reportToken = currentReportToken();
  const publicReportPreview = Boolean(reportToken) || window.location.hash === "#report-preview";
  const ticketPreview = import.meta.env.DEV && window.location.hash === "#ticket-preview";
  const intelligencePreview = import.meta.env.DEV && window.location.hash === "#intelligence-preview";
  const [page, setPage] = React.useState<Page>("alerts:not_live");
  const [token, setToken] = React.useState(localStorage.getItem(TOKEN_KEY) || "");
  const [user, setUser] = React.useState<UserInfo | null>(null);
  const [alertsExpanded, setAlertsExpanded] = React.useState(true);
  const [pacingExpanded, setPacingExpanded] = React.useState(true);
  const [qaExpanded, setQaExpanded] = React.useState(true);
  const [automationExpanded, setAutomationExpanded] = React.useState(true);
  const alertsActive = page.startsWith("alerts:");
  const pacingActive = page.startsWith("pacing:");
  const qaActive = page.startsWith("qa:");
  const automationActive = page.startsWith("automation:");
  const activeAlertType = pageToAlertType(page);
  const activePacingType = pageToPacingType(page);
  const [alertQuery, setAlertQuery] = React.useState("");
  const [alertStatus, setAlertStatus] = React.useState("OPEN");
  const [alertPage, setAlertPage] = React.useState(1);
  const deferredAlertQuery = React.useDeferredValue(alertQuery);
  const dataFreshness = useDataFreshness(Boolean(token));
  const opsData = useOpsBootstrap(Boolean(token));
  const alertsData = opsData.alerts;
  const goingLiveSoonData = opsData.goingLiveSoon;
  const marginData = opsData.margin;
  const pacingData = opsData.pacing;
  const notLiveRefs = React.useMemo(() => new Set(alertsData.rows
    .filter((row) => {
      const state = String(row.LIVE_ALERT_STATE || "OPEN").toUpperCase();
      return row.ALERT_TYPE === "NOT_LIVE" && state !== "DISMISSED";
    })
    .map((row) => String(row.OUR_REF || ""))
    .filter(Boolean)
  ), [alertsData.rows]);
  const qaPacingOverviewData = useApiRows<AnyRow>("/api/qa/pacing-overview", Boolean(token));
  const qaVideoTrademeData = useApiRows<AnyRow>("/api/qa/video-on-trademe", Boolean(token));
  const qaMissingInclusionData = useApiRows<AnyRow>("/api/qa/missing-inclusion-list", Boolean(token));
  const opsCountsReady = alertsData.hasLoaded && marginData.hasLoaded && pacingData.hasLoaded;
  const opsBootstrapPending = (page === "margin" || alertsActive || pacingActive) && Boolean(token) && !opsData.alerts.hasLoaded && !opsData.alerts.error;
  const [opsLoaderDismissed, setOpsLoaderDismissed] = React.useState(!opsBootstrapPending);
  const showOpsBootstrapLoader = opsBootstrapPending || !opsLoaderDismissed;
  const alertCounts = React.useMemo(() => ({
    ...openAlertCounts(alertsData.rows),
    GOING_LIVE_SOON: goingLiveSoonData.rows.length
  }), [alertsData.rows, goingLiveSoonData.rows.length]);
  const pacingCounts = React.useMemo(() => pacingAlertCounts(pacingData.rows), [pacingData.rows]);
  const totalOpenAlerts = React.useMemo(
    () => ALERT_SECTIONS.reduce((total, section) => total + (alertCounts[section.key] || 0), 0),
    [alertCounts]
  );
  const totalPacingAlerts = React.useMemo(
    () => PACING_SECTIONS.reduce((total, section) => total + (pacingCounts[section.key] || 0), 0),
    [pacingCounts]
  );
  const qaCounts = React.useMemo<Partial<Record<Page, number>>>(() => ({
    "qa:video_on_trademe": qaVideoTrademeData.hasLoaded ? qaOpenRowCount(qaVideoTrademeData.rows) : undefined,
    "qa:missing_inclusion_list": qaMissingInclusionData.hasLoaded ? qaOpenRowCount(qaMissingInclusionData.rows) : undefined
  }), [qaVideoTrademeData.hasLoaded, qaVideoTrademeData.rows, qaMissingInclusionData.hasLoaded, qaMissingInclusionData.rows]);
  const qaCountReady = QA_SECTIONS.some((section) => qaCounts[section.page] !== undefined);
  const totalQaRows = QA_SECTIONS.reduce((total, section) => total + (qaCounts[section.page] || 0), 0);
  const isAdmin = user?.username.toLowerCase() === ADMIN_USERNAME;
  const canUseCampaignIntelligence = Boolean(user?.campaignIntelligenceAccess);

  React.useEffect(() => {
    if (opsBootstrapPending) {
      setOpsLoaderDismissed(false);
      return undefined;
    }
    if (opsLoaderDismissed) return undefined;
    const timeout = window.setTimeout(() => setOpsLoaderDismissed(true), 450);
    return () => window.clearTimeout(timeout);
  }, [opsBootstrapPending, opsLoaderDismissed]);

  React.useEffect(() => {
    if (!token) return;
    apiFetch<{ display_name?: string; username?: string; campaign_intelligence_access?: boolean }>("/api/auth/me")
      .then((me) => {
        const username = me.username || "";
        setUser({
          username,
          displayName: me.display_name || username || "User",
          campaignIntelligenceAccess: Boolean(me.campaign_intelligence_access)
        });
      })
      .catch(() => {
        localStorage.removeItem(TOKEN_KEY);
        setToken("");
        setUser(null);
      });
  }, [token]);

  React.useEffect(() => {
    setAlertPage(1);
  }, [activeAlertType, alertStatus, deferredAlertQuery]);

  if (publicReportPreview) {
    return <CampaignReportPage publicView reportToken={reportToken} />;
  }

  if (ticketPreview) {
    return <main className="workspace ticket-preview-shell"><TicketInboxPage /></main>;
  }

  if (intelligencePreview) {
    return <main className="workspace"><IntelligencePreviewPage /></main>;
  }

  if (!token) {
    return <Login onLogin={(nextToken, nextUser) => {
      localStorage.setItem(TOKEN_KEY, nextToken);
      setToken(nextToken);
      setUser(nextUser);
    }} />;
  }

  return (
    <DataFreshnessContext.Provider value={dataFreshness}>
      <div className="app-shell">
      <aside className="sidebar">
        <div className="brand-block">
          <img className="brand-logo" src={acquireSidebarLogoUrl} alt="Acquire" />
        </div>
        <nav className="nav-stack">
          <NavButton active={page === "margin"} icon={<Gauge size={18} />} label="Margin" onClick={() => setPage("margin")} />
          <div className={`nav-section ${pacingActive ? "active" : ""}`}>
            <button
              className={`nav-button nav-section-trigger ${pacingActive ? "active" : ""}`}
              onClick={() => {
                setPacingExpanded((current) => !current);
                if (!pacingActive) setPage("pacing:underpacing");
              }}
            >
              <Sparkles size={18} />
              <span>Pacing</span>
              {opsCountsReady && <span className="nav-count nav-count-parent">{num(totalPacingAlerts)}</span>}
              <ChevronDown className={`nav-chevron ${pacingExpanded ? "open" : ""}`} size={16} />
            </button>
            {pacingExpanded && (
              <div className="nav-subsection">
                {PACING_SECTIONS.map((section) => (
                  <button
                    key={section.key}
                    className={`nav-subbutton ${page === section.page ? "active" : ""}`}
                    onClick={() => setPage(section.page)}
                  >
                    <span>{section.label}</span>
                    {opsCountsReady && <span className="nav-count">{num(pacingCounts[section.key] || 0)}</span>}
                  </button>
                ))}
              </div>
            )}
          </div>
          <div className={`nav-section ${alertsActive ? "active" : ""}`}>
            <button
              className={`nav-button nav-section-trigger ${alertsActive ? "active" : ""}`}
              onClick={() => {
                setAlertsExpanded((current) => !current);
                if (!alertsActive) setPage("alerts:going_live_soon");
              }}
            >
              <Bell size={18} />
              <span>Alerts</span>
              {opsCountsReady && <span className="nav-count nav-count-parent">{num(totalOpenAlerts)}</span>}
              <ChevronDown className={`nav-chevron ${alertsExpanded ? "open" : ""}`} size={16} />
            </button>
            {alertsExpanded && (
              <div className="nav-subsection">
                {ALERT_SECTIONS.map((section) => (
                  <button
                    key={section.key}
                    className={`nav-subbutton ${page === section.page ? "active" : ""}`}
                    onClick={() => setPage(section.page)}
                  >
                    <span>{section.label}</span>
                    {opsCountsReady && <span className="nav-count">{num(alertCounts[section.key] || 0)}</span>}
                  </button>
                ))}
              </div>
            )}
          </div>
          <div className={`nav-section ${qaActive ? "active" : ""}`}>
            <button
              className={`nav-button nav-section-trigger ${qaActive ? "active" : ""}`}
              onClick={() => {
                setQaExpanded((current) => !current);
                if (!qaActive) setPage("qa:pacing_overview");
              }}
            >
              <ClipboardCheck size={18} />
              <span>QA</span>
              {qaCountReady && <span className="nav-count nav-count-parent">{num(totalQaRows)}</span>}
              <ChevronDown className={`nav-chevron ${qaExpanded ? "open" : ""}`} size={16} />
            </button>
            {qaExpanded && (
              <div className="nav-subsection">
                {QA_SECTIONS.map((section) => (
                  <button
                    key={section.page}
                    className={`nav-subbutton ${page === section.page ? "active" : ""}`}
                    onClick={() => setPage(section.page)}
                  >
                    <span>{section.label}</span>
                    {qaCounts[section.page] !== undefined && <span className="nav-count">{num(qaCounts[section.page])}</span>}
                  </button>
                ))}
              </div>
            )}
          </div>
          {canUseCampaignIntelligence && <NavButton active={page === "tickets"} icon={<Inbox size={18} />} label="Action inbox" onClick={() => setPage("tickets")} />}
          <NavButton active={page === "trafficking"} icon={<Table2 size={18} />} label="Trafficking" onClick={() => setPage("trafficking")} />
          <div className={`nav-section ${automationActive ? "active" : ""}`}>
            <button
              className={`nav-button nav-section-trigger ${automationActive ? "active" : ""}`}
              onClick={() => {
                setAutomationExpanded((current) => !current);
                if (!automationActive) setPage("automation:job_details");
              }}
            >
              <Activity size={18} />
              <span>Automation</span>
              <ChevronDown className={`nav-chevron ${automationExpanded ? "open" : ""}`} size={16} />
            </button>
            {automationExpanded && (
              <div className="nav-subsection">
                <button className={`nav-subbutton ${page === "automation:job_details" ? "active" : ""}`} onClick={() => setPage("automation:job_details")}>
                  <span>Job details</span>
                </button>
                <button className={`nav-subbutton ${page === "automation:runs" ? "active" : ""}`} onClick={() => setPage("automation:runs")}>
                  <span>Runs</span>
                </button>
              </div>
            )}
          </div>
          <NavButton active={page === "reporting"} icon={<BarChart3 size={18} />} label="Reporting beta" onClick={() => setPage("reporting")} />
          {isAdmin && <NavButton active={page === "admin"} icon={<Settings size={18} />} label="Admin" onClick={() => setPage("admin")} />}
        </nav>
        <div className="user-panel">
          <ShieldCheck size={16} />
          <span>{user?.displayName || "Signed in"}</span>
          <button className="icon-button" title="Sign out" onClick={() => {
            localStorage.removeItem(TOKEN_KEY);
            setToken("");
            setUser(null);
          }}>
            <LogOut size={16} />
          </button>
        </div>
      </aside>
      <main className="workspace">
        {showOpsBootstrapLoader && <OpsLoadingScreen complete={!opsBootstrapPending} />}
        {!showOpsBootstrapLoader && (
          <>
        {page === "margin" && <MarginPage {...marginData} notLiveRefs={notLiveRefs} />}
        {page === "pacing:underpacing" && activePacingType && <PacingPage pacingType={activePacingType} {...pacingData} />}
        {page === "pacing:overspending" && activePacingType && <PacingPage pacingType={activePacingType} {...pacingData} />}
        {page === "pacing:underspending" && activePacingType && <PacingPage pacingType={activePacingType} {...pacingData} />}
        {page === "alerts:going_live_soon" && <GoingLiveSoonPage {...goingLiveSoonData} />}
        {page === "alerts:not_live" && activeAlertType && <AlertsPage alertType={activeAlertType} {...alertsData} query={alertQuery} setQuery={setAlertQuery} status={alertStatus} setStatus={setAlertStatus} page={alertPage} setPage={setAlertPage} />}
        {page === "alerts:stopped_impressions" && activeAlertType && <AlertsPage alertType={activeAlertType} {...alertsData} query={alertQuery} setQuery={setAlertQuery} status={alertStatus} setStatus={setAlertStatus} page={alertPage} setPage={setAlertPage} />}
        {page === "alerts:missing_our_ref" && activeAlertType && <AlertsPage alertType={activeAlertType} {...alertsData} query={alertQuery} setQuery={setAlertQuery} status={alertStatus} setStatus={setAlertStatus} page={alertPage} setPage={setAlertPage} />}
        {page === "alerts:ended_but_impressions" && activeAlertType && <AlertsPage alertType={activeAlertType} {...alertsData} query={alertQuery} setQuery={setAlertQuery} status={alertStatus} setStatus={setAlertStatus} page={alertPage} setPage={setAlertPage} />}
        {page === "qa:pacing_overview" && <PacingPage pacingType="UNDERPACING" title="Overview" subtitle="OUR_REF-level pacing for all active rows, rolled up across data sources with one row per reference." downloadFilename="pacing-overview.csv" cachePath="/api/qa/pacing-overview" filterBucket={false} {...qaPacingOverviewData} />}
        {page === "qa:video_on_trademe" && <QaVideoOnTrademePage {...qaVideoTrademeData} />}
        {page === "qa:missing_inclusion_list" && <QaMissingInclusionListPage {...qaMissingInclusionData} />}
        {page === "tickets" && canUseCampaignIntelligence && <TicketInboxPage />}
        {page === "trafficking" && <PlaceholderPage title="Trafficking to Asana" body="The next migration slice will bring the Gmail fetch, parse preview, Asana dedupe check, and dry-run downloads into this interface." />}
        {page === "automation:job_details" && <JobDetailsPage canUseCampaignIntelligence={canUseCampaignIntelligence} />}
        {page === "automation:runs" && <PlaceholderPage title="Automation Runs" body="Manual automation triggers should run as background jobs with live status and logs, instead of blocking the interface." />}
        {page === "reporting" && <ReportingBetaPage />}
        {page === "admin" && <AdminPage isAdmin={isAdmin} />}
          </>
        )}
      </main>
      </div>
    </DataFreshnessContext.Provider>
  );
}

function OpsLoadingScreen({ complete }: { complete: boolean }) {
  const [stageIndex, setStageIndex] = React.useState(0);
  const [stageProgress, setStageProgress] = React.useState(0);
  const activeStage = OPS_LOADING_STAGES[stageIndex] || OPS_LOADING_STAGES[0];

  React.useEffect(() => {
    if (complete) {
      setStageIndex(OPS_LOADING_STAGES.length - 1);
      setStageProgress(100);
      return undefined;
    }
    const interval = window.setInterval(() => {
      setStageProgress((currentProgress) => {
        const isFinalStage = stageIndex >= OPS_LOADING_STAGES.length - 1;
        const ceiling = isFinalStage ? 94 : 100;
        const nextProgress = Math.min(ceiling, currentProgress + 4);
        if (nextProgress >= 100 && !isFinalStage) {
          setStageIndex((currentStage) => Math.min(currentStage + 1, OPS_LOADING_STAGES.length - 1));
          return 0;
        }
        return nextProgress;
      });
    }, 90);
    return () => window.clearInterval(interval);
  }, [complete, stageIndex]);

  return (
    <section className="ops-loading-screen" role="status" aria-live="polite">
      <div className="ops-loading-logo" aria-hidden="true">
        <img className="ops-loading-logo-base" src={acquireLogoUrl} alt="" />
        <img className="ops-loading-logo-fill" src={acquireLogoUrl} alt="" />
      </div>
      <p>{activeStage} ({stageProgress}%)</p>
    </section>
  );
}

function Login({ onLogin }: { onLogin: (token: string, user: UserInfo) => void }) {
  const [username, setUsername] = React.useState("");
  const [password, setPassword] = React.useState("");
  const [error, setError] = React.useState("");
  const [loading, setLoading] = React.useState(false);

  async function submit(event: React.FormEvent) {
    event.preventDefault();
    setLoading(true);
    setError("");
    try {
      const response = await apiFetch<{ token: string; display_name: string; username: string }>("/api/auth/login", {
        method: "POST",
        body: JSON.stringify({ username, password })
      });
      onLogin(response.token, {
        username: response.username,
        displayName: response.display_name || response.username,
        campaignIntelligenceAccess: false
      });
    } catch (err) {
      setError(err instanceof Error ? err.message : "Login failed");
    } finally {
      setLoading(false);
    }
  }

  return (
    <div className="login-screen">
      <form className="login-panel" onSubmit={submit}>
        <div className="login-mark"><Lock size={22} /></div>
        <h1>Acquire Ops</h1>
        <p>Fast dashboards for margin, alerts, and trafficking workflows.</p>
        <label>
          Username
          <input value={username} onChange={(event) => setUsername(event.target.value)} autoComplete="username" />
        </label>
        <label>
          Password
          <input value={password} onChange={(event) => setPassword(event.target.value)} type="password" autoComplete="current-password" />
        </label>
        {error && <div className="error-line">{error}</div>}
        <button className="primary-button" type="submit" disabled={loading}>
          {loading ? <Loader2 className="spin" size={16} /> : <ShieldCheck size={16} />}
          Sign in
        </button>
      </form>
    </div>
  );
}

function NavButton(props: { active: boolean; icon: React.ReactNode; label: string; onClick: () => void }) {
  return (
    <button className={`nav-button ${props.active ? "active" : ""}`} onClick={props.onClick}>
      {props.icon}
      <span>{props.label}</span>
    </button>
  );
}

function fallbackReportPayload(): ReportPayload {
  return {
    rows: [],
    meta: {
      source_table: "mock",
      job_number: "9054"
    },
    report: {
      campaign: {
        JOB_NUMBER: "9054",
        CAMPAIGN_NAME: "Campaign Name",
        ADVERTISER_NAME: "Client",
        START_DATE: "2026-09-01",
        END_DATE: "2026-09-19",
        HAS_VIDEO: true
      },
      summary: {
        IMPRESSIONS: 53240000,
        CLICKS: 604200,
        CTR: 0.0113,
        VIDEO_COMPLETIONS: 16180000,
        VIDEO_COMPLETION_RATE: 0.3039,
        BOOKED_UNITS: 100,
        ACTUAL_DELIVERY: 104
      },
      channels: REPORT_CHANNELS.map((channel) => ({
        PROPERTY_NAME: channel.name,
        IMPRESSIONS: Number(channel.impressions.replace(/[MK]/g, "")) * (channel.impressions.includes("M") ? 1000000 : 1000),
        CLICKS: Number(channel.clicks.replace(/[K]/g, "")) * (channel.clicks.includes("K") ? 1000 : 1),
        CTR: Number(channel.ctr.replace(/[^0-9.]/g, "")) / 100,
        VIDEO_COMPLETION_RATE: channel.ctr.includes("VCR") ? Number(channel.ctr.replace(/[^0-9.]/g, "")) / 100 : 0,
        DELIVERY_TO_GOAL_RATIO: channel.delivery / 100,
        LINE_ITEM_COUNT: 1
      })),
      trend: REPORT_POINTS.map((point) => ({
        DATE: point.day,
        IMPRESSIONS: point.impressions * 1000000,
        CLICKS: point.clicks * 1000
      })),
      line_items: REPORT_LINES.map((line) => ({
        OUR_REF: line.id,
        LINE_ITEM_NAME: line.name,
        PROPERTY_NAME: line.channel,
        START_DATE: "2026-09-01",
        END_DATE: "2026-09-19",
        BOOKED_UNITS: 100000,
        IMPRESSIONS: Number(line.clicks.replace(/,/g, "")) * 100,
        CLICKS: Number(line.clicks.replace(/,/g, "")),
        CTR: 0.0113,
        VIDEO_COMPLETION_RATE: line.vcr === "-" ? 0 : Number(line.vcr.replace("%", "")) / 100,
        TIME_PROGRESS_RATIO: 0.62,
        DELIVERY_TO_GOAL_RATIO: line.delivery / 100,
        DELIVERY_PACING_RATIO: line.delivery / 100,
        STATUS: line.status
      }))
    }
  };
}

function useReportPayload(reportToken: string, dateRange: ReportDateRange) {
  const [payload, setPayload] = React.useState<ReportPayload>(() => fallbackReportPayload());
  const [loading, setLoading] = React.useState(Boolean(reportToken));
  const [error, setError] = React.useState("");

  const refresh = React.useCallback(async () => {
    if (!reportToken) {
      setPayload(fallbackReportPayload());
      setLoading(false);
      setError("");
      return;
    }
    setLoading(true);
    setError("");
    try {
      const params = new URLSearchParams();
      if (dateRange.startDate) params.set("start_date", dateRange.startDate);
      if (dateRange.endDate) params.set("end_date", dateRange.endDate);
      const suffix = params.toString() ? `?${params.toString()}` : "";
      const nextPayload = await apiFetch<ReportPayload>(`/api/reports/${encodeURIComponent(reportToken)}${suffix}`);
      setPayload(nextPayload);
    } catch (err) {
      setError(err instanceof Error ? err.message : "Report failed to load");
    } finally {
      setLoading(false);
    }
  }, [dateRange.endDate, dateRange.startDate, reportToken]);

  React.useEffect(() => {
    void refresh();
  }, [refresh]);

  return { payload, loading, error, refresh };
}

function ReportingBetaPage() {
  const [modalOpen, setModalOpen] = React.useState(false);
  const [jobNumber, setJobNumber] = React.useState("9054");
  const [reportLink, setReportLink] = React.useState<ReportCreateResponse | null>(null);
  const [reportLoading, setReportLoading] = React.useState(false);
  const [reportError, setReportError] = React.useState("");
  const localReportUrl = reportLink ? `${window.location.origin}/reports/${reportLink.token}` : "";

  async function generateReport(event?: React.FormEvent) {
    event?.preventDefault();
    setReportLoading(true);
    setReportError("");
    try {
      const nextReportLink = await apiFetch<ReportCreateResponse>("/api/reports", {
        method: "POST",
        body: JSON.stringify({ job_number: jobNumber })
      });
      setReportLink(nextReportLink);
      setJobNumber(nextReportLink.job_number);
      setModalOpen(false);
    } catch (err) {
      setReportError(err instanceof Error ? err.message : "Report link failed to generate");
    } finally {
      setReportLoading(false);
    }
  }

  return (
    <section className="reporting-workspace">
      <header className="reporting-head">
        <div>
          <div className="eyebrow">Reporting beta</div>
          <h1>Client report generator</h1>
          <p>Create client-facing campaign report links from the same data used by pacing and alerts.</p>
        </div>
        <div className="page-header-side">
          <DataFreshnessStamp />
          <div className="header-actions">
            <button className="ghost-button" disabled={!localReportUrl} onClick={() => { if (localReportUrl) window.location.href = localReportUrl; }}>
              <Eye size={16} />
              Preview report
            </button>
            <button className="primary-button" onClick={() => setModalOpen(true)}>
              <Plus size={16} />
              New report
            </button>
          </div>
        </div>
      </header>

      <section className="automation-beta-card">
        <div className="automation-beta-copy">
          <span className="beta-pill">Reporting beta</span>
          <h2>Generate a client report from a job number</h2>
          <p>Enter a job number, confirm the report shell, and publish a living dashboard link connected to the campaign reporting data.</p>
          <div className="automation-beta-actions">
            <button className="primary-button" onClick={() => setModalOpen(true)}>
              <BarChart3 size={16} />
              Create report
            </button>
            <button className="ghost-button" disabled={!localReportUrl} onClick={() => { if (localReportUrl) window.location.href = localReportUrl; }}>
              <Share2 size={16} />
              Open generated link
            </button>
          </div>
        </div>

        <div className="reporting-steps automation-steps" aria-label="Report creation flow">
          {[
            ["1", "Enter job number"],
            ["2", "Generate report shell"],
            ["3", "Share living link"]
          ].map(([number, label]) => (
            <div className="reporting-step" key={number}>
              <span>{number}</span>
              <strong>{label}</strong>
            </div>
          ))}
        </div>
      </section>

      <section className="automation-report-grid">
        <article className="automation-report-panel">
          <div>
            <span className="eyebrow">Generated link</span>
            <h2>{reportLink ? `${reportLink.job_number} report` : "No report generated"}</h2>
            <p>{reportLink ? "Client-facing report link is ready to share. The report queries live data on page load." : "Create a report from a job number to generate a shareable link."}</p>
          </div>
          {reportError && <div className="error-line">{reportError}</div>}
          {reportLink && (
            <div className="share-link-box">
              <code>{reportLink.share_url}</code>
              <button className="ghost-button" onClick={() => navigator.clipboard?.writeText(reportLink.share_url)}>
                <ClipboardCheck size={16} />
                Copy
              </button>
            </div>
          )}
          <div className="automation-report-actions">
            <button className="ghost-button" disabled={!localReportUrl} onClick={() => { if (localReportUrl) window.location.href = localReportUrl; }}>
              <Eye size={16} />
              View report
            </button>
            <button className="ghost-button" onClick={() => setModalOpen(true)}>
              <Settings size={16} />
              Edit setup
            </button>
          </div>
        </article>

        <article className="automation-report-panel">
          <span className="eyebrow">Recent report links</span>
          <div className="report-link-list">
            {[
              ["9054", "Test report", "Ready"],
              ["33118", "Fiji Prospecting and Remarketing", "Ready"],
              ["33269", "Programmatic Video", "Draft"]
            ].map(([job, name, state]) => (
              <button key={job} className="report-link-row" onClick={() => { setJobNumber(job); setModalOpen(true); }}>
                <span>
                  <strong>{job}</strong>
                  {name}
                </span>
                <em>{state}</em>
              </button>
            ))}
          </div>
        </article>
      </section>

      {modalOpen && (
        <div className="modal-backdrop" role="presentation" onClick={() => setModalOpen(false)}>
          <form className="report-modal" onSubmit={(event) => void generateReport(event)} onClick={(event) => event.stopPropagation()}>
            <button className="modal-close" type="button" aria-label="Close" onClick={() => setModalOpen(false)}>
              <X size={18} />
            </button>
            <div className="eyebrow">Reporting beta</div>
            <h2>Generate a living dashboard link</h2>
            <label>
              Job number
              <input value={jobNumber} onChange={(event) => setJobNumber(event.target.value)} inputMode="numeric" />
            </label>
            <label>
              Client logo
              <input type="file" />
            </label>
            <label>
              Report visibility
              <select defaultValue="secure-link">
                <option value="secure-link">Anyone with secure link</option>
              </select>
            </label>
            {reportError && <div className="error-line">{reportError}</div>}
            <button className="primary-button" type="submit" disabled={reportLoading}>
              {reportLoading ? <Loader2 className="spin" size={16} /> : <Send size={16} />}
              Generate report
            </button>
          </form>
        </div>
      )}
    </section>
  );
}

function ReportDateControl(props: {
  campaignStart: string;
  campaignEnd: string;
  value: ReportDateRange;
  onChange: (range: ReportDateRange) => void;
}) {
  const [preset, setPreset] = React.useState(props.value.startDate || props.value.endDate ? "custom" : "all");
  const [draft, setDraft] = React.useState<ReportDateRange>(props.value);

  React.useEffect(() => {
    setDraft(props.value);
    setPreset(props.value.startDate || props.value.endDate ? "custom" : "all");
  }, [props.value.endDate, props.value.startDate]);

  function presetRange(nextPreset: string): ReportDateRange {
    const end = props.campaignEnd || todayInTimeZone("Pacific/Auckland");
    if (nextPreset === "all") return { startDate: "", endDate: "" };
    if (nextPreset === "last-7") return { startDate: addDays(end, -6), endDate: end };
    if (nextPreset === "last-14") return { startDate: addDays(end, -13), endDate: end };
    if (nextPreset === "last-30") return { startDate: addDays(end, -29), endDate: end };
    if (nextPreset === "campaign-to-date") return { startDate: props.campaignStart, endDate: end };
    return draft;
  }

  function changePreset(nextPreset: string) {
    setPreset(nextPreset);
    if (nextPreset === "custom") return;
    const nextRange = presetRange(nextPreset);
    setDraft(nextRange);
    props.onChange(nextRange);
  }

  function applyCustom() {
    setPreset("custom");
    props.onChange(draft);
  }

  return (
    <div className="report-date-control" aria-label="Report date range">
      <div className="report-date-head">
        <Clock3 size={15} />
        <span>Date range</span>
      </div>
      <div className="report-date-row">
        <select value={preset} onChange={(event) => changePreset(event.target.value)}>
          <option value="all">All dates</option>
          <option value="campaign-to-date">Campaign to date</option>
          <option value="last-7">Last 7 days</option>
          <option value="last-14">Last 14 days</option>
          <option value="last-30">Last 30 days</option>
          <option value="custom">Custom</option>
        </select>
      </div>
      <div className="report-date-row">
        <input
          aria-label="Start date"
          type="date"
          value={draft.startDate}
          min={props.campaignStart || undefined}
          max={draft.endDate || props.campaignEnd || undefined}
          onChange={(event) => {
            setPreset("custom");
            setDraft((current) => ({ ...current, startDate: event.target.value }));
          }}
        />
        <input
          aria-label="End date"
          type="date"
          value={draft.endDate}
          min={draft.startDate || props.campaignStart || undefined}
          max={props.campaignEnd || undefined}
          onChange={(event) => {
            setPreset("custom");
            setDraft((current) => ({ ...current, endDate: event.target.value }));
          }}
        />
        <button type="button" onClick={applyCustom}>Apply</button>
      </div>
    </div>
  );
}

function CampaignReportPage({ embedded = false, publicView = false, reportToken = "" }: { embedded?: boolean; publicView?: boolean; reportToken?: string }) {
  const [selectedDateRange, setSelectedDateRange] = React.useState<ReportDateRange>(() => readReportDateRange());
  const { payload, loading, error, refresh } = useReportPayload(reportToken, selectedDateRange);
  const report = payload.report || fallbackReportPayload().report!;
  const campaign = report.campaign;
  const summary = report.summary;
  const hasVideo = Boolean(campaign.HAS_VIDEO);
  const campaignTitle = String(campaign.CAMPAIGN_NAME || `${campaign.JOB_NUMBER} Campaign`);
  const lineItems = report.line_items;
  const channels = report.channels;
  const trend = report.trend;
  const visibleDateRange = [
    selectedDateRange.startDate || campaign.START_DATE,
    selectedDateRange.endDate || campaign.END_DATE
  ].filter(Boolean).join(" to ");

  function applyDateRange(nextRange: ReportDateRange) {
    setSelectedDateRange(nextRange);
    writeReportDateRange(nextRange);
  }

  return (
    <main className={`campaign-report ${embedded ? "embedded" : ""} ${publicView ? "public" : ""}`}>
      <header className="report-hero">
        <div className="report-brand-lockup">
          <img src={acquireSidebarLogoUrl} alt="Acquire" />
          <div className="report-top-controls">
            <ReportDateControl
              campaignStart={String(campaign.START_DATE || "")}
              campaignEnd={String(campaign.END_DATE || "")}
              value={selectedDateRange}
              onChange={applyDateRange}
            />
            <div className="client-logo"><Building2 size={24} /> Client logo</div>
          </div>
        </div>
        <div className="report-hero-grid">
          <div>
            <div className="eyebrow">Campaign performance report</div>
            <h1>{campaign.JOB_NUMBER ? `${campaign.JOB_NUMBER} ${campaignTitle}` : campaignTitle}</h1>
            <p>{visibleDateRange || "Live date range"}. Live dashboard generated from {payload.meta.source_table || "master_overview"}.</p>
          </div>
          <div className="report-status-panel">
            <span>Line items</span>
            <strong>{num(lineItems.length)}</strong>
            <p>{loading ? "Refreshing live data..." : error || "Queried live on page load."}</p>
          </div>
        </div>
      </header>

      <section className="report-summary-grid">
        {[
          ["Impressions", compactNum(summary.IMPRESSIONS), "Total delivered impressions"],
          ["Clicks", compactNum(summary.CLICKS), "Total delivered clicks"],
          ["CTR", pct(summary.CTR), "Clicks divided by impressions"],
          ...(hasVideo ? [["Video completion", pct(summary.VIDEO_COMPLETION_RATE), "Completions divided by impressions"]] : [])
        ].map(([label, value, note]) => (
          <article className="report-kpi" key={label}>
            <span>{label}</span>
            <strong>{value}</strong>
            <p>{note}</p>
          </article>
        ))}
      </section>

      <section className="report-main-grid report-main-grid-single">
        <div className="report-panel report-chart-panel">
          <div className="panel-title">
            <div>
              <span className="eyebrow">Daily trend</span>
              <h2>Performance over time</h2>
            </div>
            <div className="chart-legend">
              <span><i className="legend-dot impressions" /> Impressions</span>
              <span><i className="legend-dot clicks" /> Clicks</span>
            </div>
          </div>
          <ReportTrendChart points={trend} />
        </div>
      </section>

      <section className="channel-section">
        <div className="section-head">
          <div>
            <span className="eyebrow">Channel mix</span>
            <h2>Performance by signal source</h2>
          </div>
          <button className="ghost-button"><SlidersHorizontal size={16} /> Customize modules</button>
        </div>
        <div className="channel-grid">
          {channels.map((channel) => (
            <article className="channel-card good" key={String(channel.PROPERTY_NAME)}>
              <div>
                <strong>{String(channel.PROPERTY_NAME || "Other")}</strong>
                <span>{num(channel.LINE_ITEM_COUNT)} line items</span>
              </div>
              <div className="channel-metrics">
                <span><b>{compactNum(channel.IMPRESSIONS)}</b> impressions</span>
                <span><b>{compactNum(channel.CLICKS)}</b> clicks</span>
                <span><b>{pct(channel.CTR)}</b> CTR</span>
              </div>
              <div className="delivery-meter" aria-label={`${channel.PROPERTY_NAME} delivery ${pct(channel.DELIVERY_TO_GOAL_RATIO)}`}>
                <i style={{ width: `${Math.min(Number(channel.DELIVERY_TO_GOAL_RATIO || 0) * 100, 140)}%` }} />
              </div>
              <footer>
                <span>{pct(channel.DELIVERY_TO_GOAL_RATIO)} delivery</span>
                {hasVideo && <em>{pct(channel.VIDEO_COMPLETION_RATE)} VCR</em>}
              </footer>
            </article>
          ))}
        </div>
      </section>

      <section className="report-panel line-table-panel">
        <div className="section-head">
          <div>
            <span className="eyebrow">Line item summary</span>
            <h2>All line items</h2>
          </div>
          <button className="ghost-button" onClick={refresh} disabled={loading}>
            {loading ? <Loader2 className="spin" size={16} /> : <RefreshCcw size={16} />}
            Refresh
          </button>
        </div>
        <div className="report-table-wrap">
          <table className="report-table">
            <thead>
              <tr>
                <th>Line item</th>
                <th>Property</th>
                <th>Start</th>
                <th>End</th>
                <th>Booked units</th>
                <th>Impressions</th>
                <th>Clicks</th>
                <th>CTR</th>
                {hasVideo && <th>Video completion</th>}
                <th>Goal delivery</th>
                <th>Status</th>
              </tr>
            </thead>
            <tbody>
              {lineItems.map((line) => (
                <tr key={String(line.OUR_REF)}>
                  <td><strong>{String(line.OUR_REF || "")}</strong><span>{String(line.LINE_ITEM_NAME || "")}</span></td>
                  <td>{String(line.PROPERTY_NAME || "")}</td>
                  <td>{String(line.START_DATE || "")}</td>
                  <td>{String(line.END_DATE || "")}</td>
                  <td>{compactNum(line.BOOKED_UNITS)}</td>
                  <td>{compactNum(line.IMPRESSIONS)}</td>
                  <td>{compactNum(line.CLICKS)}</td>
                  <td>{pct(line.CTR)}</td>
                  {hasVideo && <td>{Number(line.VIDEO_COMPLETION_RATE || 0) > 0 ? pct(line.VIDEO_COMPLETION_RATE) : "-"}</td>}
                  <td><ReportPacingCell timeProgress={Number(line.TIME_PROGRESS_RATIO || 0)} deliveryProgress={Number(line.DELIVERY_TO_GOAL_RATIO || 0)} /></td>
                  <td><span className={`status-pill ${reportStatusClass(String(line.STATUS || "Watch"))}`}>{String(line.STATUS || "Watch")}</span></td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </section>

      <footer className="report-footer">
        <span>Generated by Acquire Ops Control Center</span>
        <button className="ghost-button"><Share2 size={16} /> Share report</button>
      </footer>
    </main>
  );
}

function reportStatusClass(status: string) {
  return status.toLowerCase().replaceAll(" ", "-");
}

function ReportProgressCell({ value, cap = 160 }: { value: number; cap?: number }) {
  return (
    <div className="report-progress-cell">
      <span>{value}%</span>
      <i><b style={{ width: `${Math.min(100, (value / cap) * 100)}%` }} /></i>
    </div>
  );
}

function ReportPacingCell({ timeProgress, deliveryProgress }: { timeProgress: number; deliveryProgress: number }) {
  return (
    <div className="report-pacing-cell">
      <ProgressBar label="Time" value={timeProgress} tone="time" />
      <ProgressBar label="Delivery" value={deliveryProgress} tone="delivery" />
    </div>
  );
}

function ReportTrendChart({ points }: { points: AnyRow[] }) {
  const chartPoints = points.length ? points : fallbackReportPayload().report!.trend;
  const width = 920;
  const height = 320;
  const padding = { top: 20, right: 24, bottom: 42, left: 54 };
  const xStep = (width - padding.left - padding.right) / Math.max(chartPoints.length - 1, 1);
  const impressionValues = chartPoints.map((point) => Number(point.IMPRESSIONS || 0));
  const clickValues = chartPoints.map((point) => Number(point.CLICKS || 0));
  const impressionMax = Math.max(...impressionValues, 1);
  const impressionMin = Math.max(0, Math.min(...impressionValues) * 0.85);
  const clickMax = Math.max(...clickValues, 1);
  const clickMin = Math.max(0, Math.min(...clickValues) * 0.85);
  const impressionTicks = [0, 0.25, 0.5, 0.75, 1].map((step) => impressionMin + (impressionMax - impressionMin) * step);
  const yFor = (value: number, min: number, max: number) => padding.top + ((max - value) / (max - min)) * (height - padding.top - padding.bottom);
  const xFor = (index: number) => padding.left + index * xStep;
  const pathFor = (key: "IMPRESSIONS" | "CLICKS", min: number, max: number) => chartPoints
    .map((point, index) => `${index === 0 ? "M" : "L"} ${xFor(index)} ${yFor(Number(point[key] || 0), min, max)}`)
    .join(" ");

  const impressionsPath = pathFor("IMPRESSIONS", impressionMin, impressionMax);
  const clicksPath = pathFor("CLICKS", clickMin, clickMax);

  return (
    <svg className="report-chart" viewBox={`0 0 ${width} ${height}`} role="img" aria-label="Daily impressions and clicks trend">
      {impressionTicks.map((tick) => (
        <g key={tick}>
          <line x1={padding.left} x2={width - padding.right} y1={yFor(tick, impressionMin, impressionMax)} y2={yFor(tick, impressionMin, impressionMax)} />
          <text x={padding.left - 10} y={yFor(tick, impressionMin, impressionMax) + 4} textAnchor="end">{compactNum(tick)}</text>
        </g>
      ))}
      {chartPoints.map((point, index) => (
        <text key={String(point.DATE || index)} x={xFor(index)} y={height - 14} textAnchor="middle">{index % 2 === 0 ? String(point.DATE || "").slice(-2).replace("-", "") : ""}</text>
      ))}
      <path className="chart-line impressions" d={impressionsPath} />
      <path className="chart-line clicks" d={clicksPath} />
      {chartPoints.map((point, index) => (
        <React.Fragment key={String(point.DATE || index)}>
          <circle className="chart-point impressions" cx={xFor(index)} cy={yFor(Number(point.IMPRESSIONS || 0), impressionMin, impressionMax)} r="4" />
          <circle className="chart-point clicks" cx={xFor(index)} cy={yFor(Number(point.CLICKS || 0), clickMin, clickMax)} r="4" />
        </React.Fragment>
      ))}
    </svg>
  );
}

function formatLastUpdated(value: string) {
  if (!value) return "Unavailable";
  const parsed = new Date(value);
  if (Number.isNaN(parsed.getTime())) return value;
  return new Intl.DateTimeFormat("en-NZ", {
    timeZone: "Pacific/Auckland",
    day: "numeric",
    month: "short",
    year: "numeric",
    hour: "numeric",
    minute: "2-digit",
    timeZoneName: "short"
  }).format(parsed);
}

function formatLastDataDate(value: string) {
  if (!value) return "Unavailable";
  const parsed = new Date(`${value}T00:00:00Z`);
  if (Number.isNaN(parsed.getTime())) return value;
  return new Intl.DateTimeFormat("en-NZ", {
    timeZone: "UTC",
    day: "numeric",
    month: "short",
    year: "numeric"
  }).format(parsed);
}

function DataFreshnessStamp() {
  const freshness = React.useContext(DataFreshnessContext);
  const loadingLabel = freshness.loading && !freshness.last_updated_at ? "Loading…" : "Unavailable";
  return (
    <div className="data-freshness" title={freshness.source_table || freshness.error || "Delivery data freshness"}>
      <div>
        <span>Last updated</span>
        <strong>{freshness.last_updated_at ? formatLastUpdated(freshness.last_updated_at) : loadingLabel}</strong>
      </div>
      <div>
        <span>Last data date</span>
        <strong>{freshness.last_data_date ? formatLastDataDate(freshness.last_data_date) : loadingLabel}</strong>
      </div>
    </div>
  );
}

function PageHeader(props: { eyebrow: string; title: string; subtitle: string; loading: boolean; onRefresh?: () => void | Promise<void>; onDownload?: () => void }) {
  const freshness = React.useContext(DataFreshnessContext);
  async function refreshPage() {
    if (props.onRefresh) await props.onRefresh();
    await freshness.refresh();
  }

  return (
    <header className="page-header">
      <div>
        <div className="eyebrow">{props.eyebrow}</div>
        <h1>{props.title}</h1>
        <p>{props.subtitle}</p>
      </div>
      <div className="page-header-side">
        <DataFreshnessStamp />
        <div className="header-actions">
          {props.onDownload && <button className="ghost-button" onClick={props.onDownload}><Download size={16} /> CSV</button>}
          {props.onRefresh && (
            <button className="ghost-button" onClick={() => void refreshPage()} disabled={props.loading}>
              {props.loading ? <Loader2 className="spin" size={16} /> : <RefreshCcw size={16} />}
              Refresh
            </button>
          )}
        </div>
      </div>
    </header>
  );
}

function MetricStrip({ metrics }: { metrics: Array<{ label: string; value: string; tone?: string }> }) {
  return (
    <section className="metric-strip">
      {metrics.map((metric) => (
        <div className={`metric ${metric.tone || ""}`} key={metric.label}>
          <span>{metric.label}</span>
          <strong>{metric.value}</strong>
        </div>
      ))}
    </section>
  );
}

function marginText(row: AnyRow, key: string) {
  return String(row[key] ?? "").trim();
}

function marginNumber(row: AnyRow, key: string) {
  return Number(row[key] || 0);
}

function marginFilterValue(row: AnyRow, key: string) {
  return String(row[key] ?? "").trim();
}

function defaultMarginColumnExclusions(view: MarginView): Record<string, Set<string>> {
  if (view !== "Line item") return {};
  return {
    PROPERTY_NAME: new Set(["Acquire Fee", "Adserving - Direct"]),
    BOOKING_STATUS: new Set(["Cancelled"])
  };
}

function marginDateValue(row: AnyRow, key: string) {
  const value = marginText(row, key);
  return /^\d{4}-\d{2}-\d{2}$/.test(value) ? value : "";
}

function isLiveMarginRow(row: AnyRow, today: string) {
  const startDate = marginDateValue(row, "START_DATE");
  const endDate = marginDateValue(row, "END_DATE");
  return Boolean(startDate && endDate && startDate <= today && today <= endDate);
}

function marginUnique(rows: AnyRow[], key: string) {
  return Array.from(new Set(rows.map((row) => marginText(row, key)).filter(Boolean)));
}

function marginMixedValue(rows: AnyRow[], key: string) {
  const values = marginUnique(rows, key);
  if (!values.length) return "";
  return values.length === 1 ? values[0] : "Mixed";
}

function marginMinDate(rows: AnyRow[], key: string) {
  const values = marginUnique(rows, key).sort();
  return values[0] || "";
}

function marginMaxDate(rows: AnyRow[], key: string) {
  const values = marginUnique(rows, key).sort();
  return values[values.length - 1] || "";
}

function marginGroupId(row: AnyRow, view: MarginView) {
  if (view === "Line item") return `line:${marginText(row, "OUR_REF")}`;
  if (view === "Advertiser") return `advertiser:${marginText(row, "ADVERTISER_NAME") || "Unknown advertiser"}`;
  return [
    "campaign",
    marginText(row, "JOB_NUMBER"),
    marginText(row, "CAMPAIGN_NAME"),
    marginText(row, "ADVERTISER_NAME")
  ].join(":");
}

function groupedMarginRows(rows: AnyRow[], view: MarginView): AnyRow[] {
  if (view === "Line item") {
    return rows.map((row) => ({
      ...row,
      __MARGIN_GROUP_ID: marginGroupId(row, view),
      LINE_ITEM_COUNT: 1,
      CAMPAIGN_COUNT: 1
    }));
  }

  const groups = new Map<string, AnyRow[]>();
  rows.forEach((row) => {
    const id = marginGroupId(row, view);
    groups.set(id, [...(groups.get(id) || []), row]);
  });

  return Array.from(groups.entries()).map(([id, groupRows]) => {
    const budget = groupRows.reduce((sum, row) => sum + marginNumber(row, "BUDGET"), 0);
    const nettBillable = groupRows.reduce((sum, row) => sum + marginNumber(row, "NETT_BILLABLE"), 0);
    const actualNettSpend = groupRows.reduce((sum, row) => sum + marginNumber(row, "ACTUAL_NETT_SPEND"), 0);
    const expectedNettBillable = groupRows.reduce((sum, row) => sum + marginNumber(row, "EXPECTED_NETT_BILLABLE_TO_DATE"), 0);
    const bookedNettCost = groupRows.reduce((sum, row) => sum + marginNumber(row, "BOOKED_NETT_COST"), 0);
    const totalImpressions = groupRows.reduce((sum, row) => sum + marginNumber(row, "TOTAL_IMPRESSIONS"), 0);
    const totalClicks = groupRows.reduce((sum, row) => sum + marginNumber(row, "TOTAL_CLICKS"), 0);
    const activeCount = groupRows.filter((row) => row.MARGIN_SNOOZE_STATE === "ACTIVE").length;
    const lineItemCount = marginUnique(groupRows, "OUR_REF").length;
    const campaignCount = marginUnique(groupRows, "CAMPAIGN_NAME").length;
    const marginAmount = expectedNettBillable - actualNettSpend;
    const state = activeCount === 0 ? "OPEN" : activeCount === groupRows.length ? "ACTIVE" : "MIXED";

    return {
      __MARGIN_GROUP_ID: id,
      OUR_REF: view === "Advertiser" ? "" : marginMixedValue(groupRows, "OUR_REF"),
      JOB_NUMBER: marginMixedValue(groupRows, "JOB_NUMBER"),
      CAMPAIGN_NAME: view === "Advertiser" ? `${num(campaignCount)} campaigns` : marginMixedValue(groupRows, "CAMPAIGN_NAME"),
      ADVERTISER_NAME: marginMixedValue(groupRows, "ADVERTISER_NAME") || "Unknown advertiser",
      PROPERTY_NAME: marginMixedValue(groupRows, "PROPERTY_NAME"),
      LOCATION_TEXT: marginMixedValue(groupRows, "LOCATION_TEXT"),
      ACCOUNT_MANAGER: marginMixedValue(groupRows, "ACCOUNT_MANAGER"),
      TRAFFICKER_NAME: marginMixedValue(groupRows, "TRAFFICKER_NAME"),
      CAMPAIGN_LEAD: marginMixedValue(groupRows, "CAMPAIGN_LEAD"),
      BOOKING_STATUS: marginMixedValue(groupRows, "BOOKING_STATUS"),
      BUDGET: budget,
      NETT_BILLABLE: nettBillable,
      BOOKED_NETT_COST: bookedNettCost,
      START_DATE: marginMinDate(groupRows, "START_DATE"),
      END_DATE: marginMaxDate(groupRows, "END_DATE"),
      LATEST_DELIVERY_DATE: marginMaxDate(groupRows, "LATEST_DELIVERY_DATE"),
      AS_OF_DATE: marginMaxDate(groupRows, "AS_OF_DATE"),
      TOTAL_DAYS: "",
      ELAPSED_DAYS: "",
      PACING_RATIO: nettBillable > 0 ? expectedNettBillable / nettBillable : avg(groupRows.map((row) => marginNumber(row, "PACING_RATIO"))),
      ACTUAL_NETT_SPEND: actualNettSpend,
      TOTAL_IMPRESSIONS: totalImpressions,
      TOTAL_CLICKS: totalClicks,
      FIRST_DELIVERY_DATE: marginMinDate(groupRows, "FIRST_DELIVERY_DATE"),
      LAST_DELIVERY_DATE: marginMaxDate(groupRows, "LAST_DELIVERY_DATE"),
      EXPECTED_NETT_BILLABLE_TO_DATE: expectedNettBillable,
      MARGIN_AMOUNT: marginAmount,
      MARGIN_PCT: expectedNettBillable > 0 ? 1 - (actualNettSpend / expectedNettBillable) : null,
      SPEND_VS_BUDGET_RATIO: nettBillable > 0 ? actualNettSpend / nettBillable : null,
      MARGIN_SNOOZE_STATE: state,
      SNOOZE_STATUS: state,
      SNOOZE_REASON: activeCount ? `${num(activeCount)} of ${num(groupRows.length)} line items snoozed` : "",
      SNOOZE_START_DATE: "",
      SNOOZE_END_DATE: "",
      SNOOZED_BY: "",
      UPDATED_AT: marginMaxDate(groupRows, "UPDATED_AT"),
      STATE_VERSION: marginMaxDate(groupRows, "STATE_VERSION"),
      LINE_ITEM_COUNT: lineItemCount,
      CAMPAIGN_COUNT: campaignCount,
      __MARGIN_SEARCH: groupRows.map((row) => [
        marginText(row, "OUR_REF"),
        marginText(row, "JOB_NUMBER"),
        marginText(row, "CAMPAIGN_NAME"),
        marginText(row, "ADVERTISER_NAME")
      ].join(" ")).join(" ")
    };
  });
}

function MarginPage(props: {
  rows: AnyRow[];
  meta: Record<string, string>;
  loading: boolean;
  hasLoaded: boolean;
  error: string;
  refresh: () => Promise<void>;
  updateRows: (updater: RowUpdater) => void;
  notLiveRefs: Set<string>;
}) {
  const [query, setQuery] = React.useState("");
  const [view, setView] = React.useState<MarginView>("Campaign");
  const [liveOnly, setLiveOnly] = React.useState(true);
  const [selected, setSelected] = React.useState<Set<string>>(new Set());
  const [sort, setSort] = React.useState<SortState>(null);
  const [columnExclusions, setColumnExclusions] = React.useState<Record<string, Set<string>>>({});
  const [hiddenColumns, setHiddenColumns] = React.useState<Set<string>>(new Set());

  const todayNz = React.useMemo(() => todayInTimeZone("Pacific/Auckland"), []);
  const sourceRows = React.useMemo(
    () => liveOnly ? props.rows.filter((row) => isLiveMarginRow(row, todayNz)) : props.rows,
    [props.rows, liveOnly, todayNz]
  );
  const marginColumns: Array<[string, string]> = React.useMemo(() => {
    if (view === "Advertiser") {
      return [
        ["ADVERTISER_NAME", "Advertiser"],
        ["CAMPAIGN_COUNT", "Campaigns"],
        ["LINE_ITEM_COUNT", "Line items"],
        ["BUDGET", "Gross Billable"],
        ["NETT_BILLABLE", "Nett Billable"],
        ["EXPECTED_NETT_BILLABLE_TO_DATE", "Expected nett billable to date"],
        ["ACTUAL_NETT_SPEND", "Spend"],
        ["MARGIN_AMOUNT", "Margin"],
        ["MARGIN_PCT", "Margin %"],
        ["PACING_RATIO", "Pace"]
      ];
    }
    if (view === "Campaign") {
      return [
        ["JOB_NUMBER", "Job"],
        ["CAMPAIGN_NAME", "Campaign"],
        ["ADVERTISER_NAME", "Advertiser"],
        ["LINE_ITEM_COUNT", "Line items"],
        ["BUDGET", "Gross Billable"],
        ["NETT_BILLABLE", "Nett Billable"],
        ["EXPECTED_NETT_BILLABLE_TO_DATE", "Expected nett billable to date"],
        ["ACTUAL_NETT_SPEND", "Spend"],
        ["MARGIN_AMOUNT", "Margin"],
        ["MARGIN_PCT", "Margin %"],
        ["PACING_RATIO", "Pace"]
      ];
    }
    return [
      ["OUR_REF", "Line item"],
      ["JOB_NUMBER", "Job number"],
      ["LOCATION_TEXT", "Line item name"],
      ["ADVERTISER_NAME", "Advertiser"],
      ["CAMPAIGN_NAME", "Campaign"],
      ["PROPERTY_NAME", "Acquire Property"],
      ["ACCOUNT_MANAGER", "Account Manager"],
      ["BOOKING_STATUS", "Booking"],
      ["BUDGET", "Gross Billable"],
      ["NETT_BILLABLE", "Nett Billable"],
      ["EXPECTED_NETT_BILLABLE_TO_DATE", "Expected nett billable to date"],
      ["ACTUAL_NETT_SPEND", "Spend"],
      ["MARGIN_AMOUNT", "Margin"],
      ["MARGIN_PCT", "Margin %"],
      ["PACING_RATIO", "Pace"]
    ];
  }, [view]);
  const marginFilterableColumns = React.useMemo(() => {
    if (view === "Advertiser") return ["ADVERTISER_NAME"];
    if (view === "Campaign") return ["JOB_NUMBER", "CAMPAIGN_NAME", "ADVERTISER_NAME"];
    return ["OUR_REF", "JOB_NUMBER", "LOCATION_TEXT", "ADVERTISER_NAME", "CAMPAIGN_NAME", "PROPERTY_NAME", "ACCOUNT_MANAGER", "BOOKING_STATUS"];
  }, [view]);
  const visibleMarginColumns = React.useMemo(
    () => marginColumns.filter(([key]) => !hiddenColumns.has(key)),
    [hiddenColumns, marginColumns]
  );
  const viewRows = React.useMemo(() => groupedMarginRows(sourceRows, view), [sourceRows, view]);
  const columnFilterOptions = React.useMemo(() => Object.fromEntries(
    marginFilterableColumns.map((key) => [
      key,
      Array.from(new Set(viewRows.map((row) => marginFilterValue(row, key)))).sort((a, b) => a.localeCompare(b, undefined, { numeric: true, sensitivity: "base" }))
    ])
  ), [marginFilterableColumns, viewRows]);
  const filtered = React.useMemo(() => viewRows.filter((row) => {
    const text = `${row.__MARGIN_SEARCH || ""} ${row.OUR_REF} ${row.JOB_NUMBER} ${row.CAMPAIGN_NAME} ${row.ADVERTISER_NAME}`.toLowerCase();
    const dimensionMatch = Object.entries(columnExclusions).every(([key, excluded]) => !excluded.has(marginFilterValue(row, key)));
    return dimensionMatch && text.includes(query.toLowerCase());
  }), [columnExclusions, viewRows, query]);
  const sortedRows = React.useMemo(() => sortRows(filtered, sort), [filtered, sort]);
  const formatMarginValue = (key: string, value: unknown) => {
    if (["BUDGET", "NETT_BILLABLE", "EXPECTED_NETT_BILLABLE_TO_DATE", "ACTUAL_NETT_SPEND", "MARGIN_AMOUNT"].includes(key)) return currency(value);
    if (["MARGIN_PCT", "PACING_RATIO"].includes(key)) return pct(value);
    if (["LINE_ITEM_COUNT", "CAMPAIGN_COUNT"].includes(key)) return num(value);
    return String(value ?? "");
  };
  const selectedGroupIds = selected;
  const selectedAlerts = sourceRows
    .filter((row) => selectedGroupIds.has(marginGroupId(row, view)) && row.MARGIN_SNOOZE_STATE !== "ACTIVE")
    .map((row) => ({
      alert_type: "MARGIN_DASHBOARD",
      alert_key: String(row.OUR_REF),
      our_ref: String(row.OUR_REF),
      state_version: String(row.STATE_VERSION || "")
    }));
  const totals = filtered.reduce<{ budget: number; nettBillable: number; spend: number; expected: number; margin: number }>((acc, row) => {
    acc.budget += marginNumber(row, "BUDGET");
    acc.nettBillable += marginNumber(row, "NETT_BILLABLE");
    acc.spend += marginNumber(row, "ACTUAL_NETT_SPEND");
    acc.expected += marginNumber(row, "EXPECTED_NETT_BILLABLE_TO_DATE");
    acc.margin += marginNumber(row, "MARGIN_AMOUNT");
    return acc;
  }, { budget: 0, nettBillable: 0, spend: 0, expected: 0, margin: 0 });
  const blendedMarginPct = totals.expected > 0 ? 1 - (totals.spend / totals.expected) : null;
  const isNotLiveLineItem = (row: AnyRow) => view === "Line item" && props.notLiveRefs.has(String(row.OUR_REF || ""));

  React.useEffect(() => {
    setSelected(new Set());
    setSort(null);
    setColumnExclusions(defaultMarginColumnExclusions(view));
    setHiddenColumns(new Set());
  }, [view, liveOnly]);

  function toggleColumnFilterValue(key: string, value: string) {
    setColumnExclusions((current) => {
      const next = { ...current };
      const values = new Set(next[key] || []);
      if (values.has(value)) values.delete(value);
      else values.add(value);
      if (values.size) next[key] = values;
      else delete next[key];
      return next;
    });
    setSelected(new Set());
  }

  function clearColumnFilter(key: string) {
    setColumnExclusions((current) => {
      const next = { ...current };
      delete next[key];
      return next;
    });
    setSelected(new Set());
  }

  function toggleMarginColumn(key: string) {
    const willHide = !hiddenColumns.has(key);
    setHiddenColumns((current) => {
      const next = new Set(current);
      if (next.has(key)) next.delete(key);
      else next.add(key);
      return next;
    });
    if (willHide) {
      setColumnExclusions((currentFilters) => {
        const nextFilters = { ...currentFilters };
        delete nextFilters[key];
        return nextFilters;
      });
      setSort((currentSort) => currentSort?.key === key ? null : currentSort);
    }
  }

  function applyOptimisticMarginSnooze(alerts: Array<Record<string, string>>, reason: string, endDate: string | null) {
    const selectedRefs = new Set(alerts.map((alert) => String(alert.our_ref || alert.alert_key)));
    props.updateRows((currentRows) => currentRows.map((row) => {
      if (!selectedRefs.has(String(row.OUR_REF))) return row;
      return {
        ...row,
        MARGIN_SNOOZE_STATE: "ACTIVE",
        SNOOZE_STATUS: "ACTIVE",
        SNOOZE_REASON: reason,
        SNOOZE_START_DATE: todayInTimeZone("Pacific/Auckland"),
        SNOOZE_END_DATE: endDate || "",
        SNOOZED_BY: "Saving...",
        UPDATED_AT: "Saving..."
      };
    }));
    setSelected(new Set());
  }

  return (
    <>
      <PageHeader
        eyebrow={props.meta.view ? `${props.meta.project_id}.${props.meta.dataset}.${props.meta.view}` : "BigQuery margin view"}
        title="Margin Dashboard"
        subtitle="Margin, pacing, billable amounts, and snooze state by campaign, advertiser, or line item."
        loading={props.loading}
        onRefresh={props.refresh}
        onDownload={() => downloadCsv(`margin-dashboard-${view.toLowerCase().replaceAll(" ", "-")}.csv`, rowsForCsv(sortedRows, visibleMarginColumns, formatMarginValue))}
      />
      <MetricStrip metrics={[
        { label: `${view} rows`, value: num(filtered.length) },
        { label: "Gross Billable", value: currency(totals.budget) },
        { label: "Actual nett spend", value: currency(totals.spend) },
        { label: "Margin %", value: blendedMarginPct === null ? "N/A" : pct(blendedMarginPct) }
      ]} />
      <Toolbar
        query={query}
        setQuery={setQuery}
        status={view}
        setStatus={(nextView) => setView(nextView as MarginView)}
        statuses={MARGIN_VIEWS}
        selectedCount={selected.size}
        liveOnly={liveOnly}
        setLiveOnly={setLiveOnly}
        extraControls={
          <ColumnChooser
            columns={marginColumns}
            hiddenColumns={hiddenColumns}
            onToggle={toggleMarginColumn}
          />
        }
      />
      <DataState loading={props.loading && !props.hasLoaded} error={props.error} empty={!filtered.length}>
        <DataTable
          rows={sortedRows}
          selected={selected}
          setSelected={setSelected}
          idKey="__MARGIN_GROUP_ID"
          sort={sort}
          onSort={(key) => setSort((current) => nextSort(current, key))}
          columns={visibleMarginColumns}
          columnFilterOptions={columnFilterOptions}
          columnFilterExclusions={columnExclusions}
          onColumnFilterToggle={toggleColumnFilterValue}
          onColumnFilterClear={clearColumnFilter}
          rowClassName={(row) => [
            row.MARGIN_SNOOZE_STATE === "ACTIVE" ? "snoozed-row" : "",
            isNotLiveLineItem(row) ? "not-live-row" : ""
          ].filter(Boolean).join(" ")}
          renderCell={(key, value, row) => {
            if (key !== "LOCATION_TEXT" || !isNotLiveLineItem(row)) return null;
            return (
              <span className="not-live-cell">
                <span className="not-live-badge" title="Also flagged as Not live" aria-label="Also flagged as Not live">!</span>
                <span>{String(value ?? "")}</span>
              </span>
            );
          }}
          format={formatMarginValue}
        />
      </DataState>
      <ActionDock selectedCount={selected.size} onClear={() => setSelected(new Set())}>
        <SnoozeButton
          endpoint="/api/margin/snooze"
          alerts={selectedAlerts}
          onSubmitStart={(alerts, reason, endDate) => applyOptimisticMarginSnooze(alerts, reason, endDate)}
          onDone={() => { void props.refresh(); }}
          onError={() => { void props.refresh(); }}
          onConflict={() => void props.refresh()}
        />
      </ActionDock>
    </>
  );
}

function PacingPage(props: {
  pacingType: PacingSection;
  title?: string;
  subtitle?: string;
  downloadFilename?: string;
  cachePath?: string;
  filterBucket?: boolean;
  rows: AnyRow[];
  meta: Record<string, string>;
  loading: boolean;
  hasLoaded: boolean;
  error: string;
  refresh: () => Promise<void>;
  updateRows: (updater: RowUpdater) => void;
}) {
  const isOverspending = props.pacingType === "OVERSPENDING";
  const isUnderspending = props.pacingType === "UNDERSPENDING";
  const isSpendPacing = isOverspending || isUnderspending;
  const [query, setQuery] = React.useState("");
  const [status, setStatus] = React.useState("ALL");
  const [selected, setSelected] = React.useState<Set<string>>(new Set());
  const [actionError, setActionError] = React.useState("");
  const [actionLoading, setActionLoading] = React.useState(false);
  const [sort, setSort] = React.useState<SortState>(
    isSpendPacing
      ? { key: "SPEND_PACING_RATIO", direction: isOverspending ? "desc" : "asc" }
      : { key: "DELIVERY_PACING_RATIO", direction: "asc" }
  );
  const [showDiagnosis, setShowDiagnosis] = React.useState(false);

  const filtered = React.useMemo(() => props.rows.filter((row) => {
    const text = `${row.OUR_REF} ${row.JOB_NUMBER} ${row.CAMPAIGN_NAME} ${row.ADVERTISER_NAME} ${row.ACCOUNT_MANAGER} ${row.SNOOZE_REASON}`.toLowerCase();
    const state = String(row.PACING_SNOOZE_STATE || "OPEN");
    const stateMatch = status === "ALL" || state === status;
    const bucketMatch = props.filterBucket === false || row.PACING_BUCKET === props.pacingType;
    return bucketMatch && stateMatch && text.includes(query.toLowerCase());
  }), [props.filterBucket, props.pacingType, props.rows, query, status]);
  const sortedRows = React.useMemo(() => sortRows(filtered, sort), [filtered, sort]);

  const activeRows = filtered.filter((row) => Number(row.EXPECTED_DELIVERY_TO_DATE || 0) > 0);
  const totalExpected = activeRows.reduce((sum, row) => sum + Number(row.EXPECTED_DELIVERY_TO_DATE || 0), 0);
  const totalActual = activeRows.reduce((sum, row) => sum + Number(row.ACTUAL_DELIVERY || 0), 0);
  const underCount = filtered.filter((row) => row.PACING_STATUS === "UNDER").length;
  const blendedRatio = totalExpected > 0 ? totalActual / totalExpected : null;
  const totalExpectedSpend = filtered.reduce((sum, row) => sum + Number(row.EXPECTED_SPEND_TO_DATE || 0), 0);
  const totalActualSpend = filtered.reduce((sum, row) => sum + Number(row.ACTUAL_COST || 0), 0);
  const blendedSpendRatio = totalExpectedSpend > 0 ? totalActualSpend / totalExpectedSpend : null;
  const selectedRows = sortedRows.filter((row) => selected.has(String(row.OUR_REF)));
  const selectedAlerts = selectedRows.map((row) => ({
    alert_type: String(row.ALERT_TYPE || "PACING_UNDERPACING"),
    alert_key: String(row.ALERT_KEY || row.OUR_REF),
    our_ref: String(row.OUR_REF),
    state_version: String(row.STATE_VERSION || "")
  }));
  const selectedSnoozedAlerts = selectedRows
    .filter((row) => row.PACING_SNOOZE_STATE === "SNOOZED")
    .map((row) => ({
      alert_type: String(row.ALERT_TYPE || "PACING_UNDERPACING"),
      alert_key: String(row.ALERT_KEY || row.OUR_REF),
      our_ref: String(row.OUR_REF),
      state_version: String(row.STATE_VERSION || "")
    }));
  const pacingColumns: Array<[string, string]> = [
    ["OUR_REF", "OUR REF"],
    ["ADVERTISER_NAME", "Advertiser"],
    ["CAMPAIGN_NAME", "Campaign"],
    ["LOCATION_TEXT", "Line item"],
    ["__PROGRESS", "Progress"],
    ["DELIVERY_PACING_RATIO", "Delivery Pacing"],
    ["PROPERTY_NAME", "Property"],
    ["JOB_NUMBER", "Job number"],
    ["ACCOUNT_MANAGER", "AM"],
    ["START_DATE", "Start"],
    ["END_DATE", "End"],
    ["TIME_PROGRESS_RATIO", "Time progress"],
    ["GOAL_DELIVERY", "Total target"],
    ["GOAL_TYPE", "Target type"],
    ["EXPECTED_DELIVERY_TO_DATE", "Expected delivery to date"],
    ["ACTUAL_DELIVERY", "Actual delivery to date"],
    ["DELIVERY_DELTA", "Short fall"],
    ["DATASOURCE", "Datasource"]
  ];
  const spendThresholdColumn: [string, string] = isOverspending
    ? ["OVERSPENDING_THRESHOLD_AMOUNT", "20% above threshold"]
    : ["UNDERSPENDING_THRESHOLD_AMOUNT", "20% below threshold"];
  const spendVarianceColumn: [string, string] = isOverspending
    ? ["SPEND_DELTA", "Spend over expected"]
    : ["UNDERSPEND_AMOUNT", "Spend below expected"];
  const spendPacingColumns: Array<[string, string]> = [
    ["OUR_REF", "OUR REF"],
    ["ADVERTISER_NAME", "Advertiser"],
    ["CAMPAIGN_NAME", "Campaign"],
    ["LOCATION_TEXT", "Line item"],
    ["__PROGRESS", "Progress"],
    ["SPEND_PACING_RATIO", "Spend pacing"],
    ["EXPECTED_SPEND_TO_DATE", "Expected spend to date"],
    spendThresholdColumn,
    ["ACTUAL_COST", "Actual spend to date"],
    spendVarianceColumn,
    ["BOOKED_NETT_COST", "Booked nett cost"],
    ["PROPERTY_NAME", "Property"],
    ["JOB_NUMBER", "Job number"],
    ["ACCOUNT_MANAGER", "AM"],
    ["START_DATE", "Start"],
    ["END_DATE", "End"],
    ["TIME_PROGRESS_RATIO", "Time progress"],
    ["DELIVERY_PACING_RATIO", "Delivery pacing"],
    ["DATASOURCE", "Datasource"]
  ];
  const snoozeColumns: Array<[string, string]> = [
    ["SNOOZE_REASON", "Snooze reason"],
    ["SNOOZE_END_DATE", "Snooze expiry"],
    ["SNOOZED_BY", "Snoozed by"],
    ["UPDATED_AT", "Snoozed at"]
  ];
  const diagnosisColumns: Array<[string, string]> = [
    ["REQUIRED_DAILY_DELIVERY", "Required daily delivery"],
    ["CURRENT_DAILY_DELIVERY", "Current daily delivery"],
    ["REQUIRED_DAILY_SPEND", "Required daily spend"],
    ["CURRENT_DAILY_SPEND", "Current daily spend"],
    ["PROJECTED_END_DELIVERY", "Projected end of campaign delivery"],
    ["REQUIRED_COST_PER_UNIT", "Required cost per unit"],
    ["CURRENT_DAILY_COST_PER_UNIT", "Current daily cost per unit"]
  ];
  const visibleColumns = [
    ...(isSpendPacing ? spendPacingColumns : pacingColumns),
    ...(showDiagnosis ? diagnosisColumns : []),
    ...(status === "SNOOZED" ? snoozeColumns : [])
  ];
  const formatPacingValue = (key: string, value: unknown, row: AnyRow) => {
    if (["GOAL_DELIVERY", "EXPECTED_DELIVERY_TO_DATE", "ACTUAL_DELIVERY", "DELIVERY_DELTA", "REQUIRED_DAILY_DELIVERY", "CURRENT_DAILY_DELIVERY", "PROJECTED_END_DELIVERY"].includes(key)) return num(Math.round(Number(value || 0)));
    if (["BOOKED_NETT_COST", "EXPECTED_SPEND_TO_DATE", "ACTUAL_COST", "SPEND_DELTA", "UNDERSPEND_AMOUNT", "OVERSPENDING_THRESHOLD_AMOUNT", "UNDERSPENDING_THRESHOLD_AMOUNT", "REQUIRED_DAILY_SPEND", "CURRENT_DAILY_SPEND"].includes(key)) return currency(value);
    if (["REQUIRED_COST_PER_UNIT", "CURRENT_DAILY_COST_PER_UNIT"].includes(key)) return costPerUnit(value, row.COST_UNIT);
    if (["TIME_PROGRESS_RATIO", "DELIVERY_PACING_RATIO", "SPEND_PACING_RATIO"].includes(key)) return value === null || value === "" ? "N/A" : pct(value);
    if (key === "SNOOZE_END_DATE" && !value && row.PACING_SNOOZE_STATE === "SNOOZED") return "Permanent";
    return String(value ?? "");
  };

  React.useEffect(() => {
    setSelected(new Set());
    setActionError("");
    setActionLoading(false);
    setSort(isSpendPacing
      ? { key: "SPEND_PACING_RATIO", direction: isOverspending ? "desc" : "asc" }
      : { key: "DELIVERY_PACING_RATIO", direction: "asc" });
  }, [isOverspending, isSpendPacing, status, props.pacingType]);

  function applyOptimisticPacingSnooze(alerts: Array<Record<string, string>>, reason: string, endDate: string | null) {
    const selectedKeys = new Set(alerts.map((alert) => String(alert.alert_key)));
    props.updateRows((rows) => rows.map((row) => {
      if (!selectedKeys.has(String(row.ALERT_KEY))) return row;
      return {
        ...row,
        PACING_SNOOZE_STATE: "SNOOZED",
        SNOOZE_STATUS: "ACTIVE",
        SNOOZE_REASON: reason,
        SNOOZE_START_DATE: todayInTimeZone("Pacific/Auckland"),
        SNOOZE_END_DATE: endDate || "",
        SNOOZED_BY: "Saving...",
        UPDATED_AT: "Saving..."
      };
    }));
    setSelected(new Set());
  }

  function applyOptimisticPacingUnsnooze(alerts: Array<Record<string, string>>) {
    const selectedKeys = new Set(alerts.map((alert) => String(alert.alert_key)));
    props.updateRows((rows) => rows.map((row) => {
      if (!selectedKeys.has(String(row.ALERT_KEY))) return row;
      return {
        ...row,
        PACING_SNOOZE_STATE: "OPEN",
        SNOOZE_STATUS: "UNSNOOZED",
        SNOOZE_REASON: "Manual unsnooze",
        SNOOZED_BY: "",
        UPDATED_AT: "Saving..."
      };
    }));
    setSelected(new Set());
  }

  async function postAction(path: string, body: Record<string, unknown>) {
    if (actionLoading) return;
    setActionLoading(true);
    setActionError("");
    try {
      await apiFetch(path, { method: "POST", body: JSON.stringify(body) });
      invalidateApiCache(props.cachePath || "/api/pacing");
      setSelected(new Set());
      await props.refresh();
    } catch (err) {
      const message = err instanceof Error ? err.message : "Action failed";
      setActionError(message);
      if (err instanceof ApiError && err.status === 409) await props.refresh();
    } finally {
      setActionLoading(false);
    }
  }

  return (
    <>
      <PageHeader
        eyebrow={props.meta.source_table ? `${props.meta.project_id}.${props.meta.dataset}.${props.meta.source_table}` : "BigQuery pacing model"}
        title={props.title || (isOverspending ? "Overspending" : isUnderspending ? "Underspending" : "Underpacing")}
        subtitle={props.subtitle || (isOverspending
          ? "Line items spending at least 20% above their linear expected spend to date."
          : isUnderspending
            ? "Line items spending at least 20% below their linear expected spend to date."
            : "OUR_REF-level pacing, rolled up across data sources with one row per reference.")}
        loading={props.loading}
        onRefresh={props.refresh}
      />
      <MetricStrip metrics={isSpendPacing ? [
        { label: isOverspending ? "Overspending refs" : "Underspending refs", value: num(filtered.length), tone: "warn" },
        { label: "Expected spend to date", value: currency(totalExpectedSpend) },
        { label: "Actual spend to date", value: currency(totalActualSpend) },
        { label: "Spend vs expected", value: blendedSpendRatio === null ? "N/A" : pct(blendedSpendRatio), tone: "warn" },
        { label: isOverspending ? "Spend over expected" : "Spend below expected", value: currency(Math.abs(totalActualSpend - totalExpectedSpend)), tone: "warn" }
      ] : [
        { label: "Rows", value: num(filtered.length) },
        { label: "Expected delivery to date", value: num(Math.round(totalExpected)) },
        { label: "Actual delivery to date", value: num(Math.round(totalActual)) },
        { label: "Delivery vs expected", value: blendedRatio === null ? "N/A" : pct(blendedRatio) },
        { label: "Underpacing refs", value: num(underCount), tone: "warn" }
      ]} />
      <Toolbar
        query={query}
        setQuery={setQuery}
        status={status}
        setStatus={setStatus}
        statuses={["OPEN", "SNOOZED", "ALL"]}
        selectedCount={selectedAlerts.length}
        onDownload={() => downloadCsv(props.downloadFilename || (isOverspending ? "overspending-dashboard.csv" : isUnderspending ? "underspending-dashboard.csv" : "pacing-dashboard.csv"), rowsForCsv(sortedRows, visibleColumns, formatPacingValue))}
        downloadDisabled={!sortedRows.length}
      />
      <DataState loading={props.loading && !props.hasLoaded} error={props.error} empty={!filtered.length}>
        <DataTable
          rows={sortedRows}
          selected={selected}
          setSelected={setSelected}
          idKey="OUR_REF"
          sort={sort}
          onSort={(key) => setSort((current) => nextSort(current, key))}
          columns={visibleColumns}
          renderCell={(key, value, row) => {
            if (key === "OUR_REF") return <RefCell value={value} snoozed={row.PACING_SNOOZE_STATE === "SNOOZED"} />;
            if (key !== "__PROGRESS") return null;
            return <ProgressCell
              timeProgress={Number(row.TIME_PROGRESS_RATIO || 0)}
              outcomeLabel={isSpendPacing ? "Spend" : "Delivery"}
              outcomeProgress={isSpendPacing
                ? Number(row.ACTUAL_COST || 0) / Math.max(Number(row.BOOKED_NETT_COST || 0), 1)
                : Number(row.ACTUAL_DELIVERY || 0) / Math.max(Number(row.GOAL_DELIVERY || 0), 1)}
            />;
          }}
          headerHelp={isSpendPacing
            ? { SPEND_PACING_RATIO: isOverspending ? OVERSPENDING_PACING_HELP : UNDERSPENDING_PACING_HELP, DELIVERY_PACING_RATIO: DELIVERY_PACING_HELP }
            : { DELIVERY_PACING_RATIO: DELIVERY_PACING_HELP }}
          trailingControl={{
            expanded: showDiagnosis,
            label: showDiagnosis ? "Hide diagnosis columns" : "Show diagnosis columns",
            onToggle: () => setShowDiagnosis((current) => !current)
          }}
          rowClassName={(row) => row.PACING_SNOOZE_STATE === "SNOOZED" ? "snoozed-row" : ""}
          format={formatPacingValue}
        />
      </DataState>
      <ActionDock selectedCount={selectedAlerts.length} onClear={() => setSelected(new Set())}>
        <SnoozeButton
          endpoint="/api/pacing/snooze"
          alerts={selectedAlerts}
          onSubmitStart={(alerts, reason, endDate) => applyOptimisticPacingSnooze(alerts, reason, endDate)}
          onDone={() => { void props.refresh(); }}
          onError={(message) => { setActionError(message); void props.refresh(); }}
          onConflict={() => void props.refresh()}
        />
        {status !== "OPEN" && (
          <button className="dock-button" disabled={!selectedSnoozedAlerts.length || actionLoading} onClick={() => {
            applyOptimisticPacingUnsnooze(selectedSnoozedAlerts);
            void postAction("/api/pacing/unsnooze", { alerts: selectedSnoozedAlerts });
          }}>
            {actionLoading ? <Loader2 className="spin" size={15} /> : <Check size={15} />} Unsnooze
          </button>
        )}
        {actionError && <span className="dock-error">{actionError}</span>}
      </ActionDock>
    </>
  );
}

function RefCell(props: { value: unknown; snoozed: boolean }) {
  return (
    <span className="ref-cell">
      <span>{String(props.value ?? "")}</span>
      {props.snoozed && (
        <span className="sleep-badge" title="Snoozed">
          <img src={sleepBadgeUrl} alt="Snoozed" />
        </span>
      )}
    </span>
  );
}

function GoingLiveSoonPage(props: {
  rows: AnyRow[];
  meta: Record<string, string>;
  loading: boolean;
  hasLoaded: boolean;
  error: string;
  refresh: (options?: ApiRefreshOptions) => Promise<void>;
  lastLoadedAt: string;
}) {
  const [query, setQuery] = React.useState("");
  const [sort, setSort] = React.useState<SortState>({ key: "START_DATE", direction: "asc" });
  const columns: Array<[string, string]> = [
    ["OUR_REF", "OUR REF"],
    ["DAYS_UNTIL_LIVE", "Goes live"],
    ["START_DATE", "Start date"],
    ["END_DATE", "End date"],
    ["JOB_NUMBER", "Job number"],
    ["ADVERTISER", "Advertiser"],
    ["CAMPAIGN", "Campaign"],
    ["LOCATIONTEXT", "Line item"],
    ["PROPERTYNAME", "Property"],
    ["SPECIFICATION_TEXT", "Specification"],
    ["SPECIAL_REQUIREMENTS", "Special requirements"],
    ["TRAFFICKING_INSTRUCTIONS", "Trafficking instructions"],
    ["OUR_COST", "Net cost"],
    ["ACCOUNT_MANAGER", "Account manager"],
    ["BOOKINGSTATUS", "Booking status"]
  ];
  const filteredRows = React.useMemo(() => {
    const normalizedQuery = query.trim().toLowerCase();
    return props.rows
      .filter((row) => !normalizedQuery || [
        row.OUR_REF,
        row.JOB_NUMBER,
        row.ADVERTISER,
        row.CAMPAIGN,
        row.LOCATIONTEXT,
        row.PROPERTYNAME,
        row.SPECIFICATION_TEXT,
        row.SPECIAL_REQUIREMENTS,
        row.TRAFFICKING_INSTRUCTIONS,
        row.ACCOUNT_MANAGER
      ].join(" ").toLowerCase().includes(normalizedQuery))
      .map((row) => ({ ...row, __row_id: String(row.ROW_KEY || row.OUR_REF || "") }));
  }, [props.rows, query]);
  const sortedRows = React.useMemo(() => sortRows(filteredRows, sort), [filteredRows, sort]);
  const startDates = props.rows.map((row) => String(row.START_DATE || "")).filter(Boolean).sort();
  const startingToday = props.rows.filter((row) => Number(row.DAYS_UNTIL_LIVE || 0) === 0).length;

  return (
    <div className="qa-page going-live-page">
      <PageHeader
        eyebrow={props.meta.source_table ? `${props.meta.project_id}.${props.meta.dataset}.${props.meta.source_table}` : "Buy Data"}
        title="Going live soon"
        subtitle="Booked line items starting today or within the next seven days, enriched with the latest trafficking requirements."
        loading={props.loading}
        onRefresh={() => props.refresh()}
        onDownload={() => downloadCsv("going-live-soon.csv", sortedRows)}
      />
      <MetricStrip metrics={[
        { label: "Line items", value: num(props.rows.length) },
        { label: "Starting today", value: num(startingToday), tone: startingToday ? "warn" : "" },
        { label: "Next start", value: startDates[0] || "N/A" },
        { label: "Window", value: props.meta.window_start && props.meta.window_end ? `${props.meta.window_start} – ${props.meta.window_end}` : "Next 7 days" }
      ]} />
      <Toolbar
        query={query}
        setQuery={setQuery}
        status="ALL"
        setStatus={() => undefined}
        statuses={[]}
        selectedCount={0}
        showSelection={false}
        onDownload={() => downloadCsv("going-live-soon.csv", sortedRows)}
        downloadDisabled={!sortedRows.length}
      />
      <DataState loading={props.loading && !props.hasLoaded} error={props.error} empty={!sortedRows.length}>
        <DataTable
          rows={sortedRows}
          selected={new Set()}
          setSelected={() => undefined}
          idKey="__row_id"
          sort={sort}
          onSort={(key) => setSort((current) => nextSort(current, key))}
          columns={columns}
          selectable={false}
          format={(_key, value) => String(value ?? "")}
          renderCell={(key, value) => {
            if (key !== "DAYS_UNTIL_LIVE") return null;
            const days = Number(value || 0);
            return <span className={`go-live-badge ${days === 0 ? "today" : ""}`}>{days === 0 ? "Today" : `In ${days} day${days === 1 ? "" : "s"}`}</span>;
          }}
        />
      </DataState>
    </div>
  );
}

function AlertsPage(props: {
  alertType: AlertSection;
  rows: AnyRow[];
  meta: Record<string, string>;
  loading: boolean;
  hasLoaded: boolean;
  error: string;
  refresh: (options?: ApiRefreshOptions) => Promise<void>;
  updateRows: (updater: RowUpdater) => void;
  lastLoadedAt: string;
  query: string;
  setQuery: (value: string) => void;
  status: string;
  setStatus: (value: string) => void;
  page: number;
  setPage: (value: number) => void;
}) {
  const [selected, setSelected] = React.useState<Set<string>>(new Set());
  const [adminPass, setAdminPass] = React.useState("");
  const [actionError, setActionError] = React.useState("");
  const [sort, setSort] = React.useState<SortState>(null);
  const sectionMeta = ALERT_SECTIONS.find((section) => section.key === props.alertType)!;
  const snoozeDetailColumns: Array<[string, string]> = [
    ["ALERT_KEY", "ALERT_KEY"],
    ["ALERT_TYPE", "ALERT_TYPE"],
    ["OUR_REF", "OUR_REF"],
    ["SNOOZE_STATUS", "SNOOZE_STATUS"],
    ["SNOOZE_REASON", "SNOOZE_REASON"],
    ["SNOOZE_START_DATE", "SNOOZE_START_DATE"],
    ["SNOOZE_END_DATE", "SNOOZE_END_DATE"],
    ["SNOOZED_BY", "SNOOZED_BY"],
    ["DISMISSED_BY", "DISMISSED_BY"],
    ["UPDATED_AT", "UPDATED_AT"],
    ["ADVERTISER", "ADVERTISER"],
    ["CAMPAIGN", "CAMPAIGN"],
    ["ACCOUNT_MANAGER", "Account Manager name"]
  ];
  const baseAlertColumns: Array<[string, string]> = [
    ["ALERT_TYPE", "ALERT_TYPE"],
    ["OUR_REF", "OUR_REF"],
    ["JOB_NUMBER", "JOB_NUMBER"],
    ["START_DATE", "START_DATE"],
    ["END_DATE", "END_DATE"],
    ["ADVERTISER", "ADVERTISER"],
    ["CAMPAIGN", "CAMPAIGN"],
    ["ACCOUNT_MANAGER", "Account Manager name"],
    ["LOCATIONTEXT", "LOCATIONTEXT"],
    ["PROPERTYNAME", "PROPERTYNAME"],
    ["BOOKINGSTATUS", "BOOKINGSTATUS"]
  ];
  const deliveryAlertColumns: Array<[string, string]> = [
    ["DATASOURCE", "DATASOURCE"],
    ["ACCOUNT", "ACCOUNT"],
    ["FIRST_MISSING_DATE", "FIRST_MISSING_DATE"],
    ["LAST_MISSING_DATE", "LAST_MISSING_DATE"],
    ["TOTAL_IMPRESSIONS", "TOTAL_IMPRESSIONS"],
    ["TOTAL_CLICKS", "TOTAL_CLICKS"],
    ["TOTAL_COST", "TOTAL_COST"],
    ["ROW_COUNT", "ROW_COUNT"]
  ];
  const alertColumns = props.alertType === "NOT_LIVE" ? baseAlertColumns : [...baseAlertColumns, ...deliveryAlertColumns];
  const isSnoozeDetailView = props.status === "SNOOZED" || props.status === "DISMISSED";
  const apiSupportsFilteredAlerts = Number(props.meta.alert_api_version || 0) >= 3;

  React.useEffect(() => {
    setSelected(new Set());
    setActionError("");
  }, [props.status, props.alertType, props.page]);

  const scopedRows = React.useMemo(
    () => props.rows.filter((row) => row.ALERT_TYPE === props.alertType),
    [props.alertType, props.rows]
  );
  const scopedCounts = React.useMemo(() => alertStateCounts(scopedRows), [scopedRows]);
  const filtered = React.useMemo<AnyRow[]>(() => {
    const normalizedStatus = normalizeAlertStatus(props.status);
    let nextRows = scopedRows;
    if (normalizedStatus !== "ALL") {
      nextRows = nextRows.filter((row) => row.LIVE_ALERT_STATE === normalizedStatus);
    }
    if (props.query.trim()) {
      const q = props.query.trim().toLowerCase();
      nextRows = nextRows.filter((row) => {
        const haystack = [
          row.ALERT_TYPE,
          row.ALERT_KEY,
          row.OUR_REF,
          row.JOB_NUMBER,
          row.ADVERTISER,
          row.CAMPAIGN,
          row.ACCOUNT_MANAGER,
          row.SNOOZE_REASON,
          row.SNOOZED_BY,
          row.DISMISSED_BY
        ].join(" ").toLowerCase();
        return haystack.includes(q);
      });
    }
    return nextRows.map((row, index) => ({ ...row, __row_id: `${row.ALERT_TYPE}:${row.ALERT_KEY}:${row.SOURCE_VIEW || "ROW"}:${index}` }));
  }, [props.query, props.status, scopedRows]);
  const sortedRows = React.useMemo(() => sortRows(filtered, sort), [filtered, sort]);
  const totalRows = sortedRows.length;
  const totalPages = Math.max(1, Math.ceil(totalRows / ALERT_PAGE_SIZE));
  const safePage = Math.min(props.page, totalPages);
  const pageRows = React.useMemo(() => {
    const start = (safePage - 1) * ALERT_PAGE_SIZE;
    return sortedRows.slice(start, start + ALERT_PAGE_SIZE);
  }, [sortedRows, safePage]);

  React.useEffect(() => {
    if (props.page !== safePage) props.setPage(safePage);
  }, [props.page, props.setPage, safePage]);

  const selectedAlerts = pageRows
    .filter((row) => selected.has(String(row.__row_id)))
    .map((row) => ({
      alert_type: String(row.ALERT_TYPE),
      alert_key: String(row.ALERT_KEY),
      our_ref: String(row.OUR_REF),
      state_version: String(row.STATE_VERSION || "")
    }));

  async function postAction(path: string, body: Record<string, unknown>) {
    setActionError("");
    try {
      await apiFetch(path, { method: "POST", body: JSON.stringify(body) });
      invalidateApiCache("/api/alerts");
      setSelected(new Set());
      await props.refresh();
    } catch (err) {
      const message = err instanceof Error ? err.message : "Action failed";
      setActionError(message);
      if (err instanceof ApiError && err.status === 409) await props.refresh();
    }
  }

  function applyOptimisticSnooze(alerts: Array<Record<string, string>>, reason: string, endDate: string | null) {
    const selectedKeys = new Set(alerts.map((alert) => `${alert.alert_type}::${alert.alert_key}`));
    const today = new Date().toISOString().slice(0, 10);
    props.updateRows((rows) => rows.map((row) => {
      const key = `${row.ALERT_TYPE}::${row.ALERT_KEY}`;
      if (!selectedKeys.has(key)) return row;
      return {
        ...row,
        LIVE_ALERT_STATE: "ACTIVE",
        SNOOZE_STATUS: "ACTIVE",
        SNOOZE_REASON: reason,
        SNOOZE_START_DATE: today,
        SNOOZE_END_DATE: endDate || "",
        SNOOZED_BY: "Saving...",
        UPDATED_AT: "Saving..."
      };
    }));
    setSelected(new Set());
  }

  function applyOptimisticAlertState(alerts: Array<Record<string, string>>, state: "OPEN" | "DISMISSED") {
    const selectedKeys = new Set(alerts.map((alert) => `${alert.alert_type}::${alert.alert_key}`));
    props.updateRows((rows) => rows.map((row) => {
      const key = `${row.ALERT_TYPE}::${row.ALERT_KEY}`;
      if (!selectedKeys.has(key)) return row;
      if (state === "DISMISSED") {
        return {
          ...row,
          LIVE_ALERT_STATE: "DISMISSED",
          SNOOZE_STATUS: "DISMISSED",
          SNOOZE_REASON: "Dismissed in React dashboard",
          DISMISSED_BY: "Saving...",
          UPDATED_AT: "Saving..."
        };
      }
      return {
        ...row,
        LIVE_ALERT_STATE: "OPEN",
        SNOOZE_STATUS: "UNSNOOZED",
        SNOOZE_REASON: "Manual unsnooze",
        SNOOZED_BY: "",
        UPDATED_AT: "Saving..."
      };
    }));
    setSelected(new Set());
  }

  return (
    <>
      <PageHeader
        eyebrow={props.meta.project_id ? `${props.meta.project_id}.${props.meta.dataset}` : "Latest alert snapshot"}
        title={`${sectionMeta.label} alerts`}
        subtitle="Review this alert type and manage active snoozes or dismissals."
        loading={props.loading}
        onRefresh={() => {
          invalidateApiCache("/api/alerts");
          return props.refresh();
        }}
        onDownload={() => downloadCsv(`${sectionMeta.label.toLowerCase().replaceAll(" ", "-")}-alerts.csv`, sortedRows)}
      />
      <MetricStrip metrics={[
        { label: "Open", value: num(scopedCounts.open) },
        { label: "Snoozed", value: num(scopedCounts.snoozed) },
        { label: "Dismissed", value: num(scopedCounts.dismissed) },
        { label: "Latest run", value: props.lastLoadedAt ? `${props.meta.latest_run || "N/A"} · refreshed ${props.lastLoadedAt}` : String(props.meta.latest_run || "N/A") }
      ]} />
      <Toolbar query={props.query} setQuery={props.setQuery} status={props.status} setStatus={(value) => { props.setStatus(value); props.setPage(1); }} statuses={["OPEN", "SNOOZED", "DISMISSED", "ALL"]} selectedCount={selected.size} />
      <DataState loading={props.loading && !props.hasLoaded} error={apiSupportsFilteredAlerts ? props.error : "The API server needs to be restarted to load filtered alert tables."} empty={!pageRows.length}>
        <>
          <DataTable
            rows={pageRows}
            selected={selected}
            setSelected={setSelected}
            idKey="__row_id"
            sort={sort}
            onSort={(key) => {
              setSort((current) => nextSort(current, key));
              props.setPage(1);
            }}
            columns={isSnoozeDetailView ? snoozeDetailColumns : alertColumns}
            format={(key, value, row) => {
              if (["TOTAL_IMPRESSIONS", "TOTAL_CLICKS"].includes(key)) return num(value);
              if (key === "SNOOZE_END_DATE" && !value && String(row.SNOOZE_STATUS || "").toUpperCase() === "ACTIVE") return "Permanent";
              return String(value ?? "");
            }}
          />
          <TablePagination page={safePage} totalPages={totalPages} totalRows={totalRows} pageSize={ALERT_PAGE_SIZE} onPageChange={props.setPage} />
        </>
      </DataState>
      <ActionDock selectedCount={selected.size} onClear={() => setSelected(new Set())}>
        {props.status === "OPEN" ? (
          <SnoozeButton
            endpoint="/api/alerts/snooze"
            alerts={selectedAlerts}
            onSubmitStart={(alerts, reason, endDate) => applyOptimisticSnooze(alerts, reason, endDate)}
            onDone={() => { invalidateApiCache("/api/alerts"); void props.refresh({ silent: true }); }}
            onError={(message) => { setActionError(message); void props.refresh({ silent: true }); }}
            onConflict={() => void props.refresh({ silent: true })}
            inline
          />
        ) : (
          <>
            <SnoozeButton
              endpoint="/api/alerts/snooze"
              alerts={selectedAlerts}
              onSubmitStart={(alerts, reason, endDate) => applyOptimisticSnooze(alerts, reason, endDate)}
              onDone={() => { invalidateApiCache("/api/alerts"); void props.refresh({ silent: true }); }}
              onError={(message) => { setActionError(message); void props.refresh({ silent: true }); }}
              onConflict={() => void props.refresh({ silent: true })}
            />
            <button className="dock-button" disabled={!selected.size} onClick={() => {
              applyOptimisticAlertState(selectedAlerts, "OPEN");
              void postAction("/api/alerts/unsnooze", { alerts: selectedAlerts });
            }}>
              <Check size={15} /> Unsnooze
            </button>
            <input
              className="dock-input"
              name="admin-action-pass"
              placeholder="Admin pass"
              type="password"
              autoComplete="new-password"
              value={adminPass}
              onChange={(event) => setAdminPass(event.target.value)}
            />
            <button className="dock-button danger" disabled={!selected.size || !adminPass} onClick={() => {
              applyOptimisticAlertState(selectedAlerts, "DISMISSED");
              void postAction("/api/alerts/dismiss", { alerts: selectedAlerts, reason: "Dismissed in React dashboard", admin_pass: adminPass });
            }}>
              <X size={15} /> Dismiss
            </button>
          </>
        )}
        {actionError && <span className="dock-error">{actionError}</span>}
      </ActionDock>
    </>
  );
}

function QaVideoOnTrademePage(props: {
  rows: AnyRow[];
  meta: Record<string, string>;
  loading: boolean;
  hasLoaded: boolean;
  error: string;
  refresh: () => Promise<void>;
  updateRows: (updater: RowUpdater) => void;
}) {
  const { rows, meta, loading, hasLoaded, error, refresh, updateRows } = props;
  const [query, setQuery] = React.useState("");
  const [status, setStatus] = React.useState("OPEN");
  const [selected, setSelected] = React.useState<Set<string>>(new Set());
  const [actionError, setActionError] = React.useState("");
  const [actionLoading, setActionLoading] = React.useState(false);
  const [sort, setSort] = React.useState<SortState>({ key: "IMPRESSIONS", direction: "desc" });
  const filtered = React.useMemo(() => {
    const q = query.trim().toLowerCase();
    return rows.filter((row) => {
      const state = String(row.QA_SNOOZE_STATE || "OPEN");
      const stateMatch = status === "ALL" || state === status;
      if (!stateMatch) return false;
      if (!q) return true;
      return [
      row.CAMPAIGN,
      row.CAMPAIGN_ID,
      row.INSERTION_ORDER,
      row.INSERTION_ORDER_ID,
      row.LINE_ITEM,
      row.LINE_ITEM_ID
      ].some((value) => String(value || "").toLowerCase().includes(q));
    });
  }, [query, rows, status]);
  const sortedRows = React.useMemo(() => sortRows(filtered, sort), [filtered, sort]);
  const totalImpressions = sortedRows.reduce((sum, row) => sum + Number(row.IMPRESSIONS || 0), 0);
  const selectedRows = sortedRows.filter((row) => selected.has(String(row.ROW_ID)));
  const selectedAlerts = selectedRows.map((row) => ({
    alert_type: String(row.ALERT_TYPE || QA_VIDEO_TRADEME_ALERT_TYPE),
    alert_key: String(row.ALERT_KEY || row.ROW_ID),
    our_ref: "",
    state_version: String(row.STATE_VERSION || "")
  }));
  const selectedSnoozedAlerts = selectedRows
    .filter((row) => row.QA_SNOOZE_STATE === "SNOOZED")
    .map((row) => ({
      alert_type: String(row.ALERT_TYPE || QA_VIDEO_TRADEME_ALERT_TYPE),
      alert_key: String(row.ALERT_KEY || row.ROW_ID),
      our_ref: "",
      state_version: String(row.STATE_VERSION || "")
    }));
  const columns: Array<[string, string]> = [
    ["CAMPAIGN", "Campaign"],
    ["INSERTION_ORDER", "Insertion Order"],
    ["LINE_ITEM", "Line Item"],
    ["IMPRESSIONS", "Last 7-day impressions"]
  ];
  const snoozeColumns: Array<[string, string]> = [
    ["SNOOZE_REASON", "Snooze reason"],
    ["SNOOZE_END_DATE", "Snooze expiry"],
    ["SNOOZED_BY", "Snoozed by"],
    ["UPDATED_AT", "Snoozed at"]
  ];
  const visibleColumns = [...columns, ...(status === "SNOOZED" ? snoozeColumns : [])];

  React.useEffect(() => {
    setSelected(new Set());
    setActionError("");
    setActionLoading(false);
  }, [status]);

  function applyOptimisticSnooze(alerts: Array<Record<string, string>>, reason: string, endDate: string | null) {
    const selectedKeys = new Set(alerts.map((alert) => String(alert.alert_key)));
    updateRows((currentRows) => currentRows.map((row) => {
      if (!selectedKeys.has(String(row.ALERT_KEY || row.ROW_ID))) return row;
      return {
        ...row,
        QA_SNOOZE_STATE: "SNOOZED",
        SNOOZE_STATUS: "ACTIVE",
        SNOOZE_REASON: reason,
        SNOOZE_START_DATE: todayInTimeZone("Pacific/Auckland"),
        SNOOZE_END_DATE: endDate || "",
        SNOOZED_BY: "Saving...",
        UPDATED_AT: "Saving..."
      };
    }));
    setSelected(new Set());
  }

  function applyOptimisticUnsnooze(alerts: Array<Record<string, string>>) {
    const selectedKeys = new Set(alerts.map((alert) => String(alert.alert_key)));
    updateRows((currentRows) => currentRows.map((row) => {
      if (!selectedKeys.has(String(row.ALERT_KEY || row.ROW_ID))) return row;
      return {
        ...row,
        QA_SNOOZE_STATE: "OPEN",
        SNOOZE_STATUS: "UNSNOOZED",
        SNOOZE_REASON: "Manual unsnooze",
        SNOOZED_BY: "",
        UPDATED_AT: "Saving..."
      };
    }));
    setSelected(new Set());
  }

  async function postAction(path: string, body: Record<string, unknown>) {
    if (actionLoading) return;
    setActionLoading(true);
    setActionError("");
    try {
      await apiFetch(path, { method: "POST", body: JSON.stringify(body) });
      invalidateApiCache("/api/qa/video-on-trademe");
      setSelected(new Set());
      await refresh();
    } catch (err) {
      const message = err instanceof Error ? err.message : "Action failed";
      setActionError(message);
      if (err instanceof ApiError && err.status === 409) await refresh();
    } finally {
      setActionLoading(false);
    }
  }

  return (
    <section className="qa-page">
      <PageHeader
        eyebrow={meta.attachment ? `Gmail attachment: ${meta.attachment}` : "DV360 Gmail report"}
        title="Video on TradeMe"
        subtitle="Campaigns appearing in the latest DV360 TradeMe video report."
        loading={loading}
        onRefresh={() => {
          invalidateApiCache("/api/qa/video-on-trademe");
          return refresh();
        }}
        onDownload={() => downloadCsv("qa-video-on-trademe.csv", sortedRows)}
      />
      <MetricStrip metrics={[
        { label: "Campaigns", value: num(sortedRows.length), tone: sortedRows.length && status !== "SNOOZED" ? "warn" : "" },
        { label: "Impressions", value: num(totalImpressions), tone: totalImpressions ? "warn" : "" },
        { label: "Date range", value: String(meta.date_range || "N/A") },
        { label: "Received", value: String(meta.received_at || "N/A") }
      ]} />
      <section className="toolbar">
        <div className="searchbox">
          <Search size={16} />
          <input
            name="qa-video-trademe-search"
            placeholder="Search campaigns, IOs, line items..."
            autoComplete="off"
            value={query}
            onChange={(event) => setQuery(event.target.value)}
          />
        </div>
        <div className="segmented">
          {["OPEN", "SNOOZED", "ALL"].map((option) => (
            <button key={option} className={status === option ? "active" : ""} onClick={() => setStatus(option)}>{option}</button>
          ))}
        </div>
        <button className="toolbar-export" onClick={() => downloadCsv("qa-video-on-trademe.csv", sortedRows)} disabled={!sortedRows.length}>
          <Download size={15} /> CSV
        </button>
        <div className="selected-chip"><SlidersHorizontal size={15} /> {selectedAlerts.length} selected</div>
      </section>
      <DataState loading={loading && !hasLoaded} error={error} empty={!sortedRows.length}>
        <DataTable
          rows={sortedRows}
          selected={selected}
          setSelected={setSelected}
          idKey="ROW_ID"
          sort={sort}
          onSort={(key) => setSort((current) => nextSort(current, key))}
          columns={visibleColumns}
          renderCell={(key, value, row) => {
            if (key === "CAMPAIGN") {
              return <LinkedCell href={row.CAMPAIGN_URL}>{String(value ?? "")}</LinkedCell>;
            }
            if (key === "INSERTION_ORDER") {
              return <LinkedCell href={row.INSERTION_ORDER_URL}>{String(value ?? "")}</LinkedCell>;
            }
            if (key === "LINE_ITEM") {
              return <LinkedCell href={row.LINE_ITEM_URL}>{String(value ?? "")}</LinkedCell>;
            }
            return null;
          }}
          rowClassName={(row) => row.QA_SNOOZE_STATE === "SNOOZED" ? "snoozed-row" : ""}
          format={(key, value, row) => {
            if (key === "IMPRESSIONS") return num(value);
            if (key === "SNOOZE_END_DATE" && !value && row.QA_SNOOZE_STATE === "SNOOZED") return "Permanent";
            return String(value ?? "");
          }}
        />
      </DataState>
      <ActionDock selectedCount={selectedAlerts.length} onClear={() => setSelected(new Set())}>
        <SnoozeButton
          endpoint="/api/qa/video-on-trademe/snooze"
          alerts={selectedAlerts}
          onSubmitStart={(alerts, reason, endDate) => applyOptimisticSnooze(alerts, reason, endDate)}
          onDone={() => { void refresh(); }}
          onError={(message) => { setActionError(message); void refresh(); }}
          onConflict={() => void refresh()}
        />
        {status !== "OPEN" && (
          <button className="dock-button" disabled={!selectedSnoozedAlerts.length || actionLoading} onClick={() => {
            applyOptimisticUnsnooze(selectedSnoozedAlerts);
            void postAction("/api/qa/video-on-trademe/unsnooze", { alerts: selectedSnoozedAlerts });
          }}>
            {actionLoading ? <Loader2 className="spin" size={15} /> : <Check size={15} />} Unsnooze
          </button>
        )}
        {actionError && <span className="dock-error">{actionError}</span>}
      </ActionDock>
    </section>
  );
}

function QaMissingInclusionListPage(props: {
  rows: AnyRow[];
  meta: Record<string, string>;
  loading: boolean;
  hasLoaded: boolean;
  error: string;
  refresh: () => Promise<void>;
  updateRows: (updater: RowUpdater) => void;
}) {
  const { rows, meta, loading, hasLoaded, error, refresh, updateRows } = props;
  const [query, setQuery] = React.useState("");
  const [status, setStatus] = React.useState("OPEN");
  const [selected, setSelected] = React.useState<Set<string>>(new Set());
  const [actionError, setActionError] = React.useState("");
  const [actionLoading, setActionLoading] = React.useState(false);
  const [sort, setSort] = React.useState<SortState>({ key: "ADVERTISER", direction: "asc" });
  const filtered = React.useMemo(() => {
    const q = query.trim().toLowerCase();
    return rows.filter((row) => {
      const state = String(row.QA_SNOOZE_STATE || "OPEN");
      const stateMatch = status === "ALL" || state === status;
      if (!stateMatch) return false;
      if (!q) return true;
      return [
        row.ADVERTISER,
        row.ADVERTISER_ID,
        row.INSERTION_ORDER,
        row.IO_ID,
        row.LINE_ITEM,
        row.LINE_ITEM_ID,
        row.TYPE,
        row.SUBTYPE,
        row.YESTERDAY_SPEND,
        row.ADVERTISER_CURRENCY,
        row.REASON
      ].some((value) => String(value || "").toLowerCase().includes(q));
    });
  }, [query, rows, status]);
  const sortedRows = React.useMemo(() => sortRows(filtered, sort), [filtered, sort]);
  const advertiserCount = new Set(sortedRows.map((row) => String(row.ADVERTISER_ID || ""))).size;
  const ioCount = new Set(sortedRows.map((row) => String(row.IO_ID || ""))).size;
  const totalSpend = sortedRows.reduce((sum, row) => sum + Number(row.YESTERDAY_SPEND || 0), 0);
  const visibleCurrencies = new Set(sortedRows.map((row) => String(row.ADVERTISER_CURRENCY || "")).filter(Boolean));
  const selectedRows = sortedRows.filter((row) => selected.has(String(row.ROW_ID)));
  const selectedAlerts = selectedRows.map((row) => ({
    alert_type: String(row.ALERT_TYPE || QA_MISSING_INCLUSION_ALERT_TYPE),
    alert_key: String(row.ALERT_KEY || row.ROW_ID),
    our_ref: "",
    state_version: String(row.STATE_VERSION || "")
  }));
  const selectedSnoozedAlerts = selectedRows
    .filter((row) => row.QA_SNOOZE_STATE === "SNOOZED")
    .map((row) => ({
      alert_type: String(row.ALERT_TYPE || QA_MISSING_INCLUSION_ALERT_TYPE),
      alert_key: String(row.ALERT_KEY || row.ROW_ID),
      our_ref: "",
      state_version: String(row.STATE_VERSION || "")
    }));
  const columns: Array<[string, string]> = [
    ["ADVERTISER", "Advertiser"],
    ["INSERTION_ORDER", "Insertion Order"],
    ["LINE_ITEM", "Line Item"],
    ["YESTERDAY_SPEND", "Yesterday Spend"],
    ["TYPE", "Type"],
    ["SUBTYPE", "Subtype"],
    ["EFFECTIVE_START", "Start"],
    ["EFFECTIVE_END", "End"],
    ["REASON", "Reason"]
  ];
  const snoozeColumns: Array<[string, string]> = [
    ["SNOOZE_REASON", "Snooze reason"],
    ["SNOOZE_END_DATE", "Snooze expiry"],
    ["SNOOZED_BY", "Snoozed by"],
    ["UPDATED_AT", "Snoozed at"]
  ];
  const visibleColumns = [...columns, ...(status === "SNOOZED" ? snoozeColumns : [])];

  React.useEffect(() => {
    setSelected(new Set());
    setActionError("");
    setActionLoading(false);
  }, [status]);

  function applyOptimisticSnooze(alerts: Array<Record<string, string>>, reason: string, endDate: string | null) {
    const selectedKeys = new Set(alerts.map((alert) => String(alert.alert_key)));
    updateRows((currentRows) => currentRows.map((row) => {
      if (!selectedKeys.has(String(row.ALERT_KEY || row.ROW_ID))) return row;
      return {
        ...row,
        QA_SNOOZE_STATE: "SNOOZED",
        SNOOZE_STATUS: "ACTIVE",
        SNOOZE_REASON: reason,
        SNOOZE_START_DATE: todayInTimeZone("Pacific/Auckland"),
        SNOOZE_END_DATE: endDate || "",
        SNOOZED_BY: "Saving...",
        UPDATED_AT: "Saving..."
      };
    }));
    setSelected(new Set());
  }

  function applyOptimisticUnsnooze(alerts: Array<Record<string, string>>) {
    const selectedKeys = new Set(alerts.map((alert) => String(alert.alert_key)));
    updateRows((currentRows) => currentRows.map((row) => {
      if (!selectedKeys.has(String(row.ALERT_KEY || row.ROW_ID))) return row;
      return {
        ...row,
        QA_SNOOZE_STATE: "OPEN",
        SNOOZE_STATUS: "UNSNOOZED",
        SNOOZE_REASON: "Manual unsnooze",
        SNOOZED_BY: "",
        UPDATED_AT: "Saving..."
      };
    }));
    setSelected(new Set());
  }

  async function postAction(path: string, body: Record<string, unknown>) {
    if (actionLoading) return;
    setActionLoading(true);
    setActionError("");
    try {
      await apiFetch(path, { method: "POST", body: JSON.stringify(body) });
      invalidateApiCache("/api/qa/missing-inclusion-list");
      setSelected(new Set());
      await refresh();
    } catch (err) {
      const message = err instanceof Error ? err.message : "Action failed";
      setActionError(message);
      if (err instanceof ApiError && err.status === 409) await refresh();
    } finally {
      setActionLoading(false);
    }
  }

  return (
    <section className="qa-page">
      <PageHeader
        eyebrow={meta.table ? `${meta.project_id}.${meta.dataset}.${meta.table}` : "DV360 SDF QA"}
        title="Missing Inclusion List"
        subtitle="Line items with spend yesterday, no LI site/app/channel include, and no advertiser-level channel include."
        loading={loading}
        onRefresh={() => {
          invalidateApiCache("/api/qa/missing-inclusion-list");
          return refresh();
        }}
        onDownload={() => downloadCsv("qa-missing-inclusion-list.csv", sortedRows)}
      />
      <MetricStrip metrics={[
        { label: "Line items", value: num(sortedRows.length), tone: sortedRows.length && status !== "SNOOZED" ? "warn" : "" },
        { label: "Advertisers", value: num(advertiserCount), tone: sortedRows.length && status !== "SNOOZED" ? "warn" : "" },
        { label: "Insertion orders", value: num(ioCount), tone: sortedRows.length && status !== "SNOOZED" ? "warn" : "" },
        { label: "Spend date", value: String(meta.spend_date || meta.run_date || "N/A") },
        {
          label: "Yesterday spend",
          value: visibleCurrencies.size <= 1 ? currencyCode(totalSpend, sortedRows[0]?.ADVERTISER_CURRENCY) : "Mixed currencies",
          tone: sortedRows.length ? "warn" : ""
        }
      ]} />
      <section className="toolbar">
        <div className="searchbox">
          <Search size={16} />
          <input
            name="qa-missing-inclusion-search"
            placeholder="Search advertisers, IOs, line items..."
            autoComplete="off"
            value={query}
            onChange={(event) => setQuery(event.target.value)}
          />
        </div>
        <div className="segmented">
          {["OPEN", "SNOOZED", "ALL"].map((option) => (
            <button key={option} className={status === option ? "active" : ""} onClick={() => setStatus(option)}>{option}</button>
          ))}
        </div>
        <button className="toolbar-export" onClick={() => downloadCsv("qa-missing-inclusion-list.csv", sortedRows)} disabled={!sortedRows.length}>
          <Download size={15} /> CSV
        </button>
        <div className="selected-chip"><SlidersHorizontal size={15} /> {selectedAlerts.length} selected</div>
      </section>
      <DataState loading={loading && !hasLoaded} error={error} empty={!sortedRows.length}>
        <DataTable
          rows={sortedRows}
          selected={selected}
          setSelected={setSelected}
          idKey="ROW_ID"
          sort={sort}
          onSort={(key) => setSort((current) => nextSort(current, key))}
          columns={visibleColumns}
          renderCell={(key, value, row) => {
            if (key === "ADVERTISER") {
              return <LinkedCell href={row.ADVERTISER_URL}>{String(value ?? "")}</LinkedCell>;
            }
            if (key === "INSERTION_ORDER") {
              return <LinkedCell href={row.INSERTION_ORDER_URL}>{String(value ?? "")}</LinkedCell>;
            }
            if (key === "LINE_ITEM") {
              return <LinkedCell href={row.LINE_ITEM_URL}>{String(value ?? "")}</LinkedCell>;
            }
            return null;
          }}
          rowClassName={(row) => row.QA_SNOOZE_STATE === "SNOOZED" ? "snoozed-row" : ""}
          format={(key, value, row) => {
            if (key === "YESTERDAY_SPEND") return currencyCode(value, row.ADVERTISER_CURRENCY);
            if (key === "SNOOZE_END_DATE" && !value && row.QA_SNOOZE_STATE === "SNOOZED") return "Permanent";
            return String(value ?? "");
          }}
        />
      </DataState>
      <ActionDock selectedCount={selectedAlerts.length} onClear={() => setSelected(new Set())}>
        <SnoozeButton
          endpoint="/api/qa/missing-inclusion-list/snooze"
          alerts={selectedAlerts}
          onSubmitStart={(alerts, reason, endDate) => applyOptimisticSnooze(alerts, reason, endDate)}
          onDone={() => { void refresh(); }}
          onError={(message) => { setActionError(message); void refresh(); }}
          onConflict={() => void refresh()}
        />
        {status !== "OPEN" && (
          <button className="dock-button" disabled={!selectedSnoozedAlerts.length || actionLoading} onClick={() => {
            applyOptimisticUnsnooze(selectedSnoozedAlerts);
            void postAction("/api/qa/missing-inclusion-list/unsnooze", { alerts: selectedSnoozedAlerts });
          }}>
            {actionLoading ? <Loader2 className="spin" size={15} /> : <Check size={15} />} Unsnooze
          </button>
        )}
        {actionError && <span className="dock-error">{actionError}</span>}
      </ActionDock>
    </section>
  );
}

function TablePagination(props: { page: number; totalPages: number; totalRows: number; pageSize: number; onPageChange: (page: number) => void }) {
  if (props.totalRows <= props.pageSize) return null;
  const start = (props.page - 1) * props.pageSize + 1;
  const end = Math.min(props.totalRows, props.page * props.pageSize);
  return (
    <div className="table-pagination">
      <span>{num(start)}-{num(end)} of {num(props.totalRows)}</span>
      <div className="pagination-actions">
        <button className="ghost-button" disabled={props.page <= 1} onClick={() => props.onPageChange(props.page - 1)}>Previous</button>
        <span>Page {num(props.page)} of {num(props.totalPages)}</span>
        <button className="ghost-button" disabled={props.page >= props.totalPages} onClick={() => props.onPageChange(props.page + 1)}>Next</button>
      </div>
    </div>
  );
}

function ColumnChooser(props: {
  columns: Array<[string, string]>;
  hiddenColumns: Set<string>;
  onToggle: (key: string) => void;
}) {
  const [open, setOpen] = React.useState(false);
  const visibleCount = props.columns.filter(([key]) => !props.hiddenColumns.has(key)).length;

  return (
    <div className="column-chooser">
      <button className="toolbar-export" type="button" onClick={() => setOpen((current) => !current)}>
        <SlidersHorizontal size={15} /> Columns
      </button>
      {open && (
        <div className="column-chooser-menu">
          <div className="column-filter-head">
            <strong>Columns</strong>
            <button type="button" onClick={() => setOpen(false)} aria-label="Close columns"><X size={13} /></button>
          </div>
          <div className="column-filter-options">
            {props.columns.map(([key, label]) => {
              const checked = !props.hiddenColumns.has(key);
              return (
                <label key={key} className="column-filter-option">
                  <input
                    type="checkbox"
                    checked={checked}
                    disabled={checked && visibleCount <= 1}
                    onChange={() => props.onToggle(key)}
                  />
                  <span>{label}</span>
                </label>
              );
            })}
          </div>
        </div>
      )}
    </div>
  );
}

function Toolbar(props: {
  query: string;
  setQuery: (value: string) => void;
  status: string;
  setStatus: (value: string) => void;
  statuses: string[];
  selectedCount: number;
  onDownload?: () => void;
  downloadDisabled?: boolean;
  liveOnly?: boolean;
  setLiveOnly?: (value: boolean) => void;
  extraControls?: React.ReactNode;
  showSelection?: boolean;
}) {
  return (
    <section className="toolbar">
      <div className="searchbox">
        <Search size={16} />
        <input
          name="alerts-table-search"
          placeholder="Search refs, campaigns, advertisers..."
          autoComplete="off"
          value={props.query}
          onChange={(event) => props.setQuery(event.target.value)}
        />
      </div>
      {props.statuses.length > 0 && (
        <div className="segmented">
          {props.statuses.map((status) => (
            <button key={status} className={props.status === status ? "active" : ""} onClick={() => props.setStatus(status)}>{status}</button>
          ))}
        </div>
      )}
      {props.setLiveOnly && (
        <label className="toolbar-check">
          <input type="checkbox" checked={Boolean(props.liveOnly)} onChange={(event) => props.setLiveOnly?.(event.target.checked)} />
          Live only
        </label>
      )}
      {props.extraControls}
      {props.onDownload && (
        <button className="toolbar-export" onClick={props.onDownload} disabled={props.downloadDisabled}>
          <Download size={15} /> CSV
        </button>
      )}
      {props.showSelection !== false && <div className="selected-chip"><SlidersHorizontal size={15} /> {props.selectedCount} selected</div>}
    </section>
  );
}

function DataTable(props: {
  rows: AnyRow[];
  selected: Set<string>;
  setSelected: (selected: Set<string>) => void;
  idKey: string;
  sort: SortState;
  onSort: (key: string) => void;
  columns: Array<[string, string]>;
  format: (key: string, value: unknown, row: AnyRow) => string;
  renderCell?: (key: string, value: unknown, row: AnyRow) => React.ReactNode | null;
  headerHelp?: Record<string, string>;
  trailingControl?: { expanded: boolean; label: string; onToggle: () => void };
  rowClassName?: (row: AnyRow) => string;
  columnFilterOptions?: Record<string, string[]>;
  columnFilterExclusions?: Record<string, Set<string>>;
  onColumnFilterToggle?: (key: string, value: string) => void;
  onColumnFilterClear?: (key: string) => void;
  selectable?: boolean;
}) {
  const [openFilterKey, setOpenFilterKey] = React.useState<string | null>(null);

  return (
    <div className="table-wrap">
      {props.trailingControl && (
        <button
          className={`table-floating-toggle ${props.trailingControl.expanded ? "active" : ""}`}
          type="button"
          onClick={props.trailingControl.onToggle}
          aria-label={props.trailingControl.label}
          title={props.trailingControl.label}
        >
          {props.trailingControl.expanded ? <Minus size={17} /> : <Plus size={17} />}
        </button>
      )}
      <table>
        <thead>
          <tr>
            {props.selectable !== false && <th className="select-col"><ArrowDownUp size={14} /></th>}
            {props.columns.map(([key, label]) => {
              const active = props.sort?.key === key;
              const filterOptions = props.columnFilterOptions?.[key] || [];
              const excludedValues = props.columnFilterExclusions?.[key] || new Set<string>();
              const filterActive = excludedValues.size > 0;
              return (
                <th key={key}>
                  <div className="header-control">
                    <button
                      className={`sort-header ${active ? "active" : ""}`}
                      type="button"
                      onClick={() => props.onSort(key)}
                      aria-sort={active ? (props.sort?.direction === "asc" ? "ascending" : "descending") : "none"}
                    >
                      <span className="header-label">
                        {label}
                        {props.headerHelp?.[key] && (
                          <span className="header-help" title={props.headerHelp[key]} aria-label={props.headerHelp[key]}>?</span>
                        )}
                      </span>
                      {active ? (
                        props.sort?.direction === "asc" ? <ArrowUp size={13} /> : <ArrowDown size={13} />
                      ) : (
                        <ArrowDownUp size={13} />
                      )}
                    </button>
                    {filterOptions.length > 0 && props.onColumnFilterToggle && (
                      <div className="column-filter">
                        <button
                          className={`column-filter-button ${filterActive ? "active" : ""}`}
                          type="button"
                          title={`Filter ${label}`}
                          aria-label={`Filter ${label}`}
                          onClick={() => setOpenFilterKey((current) => current === key ? null : key)}
                        >
                          <Filter size={13} />
                        </button>
                        {openFilterKey === key && (
                          <div className="column-filter-menu">
                            <div className="column-filter-head">
                              <strong>{label}</strong>
                              <button type="button" onClick={() => setOpenFilterKey(null)} aria-label="Close filter"><X size={13} /></button>
                            </div>
                            <div className="column-filter-actions">
                              <span>{num(excludedValues.size)} hidden</span>
                              <button type="button" onClick={() => props.onColumnFilterClear?.(key)}>Show all</button>
                            </div>
                            <div className="column-filter-options">
                              {filterOptions.map((option) => (
                                <label key={option || "__blank__"} className="column-filter-option">
                                  <input
                                    type="checkbox"
                                    checked={!excludedValues.has(option)}
                                    onChange={() => props.onColumnFilterToggle?.(key, option)}
                                  />
                                  <span>{option || "(blank)"}</span>
                                </label>
                              ))}
                            </div>
                          </div>
                        )}
                      </div>
                    )}
                  </div>
                </th>
              );
            })}
          </tr>
        </thead>
        <tbody>
          {props.rows.map((row) => {
            const id = String(row[props.idKey]);
            const checked = props.selected.has(id);
            const rowClassName = [checked ? "selected" : "", props.rowClassName?.(row) || ""].filter(Boolean).join(" ");
            return (
              <tr key={id} className={rowClassName}>
                {props.selectable !== false && (
                  <td className="select-col">
                    <input
                      type="checkbox"
                      checked={checked}
                      onChange={(event) => {
                        const next = new Set(props.selected);
                        if (event.target.checked) next.add(id);
                        else next.delete(id);
                        props.setSelected(next);
                      }}
                    />
                  </td>
                )}
                {props.columns.map(([key]) => {
                  const customCell = props.renderCell?.(key, row[key], row);
                  return (
                    <td key={key} className={key === "DELIVERY_PACING_RATIO" ? "strong-cell" : ""} title={customCell ? "" : String(row[key] ?? "")}>
                      {customCell ?? props.format(key, row[key], row)}
                    </td>
                  );
                })}
              </tr>
            );
          })}
        </tbody>
      </table>
    </div>
  );
}

function ProgressCell(props: { timeProgress: number; outcomeLabel: "Delivery" | "Spend"; outcomeProgress: number }) {
  return (
    <div className="progress-cell">
      <ProgressBar label="Time" value={props.timeProgress} tone="time" />
      <ProgressBar label={props.outcomeLabel} value={props.outcomeProgress} tone="delivery" />
    </div>
  );
}

function ProgressBar(props: { label: string; value: number; tone: "time" | "delivery" }) {
  const clamped = Math.max(0, Math.min(props.value, 1));
  return (
    <div className="progress-line">
      <span>{props.label}</span>
      <div className="progress-track" aria-label={`${props.label} ${wholePct(props.value)}`}>
        <div className={`progress-fill ${props.tone}`} style={{ width: `${clamped * 100}%` }} />
      </div>
      <strong>{wholePct(props.value)}</strong>
    </div>
  );
}

function DataState(props: { loading: boolean; error: string; empty: boolean; children: React.ReactNode }) {
  if (props.loading) return <div className="state-box"><Loader2 className="spin" /> Loading live data...</div>;
  if (props.error) return <div className="state-box error"><AlertTriangle /> {props.error}</div>;
  if (props.empty) return <div className="state-box"><Clock3 /> No rows match the current view.</div>;
  return <>{props.children}</>;
}

function SnoozeButton(props: {
  endpoint: string;
  alerts: Array<Record<string, string>>;
  onDone: () => void;
  onSubmitStart?: (alerts: Array<Record<string, string>>, reason: string, endDate: string | null) => void;
  onError?: (message: string) => void;
  onConflict?: () => void;
  inline?: boolean;
}) {
  const [open, setOpen] = React.useState(Boolean(props.inline));
  const [reason, setReason] = React.useState("");
  const [endDate, setEndDate] = React.useState(() => todayInTimeZone("Pacific/Auckland"));
  const [permanent, setPermanent] = React.useState(false);
  const [loading, setLoading] = React.useState(false);

  React.useEffect(() => {
    if (props.inline) setOpen(true);
  }, [props.inline]);

  async function submit() {
    setLoading(true);
    const nextEndDate = permanent ? null : endDate || todayInTimeZone("Pacific/Auckland");
    props.onSubmitStart?.(props.alerts, reason, nextEndDate);
    try {
      await apiFetch(props.endpoint, {
        method: "POST",
        body: JSON.stringify({ alerts: props.alerts, reason, end_date: nextEndDate })
      });
      setOpen(Boolean(props.inline));
      setReason("");
      setEndDate(todayInTimeZone("Pacific/Auckland"));
      setPermanent(false);
      props.onDone();
    } catch (err) {
      const message = err instanceof Error ? err.message : "Snooze failed";
      props.onError?.(message);
      if (err instanceof ApiError && err.status === 409) props.onConflict?.();
    } finally {
      setLoading(false);
    }
  }

  if (!open) {
    return <button className="dock-button" disabled={!props.alerts.length} onClick={() => setOpen(true)}><Clock3 size={15} /> Snooze</button>;
  }

  return (
    <>
      <input
        className="dock-input wide"
        name="snooze-reason"
        placeholder="Snooze reason"
        autoComplete="off"
        value={reason}
        onChange={(event) => setReason(event.target.value)}
      />
      <label className="dock-check">
        <input type="checkbox" checked={permanent} onChange={(event) => setPermanent(event.target.checked)} />
        Permanent
      </label>
      {!permanent && (
        <input
          className="dock-input"
          name="snooze-end-date"
          type="date"
          autoComplete="off"
          min={todayInTimeZone("Pacific/Auckland")}
          value={endDate}
          onChange={(event) => setEndDate(event.target.value)}
        />
      )}
      <button className="dock-button" disabled={!reason || (!permanent && !endDate) || loading} onClick={() => void submit()}>
        {loading ? <Loader2 className="spin" size={15} /> : <Clock3 size={15} />} Snooze
      </button>
    </>
  );
}

function ActionDock(props: { selectedCount: number; onClear: () => void; children?: React.ReactNode }) {
  return (
    <div className={`action-dock ${props.selectedCount ? "visible" : ""}`}>
      <span>{props.selectedCount} selected</span>
      {props.children}
      <button className="icon-button" title="Clear selection" onClick={props.onClear}><X size={15} /></button>
    </div>
  );
}

type JobDetailFormat = "text" | "number" | "currency" | "percent" | "boolean";
type JobDetailField = [key: string, label: string, format?: JobDetailFormat];

function JobDetailValue({ row, field }: { row: AnyRow; field: JobDetailField }) {
  const [key, label, format = "text"] = field;
  const value = row[key];
  let display = "—";
  if (value !== null && value !== undefined && value !== "") {
    if (format === "number") display = num(value);
    else if (format === "currency") display = currency(value);
    else if (format === "percent") display = pct(value);
    else if (format === "boolean") display = Boolean(value) ? "Yes" : "No";
    else display = String(value);
  }
  return <div className="job-detail-field"><dt>{label}</dt><dd>{display}</dd></div>;
}

function jobNarrativeText(value: string | number | boolean | null) {
  const text = String(value || "—");
  return text
    .replace(/&#(\d+);/g, (_, code: string) => String.fromCodePoint(Number(code)))
    .replace(/&#x([0-9a-f]+);/gi, (_, code: string) => String.fromCodePoint(Number.parseInt(code, 16)))
    .replaceAll("&amp;", "&")
    .replaceAll("&quot;", "\"")
    .replaceAll("&#39;", "'")
    .replaceAll("&lt;", "<")
    .replaceAll("&gt;", ">");
}

function JobDetailsPage({ canUseCampaignIntelligence }: { canUseCampaignIntelligence: boolean }) {
  const [lookupType, setLookupType] = React.useState<JobLookupType>("job_number");
  const [lookupValue, setLookupValue] = React.useState("");
  const [payload, setPayload] = React.useState<ApiEnvelope<AnyRow> | null>(null);
  const [loading, setLoading] = React.useState(false);
  const [error, setError] = React.useState("");
  const [hasSearched, setHasSearched] = React.useState(false);
  const [intelligence, setIntelligence] = React.useState<IntelligencePayload | null>(null);
  const [intelligenceLoading, setIntelligenceLoading] = React.useState(false);
  const [intelligenceError, setIntelligenceError] = React.useState("");
  const [historyOpen, setHistoryOpen] = React.useState(false);
  const [reviewingClaimId, setReviewingClaimId] = React.useState("");

  const overviewFields: JobDetailField[] = [
    ["JOB_NUMBER", "Job number"],
    ["ADVERTISER_NAME", "Advertiser"],
    ["ADVERTISER_CATEGORY", "Advertiser category"],
    ["CAMPAIGN_NAME", "Campaign"],
    ["LOCATION_TEXT", "Line item description"],
    ["PROPERTY_NAME", "Property"],
    ["DATASOURCE_NAME", "Data source"],
    ["GOAL_TYPE_REPORTING", "Goal type"],
    ["SALES_CHANNEL", "Sales channel"],
    ["STRATEGY", "Strategy"]
  ];
  const ownerFields: JobDetailField[] = [
    ["START_DATE", "Start date"],
    ["END_DATE", "End date"],
    ["ACCOUNT_MANAGER_NAME", "Account manager"],
    ["CAMPAIGN_LEAD", "Campaign lead"],
    ["TRAFFICKER_NAME", "Trafficker"],
    ["CLIENT_CONTACT", "Client contact"],
    ["CLIENT_EMAIL", "Client email"]
  ];
  const commercialFields: JobDetailField[] = [
    ["NUM_UNITS", "Booked units", "number"],
    ["RATING_METHOD", "Rating method"],
    ["ACTUAL_PRICE", "Actual price", "currency"],
    ["NET_BILLABLE_AMOUNT", "Net billable", "currency"],
    ["NET_SPEND", "Net spend", "currency"],
    ["OUR_COST", "Our cost / net cost", "currency"],
    ["IO_MARGIN_RATE", "IO margin rate", "percent"]
  ];
  const traffickingFields: JobDetailField[] = [
    ["TRAFFICKING_STATUS", "Trafficking status"],
    ["CREATIVE_RECEIVED", "Creative received"],
    ["CREATIVE_TRAFFICKED", "Creative trafficked"],
    ["CAMPAIGN_COMPLETE", "Campaign complete"],
    ["AD_SERVING", "Ad serving"]
  ];
  const deliveryFields: JobDetailField[] = [
    ["DELIVERY_FIRST_DATE", "First delivery date"],
    ["DELIVERY_LAST_DATE", "Latest delivery date"],
    ["DELIVERY_DATASOURCES", "Delivery sources"],
    ["TOTAL_IMPRESSIONS", "Impressions", "number"],
    ["TOTAL_CLICKS", "Clicks", "number"],
    ["TOTAL_LINK_CLICKS", "Link clicks", "number"],
    ["TOTAL_DELIVERY_COST", "Delivery cost", "currency"],
    ["TOTAL_VIDEO_PLAYS", "Video plays", "number"],
    ["TOTAL_VIDEO_COMPLETIONS", "Video completions", "number"],
    ["TOTAL_SPOTS", "Spots", "number"],
    ["TOTAL_MEASURABLE_IMPRESSIONS", "Measurable impressions", "number"],
    ["TOTAL_VIEWABLE_IMPRESSIONS", "Viewable impressions", "number"]
  ];
  const provenanceFields: JobDetailField[] = [
    ["TRAFFICKING_MATCHED", "Matched to trafficking report", "boolean"],
    ["BUY_SOURCE_CONFLICT", "Buy source conflict", "boolean"],
    ["BUY_SOURCE_ROW_COUNT", "Buy source rows", "number"],
    ["TRAFFICKING_SOURCE_FILENAME", "Trafficking source file"],
    ["TRAFFICKING_REPORT_RECEIVED_AT", "Report received"],
    ["TRAFFICKING_LAST_UPDATED_AT", "Trafficking last updated"],
    ["TRAFFICKING_LAST_SEEN_AT", "Trafficking last seen"]
  ];

  async function search(event: React.FormEvent) {
    event.preventDefault();
    const value = lookupValue.trim();
    if (!value) {
      setError(lookupType === "job_number" ? "Enter a job number." : "Enter a line item ID (OUR_REF)." );
      return;
    }
    setLoading(true);
    setError("");
    setHasSearched(true);
    try {
      const params = new URLSearchParams({ lookup_type: lookupType, value });
      const result = await apiFetch<ApiEnvelope<AnyRow>>(`/api/automation/job-details?${params.toString()}`);
      setPayload(result);
    } catch (err) {
      setPayload(null);
      setError(err instanceof Error ? err.message : "Job details lookup failed.");
    } finally {
      setLoading(false);
    }
  }

  function changeLookupType(nextType: JobLookupType) {
    setLookupType(nextType);
    setLookupValue("");
    setPayload(null);
    setError("");
    setHasSearched(false);
  }

  const rows = payload?.rows || [];
  const uniqueJobs = Array.from(new Set(rows.map((row) => String(row.JOB_NUMBER || "")).filter(Boolean)));
  const advertisers = Array.from(new Set(rows.map((row) => String(row.ADVERTISER_NAME || "")).filter(Boolean)));
  const campaigns = Array.from(new Set(rows.map((row) => String(row.CAMPAIGN_NAME || "")).filter(Boolean)));
  const intelligenceJobNumber = uniqueJobs.length === 1 ? uniqueJobs[0] : "";

  React.useEffect(() => {
    if (!canUseCampaignIntelligence || !intelligenceJobNumber) {
      setIntelligence(null);
      setIntelligenceError("");
      return;
    }
    let active = true;
    setIntelligenceLoading(true);
    setIntelligenceError("");
    apiFetch<IntelligencePayload>(`/api/campaign-intelligence/jobs/${encodeURIComponent(intelligenceJobNumber)}`)
      .then((result) => {
        if (active) setIntelligence(result);
      })
      .catch((err) => {
        if (active) setIntelligenceError(err instanceof Error ? err.message : "Campaign intelligence failed to load.");
      })
      .finally(() => {
        if (active) setIntelligenceLoading(false);
      });
    return () => {
      active = false;
    };
  }, [canUseCampaignIntelligence, intelligenceJobNumber]);

  async function reviewClaim(claim: IntelligenceClaim, action: "verify" | "reject" | "correct") {
    let correctedSummary = "";
    if (action === "correct") {
      correctedSummary = window.prompt("Correct this claim", claim.summary)?.trim() || "";
      if (!correctedSummary) return;
    }
    setReviewingClaimId(claim.claim_id);
    setIntelligenceError("");
    try {
      const result = await apiFetch<IntelligencePayload>(`/api/campaign-intelligence/claims/${encodeURIComponent(claim.claim_id)}/review`, {
        method: "POST",
        body: JSON.stringify({ action, corrected_summary: correctedSummary })
      });
      setIntelligence(result);
    } catch (err) {
      setIntelligenceError(err instanceof Error ? err.message : "Claim review failed.");
    } finally {
      setReviewingClaimId("");
    }
  }

  return (
    <section className="job-details-page">
      <header className="page-header">
        <div>
          <div className="eyebrow">Automation · Booking intelligence</div>
          <h1>Job details</h1>
          <p>Look up a complete booking by job number, or inspect one exact line item using its OUR_REF.</p>
        </div>
        <div className="page-header-side">
          <DataFreshnessStamp />
          {rows.length > 0 && (
            <div className="header-actions">
              {canUseCampaignIntelligence && intelligence && (
                <button className="ghost-button" onClick={() => setHistoryOpen(true)}>
                  <History size={16} /> Intelligence history
                </button>
              )}
              <button className="ghost-button" onClick={() => downloadCsv(`job-details-${lookupValue.trim()}.csv`, rows)}>
                <Download size={16} /> Export all fields
              </button>
            </div>
          )}
        </div>
      </header>

      <form className="job-lookup-panel" onSubmit={(event) => void search(event)}>
        <div className="segmented" aria-label="Lookup type">
          <button type="button" className={lookupType === "job_number" ? "active" : ""} onClick={() => changeLookupType("job_number")}>Job number</button>
          <button type="button" className={lookupType === "our_ref" ? "active" : ""} onClick={() => changeLookupType("our_ref")}>Line item ID</button>
        </div>
        <div className="searchbox job-lookup-input">
          <Search size={18} />
          <input
            value={lookupValue}
            onChange={(event) => setLookupValue(event.target.value)}
            placeholder={lookupType === "job_number" ? "Enter job number, e.g. 9054" : "Enter OUR_REF, e.g. 33316"}
            aria-label={lookupType === "job_number" ? "Job number" : "Line item ID"}
            autoFocus
          />
        </div>
        <button className="primary-button" type="submit" disabled={loading || !lookupValue.trim()}>
          {loading ? <Loader2 className="spin" size={17} /> : <Search size={17} />}
          {loading ? "Searching" : "Find booking"}
        </button>
      </form>

      {error && <div className="state-box error"><AlertTriangle size={18} /> {error}</div>}
      {!error && !hasSearched && (
        <div className="job-details-intro">
          <Search size={30} />
          <div><strong>Search live booking data</strong><span>Results include Buy Data, AdTeamPro trafficking descriptions, commercial fields, owners, dates, and delivery totals.</span></div>
        </div>
      )}
      {!error && hasSearched && !loading && rows.length === 0 && (
        <div className="state-box"><Clock3 size={18} /> No booking matched {lookupType === "job_number" ? "job number" : "OUR_REF"} {lookupValue.trim()}.</div>
      )}

      {rows.length > 0 && (
        <>
          <div className="job-result-summary">
            <article><span>Line items</span><strong>{payload?.meta.count_line_items || rows.length}</strong></article>
            <article><span>Booking periods</span><strong>{rows.length}</strong></article>
            <article><span>Job</span><strong>{uniqueJobs.join(", ") || "—"}</strong></article>
            <article><span>Advertiser</span><strong>{advertisers.join(", ") || "—"}</strong></article>
          </div>
          <div className="job-result-context">
            <div><span className="eyebrow">Campaign</span><strong>{campaigns.join(" · ") || "Campaign name unavailable"}</strong></div>
            <span>Live data from {payload?.meta.source_table || "BUY_DATA_ENHANCED"}</span>
          </div>

          <div className="job-detail-list">
            {rows.map((row, index) => (
              <article className="job-detail-card" key={String(row.BUY_ROW_KEY || `${row.OUR_REF}-${index}`)}>
                <header className="job-detail-card-head">
                  <div>
                    <span className="eyebrow">Line item · OUR_REF {String(row.OUR_REF || "—")}</span>
                    <h2>{String(row.LOCATION_TEXT || row.PROPERTY_NAME || "Line item details")}</h2>
                    <p>{String(row.PROPERTY_NAME || "Property unavailable")} · {String(row.START_DATE || "—")} to {String(row.END_DATE || "—")}</p>
                  </div>
                  <span className={`job-booking-status ${String(row.BOOKING_STATUS || "").toLowerCase()}`}>{String(row.BOOKING_STATUS || "Unknown status")}</span>
                </header>

                <div className="job-detail-columns">
                  <section className="job-detail-section">
                    <h3>Booking overview</h3>
                    <dl>{overviewFields.map((field) => <JobDetailValue key={field[0]} row={row} field={field} />)}</dl>
                  </section>
                  <section className="job-detail-section">
                    <h3>Schedule &amp; ownership</h3>
                    <dl>{ownerFields.map((field) => <JobDetailValue key={field[0]} row={row} field={field} />)}</dl>
                  </section>
                  <section className="job-detail-section">
                    <h3>Commercial</h3>
                    <dl>{commercialFields.map((field) => <JobDetailValue key={field[0]} row={row} field={field} />)}</dl>
                  </section>
                </div>

                <section className="job-detail-section job-detail-narratives">
                  <h3>AdTeamPro descriptions &amp; instructions</h3>
                  <div className="job-narrative-grid">
                    <div><span>Specification</span><p>{jobNarrativeText(row.SPECIFICATION_TEXT)}</p></div>
                    <div><span>Special requirements</span><p>{jobNarrativeText(row.SPECIAL_REQUIREMENTS)}</p></div>
                    <div><span>Trafficking instructions</span><p>{jobNarrativeText(row.TRAFFICKING_INSTRUCTIONS)}</p></div>
                  </div>
                </section>

                <div className="job-detail-columns job-detail-columns-wide">
                  <section className="job-detail-section">
                    <h3>Trafficking status</h3>
                    <dl>{traffickingFields.map((field) => <JobDetailValue key={field[0]} row={row} field={field} />)}</dl>
                  </section>
                  <section className="job-detail-section">
                    <h3>Delivery snapshot</h3>
                    <dl>{deliveryFields.map((field) => <JobDetailValue key={field[0]} row={row} field={field} />)}</dl>
                  </section>
                  <section className="job-detail-section">
                    <h3>Data provenance</h3>
                    <dl>{provenanceFields.map((field) => <JobDetailValue key={field[0]} row={row} field={field} />)}</dl>
                  </section>
                </div>
              </article>
            ))}
          </div>
          {canUseCampaignIntelligence && intelligenceJobNumber && (
            <OutlookIntelligencePanel
              payload={intelligence}
              loading={intelligenceLoading}
              error={intelligenceError}
              reviewingClaimId={reviewingClaimId}
              onReview={(claim, action) => void reviewClaim(claim, action)}
              onOpenHistory={() => setHistoryOpen(true)}
            />
          )}
        </>
      )}
      {historyOpen && intelligence && (
        <IntelligenceHistoryDrawer payload={intelligence} onClose={() => setHistoryOpen(false)} />
      )}
    </section>
  );
}

const INTELLIGENCE_CATEGORY_LABELS: Record<string, string> = {
  CLIENT_OBJECTIVE: "Client objectives",
  TRACKING_REQUIREMENT: "Tracking & KPIs",
  DECISION: "Decisions",
  CLIENT_PREFERENCE: "Preferences & constraints",
  OPEN_QUESTION: "Open questions",
  CHANGE: "Changes",
  ACTION: "Actions",
  DEADLINE: "Deadlines",
  BLOCKER: "Blockers",
  ASSET: "Assets & links",
  ASSUMPTION: "Assumptions"
};
const INTELLIGENCE_CATEGORY_ORDER = [
  "CLIENT_OBJECTIVE", "TRACKING_REQUIREMENT", "DECISION", "CLIENT_PREFERENCE",
  "OPEN_QUESTION", "CHANGE", "ACTION", "DEADLINE", "BLOCKER", "ASSET", "ASSUMPTION"
];

function intelligenceStatusLabel(status: IntelligenceStatus | string) {
  if (status === "NEEDS_VERIFICATION") return "Needs verification";
  return status.toLowerCase().replaceAll("_", " ").replace(/^./, (value) => value.toUpperCase());
}

function intelligenceDate(value?: string) {
  if (!value) return "Date unavailable";
  const date = new Date(value);
  return Number.isNaN(date.getTime()) ? value : date.toLocaleString();
}

function OutlookIntelligencePanel(props: {
  payload: IntelligencePayload | null;
  loading: boolean;
  error: string;
  reviewingClaimId: string;
  onReview: (claim: IntelligenceClaim, action: "verify" | "reject" | "correct") => void;
  onOpenHistory: () => void;
}) {
  const claims = props.payload?.claims || [];
  const currentClaims = claims.filter((claim) => claim.status === "NEEDS_VERIFICATION" || claim.status === "VERIFIED");
  const categories = INTELLIGENCE_CATEGORY_ORDER
    .map((category) => ({ category, claims: currentClaims.filter((claim) => claim.category === category) }))
    .filter((group) => group.claims.length > 0);
  const otherClaims = currentClaims.filter((claim) => !INTELLIGENCE_CATEGORY_ORDER.includes(claim.category));
  if (otherClaims.length) categories.push({ category: "OTHER", claims: otherClaims });
  return (
    <section className="outlook-intelligence-panel">
      <header className="outlook-intelligence-head">
        <div>
          <div className="eyebrow">Outlook · Campaign intelligence</div>
          <h2>The living brief from campaign email</h2>
          <p>What the client wants, what changed, what was decided, and what still needs attention.</p>
        </div>
        <div className="outlook-intelligence-actions">
          {Boolean(props.payload?.meta.needs_verification) && (
            <span className="intelligence-review-count"><AlertTriangle size={15} /> {props.payload?.meta.needs_verification} need verification</span>
          )}
          <button className="ghost-button" onClick={props.onOpenHistory} disabled={!props.payload}>
            <History size={16} /> History
          </button>
        </div>
      </header>
      {props.loading && <div className="state-box"><Loader2 className="spin" size={18} /> Loading Outlook intelligence...</div>}
      {props.error && <div className="state-box error"><AlertTriangle size={18} /> {props.error}</div>}
      {!props.loading && !props.error && !currentClaims.length && (
        <div className="intelligence-empty">
          <Mail size={24} />
          <div><strong>No Outlook intelligence for this job yet</strong><span>The secure review area is ready. Claims will appear here once Outlook ingestion is connected.</span></div>
        </div>
      )}
      {Boolean(categories.length) && (
        <div className="intelligence-sections">
          <div className="intelligence-overview">
            <article><span>Current facts</span><strong>{currentClaims.length}</strong></article>
            <article><span>Open actions</span><strong>{props.payload?.actions.filter((action) => ["OPEN", "IN_PROGRESS", "NEEDS_VERIFICATION"].includes(action.status)).length || 0}</strong></article>
            <article className={props.payload?.meta.needs_verification ? "needs-review" : ""}><span>Needs verification</span><strong>{props.payload?.meta.needs_verification || 0}</strong></article>
          </div>
          {categories.map((group) => (
            <section className="intelligence-section" key={group.category}>
              <header><div><span className="eyebrow">Campaign intelligence</span><h3>{INTELLIGENCE_CATEGORY_LABELS[group.category] || group.category}</h3></div><span>{group.claims.length}</span></header>
              <div className="intelligence-claims">
                {group.claims.map((claim) => {
                  const reviewing = props.reviewingClaimId === claim.claim_id;
                  return (
                    <article className={`intelligence-claim ${claim.status.toLowerCase()}`} key={claim.claim_id}>
                      <div className="intelligence-claim-top">
                        <span className="intelligence-category">{claim.item_status || (claim.category === "OPEN_QUESTION" ? "Open" : "Current")}</span>
                        <span className={`intelligence-status ${claim.status.toLowerCase()}`}>
                          {claim.status === "VERIFIED" ? <ShieldCheck size={14} /> : <AlertTriangle size={14} />}
                          {intelligenceStatusLabel(claim.status)}
                        </span>
                      </div>
                      <h3>{claim.summary}</h3>
                      {claim.detail && <p>{claim.detail}</p>}
                      {(claim.current_value || claim.proposed_value) && (
                        <div className="intelligence-change-values">
                          <span><small>Previous</small><strong>{claim.current_value || "—"}</strong></span>
                          <ArrowRight size={16} />
                          <span><small>Current / proposed</small><strong>{claim.proposed_value || "—"}</strong></span>
                        </div>
                      )}
                      {(claim.owner || claim.due_at || claim.priority) && <div className="intelligence-operational-meta">
                        {claim.owner && <span>Owner <strong>{claim.owner}</strong></span>}
                        {claim.due_at && <span>Due <strong>{intelligenceDate(claim.due_at)}</strong></span>}
                        {claim.priority && <span>Priority <strong>{intelligenceStatusLabel(claim.priority)}</strong></span>}
                      </div>}
                      {claim.evidence_excerpt && <blockquote className="intelligence-evidence">“{claim.evidence_excerpt}”</blockquote>}
                      <div className="intelligence-source">
                        <span>{claim.source_sender_name || claim.source_sender_email || "Unknown sender"}</span>
                        <span>{claim.source_subject || "Outlook message"}</span>
                        <span>{intelligenceDate(claim.source_received_at)}</span>
                        {typeof claim.confidence === "number" && <span>{Math.round(claim.confidence * (claim.confidence <= 1 ? 100 : 1))}% confidence</span>}
                      </div>
                      <div className="intelligence-claim-actions">
                        {claim.source_web_link && <a className="ghost-button" href={claim.source_web_link} target="_blank" rel="noreferrer"><Eye size={15} /> View email</a>}
                        {claim.status === "NEEDS_VERIFICATION" && <>
                          <button className="ghost-button" disabled={reviewing} onClick={() => props.onReview(claim, "correct")}>Correct</button>
                          <button className="ghost-button danger" disabled={reviewing} onClick={() => props.onReview(claim, "reject")}>Reject</button>
                          <button className="primary-button" disabled={reviewing} onClick={() => props.onReview(claim, "verify")}>
                            {reviewing ? <Loader2 className="spin" size={15} /> : <Check size={15} />} Verify
                          </button>
                        </>}
                      </div>
                    </article>
                  );
                })}
              </div>
            </section>
          ))}
        </div>
      )}
    </section>
  );
}

function IntelligenceHistoryDrawer({ payload, onClose }: { payload: IntelligencePayload; onClose: () => void }) {
  return (
    <div className="intelligence-drawer-backdrop" role="presentation" onMouseDown={onClose}>
      <aside className="intelligence-drawer" role="dialog" aria-modal="true" aria-label="Intelligence history" onMouseDown={(event) => event.stopPropagation()}>
        <header>
          <div><span className="eyebrow">Job {payload.meta.job_number}</span><h2>Intelligence history</h2></div>
          <button className="icon-button" title="Close history" onClick={onClose}><X size={18} /></button>
        </header>
        {!payload.history.length && <div className="intelligence-empty"><History size={22} /><div><strong>No review history yet</strong><span>Verification and correction events will appear here.</span></div></div>}
        <div className="intelligence-history-list">
          {payload.history.map((event) => (
            <article key={event.event_id}>
              <span className="intelligence-history-marker"><History size={14} /></span>
              <div>
                <strong>{event.action.toLowerCase().replaceAll("_", " ")}</strong>
                {event.previous_status !== event.new_status && <p>{intelligenceStatusLabel(event.previous_status || "Unknown")} → {intelligenceStatusLabel(event.new_status || "Unknown")}</p>}
                {event.previous_summary !== event.new_summary && <p>“{event.previous_summary}” → “{event.new_summary}”</p>}
                {event.note && <p>{event.note}</p>}
                <small>{event.actor} · {intelligenceDate(event.event_at)}</small>
              </div>
            </article>
          ))}
        </div>
      </aside>
    </div>
  );
}

function IntelligencePreviewPage() {
  const [historyOpen, setHistoryOpen] = React.useState(false);
  const payload: IntelligencePayload = {
    claims: [
      {
        claim_id: "preview-change",
        job_number: "9054",
        category: "CHANGE",
        summary: "Campaign launch requested to move to 5 November",
        detail: "The email requests a date change but does not confirm that the booking has been updated.",
        status: "NEEDS_VERIFICATION",
        confidence: 0.72,
        current_value: "1 November",
        proposed_value: "5 November",
        source_subject: "Please update the campaign launch date",
        source_sender_name: "Mia Thompson",
        source_received_at: "2026-11-28T02:15:00Z"
      },
      {
        claim_id: "preview-decision",
        job_number: "9054",
        category: "DECISION",
        summary: "Revised tracking tags approved for publication",
        status: "VERIFIED",
        confidence: 0.97,
        source_subject: "Tracking tags approved — please publish",
        source_sender_name: "Jordan Lee",
        source_received_at: "2026-11-29T21:40:00Z"
      }
    ],
    history: [
      {
        event_id: "preview-history",
        claim_id: "preview-decision",
        action: "VERIFY",
        previous_status: "NEEDS_VERIFICATION",
        new_status: "VERIFIED",
        actor: "ashwin@acquirenz.com",
        event_at: "2026-11-30T14:25:00Z"
      }
    ],
    actions: [],
    current_summary: {},
    meta: { job_number: "9054", claim_count: 2, needs_verification: 1, history_count: 1, action_count: 0 }
  };
  return (
    <section className="job-details-page">
      <header className="page-header"><div><div className="eyebrow">Development preview</div><h1>Job 9054</h1><p>Campaign Intelligence visual check.</p></div></header>
      <OutlookIntelligencePanel
        payload={payload}
        loading={false}
        error=""
        reviewingClaimId=""
        onReview={() => undefined}
        onOpenHistory={() => setHistoryOpen(true)}
      />
      {historyOpen && <IntelligenceHistoryDrawer payload={payload} onClose={() => setHistoryOpen(false)} />}
    </section>
  );
}

function AdminPage({ isAdmin }: { isAdmin: boolean }) {
  const [defaults, setDefaults] = React.useState<AutomationDefaults | null>(null);
  const [recipients, setRecipients] = React.useState("");
  const [forceAlert, setForceAlert] = React.useState(true);
  const [forceDryRun, setForceDryRun] = React.useState(true);
  const [campaignResult, setCampaignResult] = React.useState<AutomationResult | null>(null);
  const [trafficSyncResult, setTrafficSyncResult] = React.useState<AutomationResult | null>(null);
  const [dailyResult, setDailyResult] = React.useState<AutomationResult | null>(null);
  const [qaResult, setQaResult] = React.useState<AutomationResult | null>(null);
  const [missingQaResult, setMissingQaResult] = React.useState<AutomationResult | null>(null);
  const [supermetricsResult, setSupermetricsResult] = React.useState<AutomationResult | null>(null);
  const [loading, setLoading] = React.useState<"campaign" | "trafficSync" | "daily" | "qa" | "missingQa" | "supermetrics" | "defaults" | "">("defaults");
  const [error, setError] = React.useState("");

  React.useEffect(() => {
    if (!isAdmin) return;
    setLoading("defaults");
    apiFetch<AutomationDefaults>("/api/admin/automations")
      .then((data) => {
        setDefaults(data);
        setRecipients(data.campaign_alert.recipients || "");
        setForceDryRun((data.daily_trafficking.dry_run_mode || "true").toLowerCase() !== "false");
        setError("");
      })
      .catch((err) => setError(err instanceof Error ? err.message : "Failed to load admin settings."))
      .finally(() => setLoading(""));
  }, [isAdmin]);

  async function runCampaignAlert() {
    setLoading("campaign");
    setError("");
    setCampaignResult(null);
    try {
      const result = await apiFetch<AutomationResult>("/api/admin/automations/campaign-alert", {
        method: "POST",
        body: JSON.stringify({ recipients, force_run: forceAlert })
      });
      setCampaignResult(result);
    } catch (err) {
      setError(err instanceof Error ? err.message : "Campaign alert run failed.");
    } finally {
      setLoading("");
    }
  }

  async function runDailyTrafficking() {
    setLoading("daily");
    setError("");
    setDailyResult(null);
    try {
      const result = await apiFetch<AutomationResult>("/api/admin/automations/daily-trafficking", {
        method: "POST",
        body: JSON.stringify({ force_dry_run: forceDryRun })
      });
      setDailyResult(result);
    } catch (err) {
      setError(err instanceof Error ? err.message : "Daily trafficking run failed.");
    } finally {
      setLoading("");
    }
  }

  async function runTraffickingBigQuerySync() {
    setLoading("trafficSync");
    setError("");
    setTrafficSyncResult(null);
    try {
      const result = await apiFetch<AutomationResult>("/api/admin/automations/trafficking-bigquery-sync", {
        method: "POST",
        body: JSON.stringify({})
      });
      invalidateApiCache("/api/alerts/going-live-soon");
      invalidateApiCache("/api/dashboard/bootstrap");
      setTrafficSyncResult(result);
    } catch (err) {
      setError(err instanceof Error ? err.message : "Trafficking BigQuery sync failed.");
    } finally {
      setLoading("");
    }
  }

  async function runQaVideoOnTrademe() {
    setLoading("qa");
    setError("");
    setQaResult(null);
    try {
      const result = await apiFetch<AutomationResult>("/api/admin/automations/qa-video-on-trademe", {
        method: "POST",
        body: JSON.stringify({})
      });
      invalidateApiCache("/api/qa/video-on-trademe");
      setQaResult(result);
    } catch (err) {
      setError(err instanceof Error ? err.message : "TradeMe video QA load failed.");
    } finally {
      setLoading("");
    }
  }

  async function runQaMissingInclusion() {
    setLoading("missingQa");
    setError("");
    setMissingQaResult(null);
    try {
      const result = await apiFetch<AutomationResult>("/api/admin/automations/qa-missing-inclusion-list", {
        method: "POST",
        body: JSON.stringify({})
      });
      invalidateApiCache("/api/qa/missing-inclusion-list");
      setMissingQaResult(result);
    } catch (err) {
      setError(err instanceof Error ? err.message : "Missing inclusion QA load failed.");
    } finally {
      setLoading("");
    }
  }

  async function runSupermetricsSync() {
    setLoading("supermetrics");
    setError("");
    setSupermetricsResult(null);
    try {
      const result = await apiFetch<AutomationResult>("/api/admin/automations/supermetrics-bigquery-sync", {
        method: "POST",
        body: JSON.stringify({})
      });
      invalidateApiCache("/api/dashboard/bootstrap");
      invalidateApiCache("/api/alerts");
      setSupermetricsResult(result);
    } catch (err) {
      setError(err instanceof Error ? err.message : "Supermetrics BigQuery sync failed.");
    } finally {
      setLoading("");
    }
  }

  if (!isAdmin) {
    return <PlaceholderPage title="Admin" body="Admin access is restricted." />;
  }

  return (
    <>
      <PageHeader
        eyebrow="Ashwin only"
        title="Admin"
        subtitle="Manual controls for automation runs. These call the same scripts used by the existing scheduled workflows."
        loading={loading === "defaults"}
        onRefresh={() => apiFetch<AutomationDefaults>("/api/admin/automations").then((data) => {
          setDefaults(data);
          setRecipients(data.campaign_alert.recipients || "");
        })}
      />
      {error && <div className="state-box error compact"><AlertTriangle /> {error}</div>}
      <section className="admin-grid">
        <article className="admin-card">
          <div>
            <span className="eyebrow">Data pipeline</span>
            <h2>Sync Supermetrics BigQuery</h2>
            <p>Queues the cross-region sync of changed delivery partitions and Buy Data into Acquire BigQuery.</p>
          </div>
          <button className="primary-button" disabled={loading === "supermetrics"} onClick={() => void runSupermetricsSync()}>
            {loading === "supermetrics" ? <Loader2 className="spin" size={16} /> : <RefreshCcw size={16} />}
            Sync Supermetrics Data Now
          </button>
          <AutomationOutput result={supermetricsResult} />
          {defaults?.supermetrics_sync.source && <p className="admin-note">Source: {defaults.supermetrics_sync.source}</p>}
          {defaults?.supermetrics_sync.destination && <p className="admin-note">Destination: {defaults.supermetrics_sync.destination}</p>}
          {defaults?.supermetrics_sync.job && <p className="admin-note">Cloud Run job: {defaults.supermetrics_sync.job}</p>}
        </article>

        <article className="admin-card">
          <div>
            <span className="eyebrow">Email alert</span>
            <h2>Alert Digest Email</h2>
            <p>Runs all alert checks and sends the digest email if open alerts exist.</p>
          </div>
          <label>
            Recipients
            <input
              name="admin-alert-recipients"
              autoComplete="off"
              value={recipients}
              onChange={(event) => setRecipients(event.target.value)}
              placeholder="ashwin@acquirenz.com,zane@acquirenz.com"
            />
          </label>
          <label className="admin-check">
            <input type="checkbox" checked={forceAlert} onChange={(event) => setForceAlert(event.target.checked)} />
            Force run, ignoring the NZ 6AM weekday guard
          </label>
          <button className="primary-button" disabled={loading === "campaign" || !recipients.trim()} onClick={() => void runCampaignAlert()}>
            {loading === "campaign" ? <Loader2 className="spin" size={16} /> : <Activity size={16} />}
            Send Alert Digest Now
          </button>
          <AutomationOutput result={campaignResult} />
          {defaults?.campaign_alert.script && <p className="admin-note">Script: {defaults.campaign_alert.script}</p>}
        </article>

        <article className="admin-card">
          <div>
            <span className="eyebrow">Trafficking data</span>
            <h2>Sync Trafficking Report</h2>
            <p>Fetches the latest report even if it is already processed, upserts BigQuery, and refreshes both enhanced views. It does not run Asana or modify Gmail.</p>
          </div>
          <button className="primary-button" disabled={loading === "trafficSync"} onClick={() => void runTraffickingBigQuerySync()}>
            {loading === "trafficSync" ? <Loader2 className="spin" size={16} /> : <RefreshCcw size={16} />}
            Sync Latest Trafficking Report
          </button>
          <AutomationOutput result={trafficSyncResult} />
          {defaults?.trafficking_bigquery_sync.table && <p className="admin-note">Table: {defaults.trafficking_bigquery_sync.table}</p>}
          {defaults?.trafficking_bigquery_sync.buy_view && <p className="admin-note">Views: {defaults.trafficking_bigquery_sync.buy_view}, {defaults.trafficking_bigquery_sync.master_view}</p>}
          {defaults?.trafficking_bigquery_sync.script && <p className="admin-note">Script: {defaults.trafficking_bigquery_sync.script}</p>}
        </article>

        <article className="admin-card">
          <div>
            <span className="eyebrow">Trafficking</span>
            <h2>Daily Trafficking Run</h2>
            <p>Runs the Gmail-to-Asana script and emails the parent/subtask CSV outputs.</p>
          </div>
          <label className="admin-check">
            <input type="checkbox" checked={forceDryRun} onChange={(event) => setForceDryRun(event.target.checked)} />
            Dry run (preview only)
          </label>
          {!forceDryRun && (
            <div className="warning-box">
              Live mode: this run will create missing Asana tasks and subtasks.
            </div>
          )}
          <button className="primary-button" disabled={loading === "daily"} onClick={() => void runDailyTrafficking()}>
            {loading === "daily" ? <Loader2 className="spin" size={16} /> : <Table2 size={16} />}
            Run Daily Trafficking Script Now
          </button>
          <AutomationOutput result={dailyResult} />
          {defaults?.daily_trafficking.script && <p className="admin-note">Script: {defaults.daily_trafficking.script}</p>}
        </article>

        <article className="admin-card">
          <div>
            <span className="eyebrow">QA</span>
            <h2>TradeMe Video QA</h2>
            <p>Loads the latest DV360 Gmail attachment and overwrites the BigQuery QA table.</p>
          </div>
          <button className="primary-button" disabled={loading === "qa"} onClick={() => void runQaVideoOnTrademe()}>
            {loading === "qa" ? <Loader2 className="spin" size={16} /> : <ClipboardCheck size={16} />}
            Load TradeMe Video QA Now
          </button>
          <AutomationOutput result={qaResult} />
          {defaults?.qa_video_on_trademe.table && <p className="admin-note">Table: {defaults.qa_video_on_trademe.table}</p>}
          {defaults?.qa_video_on_trademe.script && <p className="admin-note">Script: {defaults.qa_video_on_trademe.script}</p>}
        </article>

        <article className="admin-card">
          <div>
            <span className="eyebrow">QA</span>
            <h2>Missing Inclusion List</h2>
            <p>Downloads DV360 SDFs and overwrites the BigQuery table for active LIs missing LI or advertiser-level inclusion targeting.</p>
          </div>
          <button className="primary-button" disabled={loading === "missingQa"} onClick={() => void runQaMissingInclusion()}>
            {loading === "missingQa" ? <Loader2 className="spin" size={16} /> : <ClipboardCheck size={16} />}
            Load Missing Inclusion QA Now
          </button>
          <AutomationOutput result={missingQaResult} />
          {defaults?.qa_missing_inclusion.table && <p className="admin-note">Table: {defaults.qa_missing_inclusion.table}</p>}
          {defaults?.qa_missing_inclusion.script && <p className="admin-note">Script: {defaults.qa_missing_inclusion.script}</p>}
          {defaults?.qa_missing_inclusion.partner_id && <p className="admin-note">Partner: {defaults.qa_missing_inclusion.partner_id}</p>}
        </article>
      </section>
    </>
  );
}

function AutomationOutput({ result }: { result: AutomationResult | null }) {
  if (!result) return null;
  const ok = (result.status === "ok" || result.status === "queued") && result.exit_code === 0;
  return (
    <div className={`admin-output ${ok ? "success" : "failure"}`}>
      <strong>{result.status === "queued" ? "Queued" : ok ? "Completed" : `Finished with ${result.status}`} · exit {result.exit_code}</strong>
      <span>{new Date(result.finished_at).toLocaleString()}</span>
      {result.output && <pre>{result.output}</pre>}
    </div>
  );
}

function TicketInboxPage() {
  const [payload, setPayload] = React.useState<ActionInboxPayload | null>(null);
  const [selectedId, setSelectedId] = React.useState("");
  const [filter, setFilter] = React.useState<"ACTIVE" | CampaignActionStatus | "ALL">("ACTIVE");
  const [query, setQuery] = React.useState("");
  const [loading, setLoading] = React.useState(true);
  const [updating, setUpdating] = React.useState(false);
  const [error, setError] = React.useState("");
  const actions = payload?.actions || [];
  const selected = actions.find((action) => action.action_id === selectedId) || actions[0];
  const normalizedQuery = query.trim().toLowerCase();
  const filteredActions = actions.filter((action) => {
    if (filter === "ACTIVE" && !["NEEDS_VERIFICATION", "OPEN", "IN_PROGRESS"].includes(action.status)) return false;
    if (filter !== "ACTIVE" && filter !== "ALL" && action.status !== filter) return false;
    if (!normalizedQuery) return true;
    return [action.job_number, action.title, action.detail, action.category, action.owner, action.source_subject]
      .some((value) => String(value || "").toLowerCase().includes(normalizedQuery));
  });

  const loadActions = React.useCallback(async () => {
    setLoading(true);
    setError("");
    try {
      const result = await apiFetch<ActionInboxPayload>("/api/campaign-intelligence/actions?status=ALL");
      setPayload(result);
      setSelectedId((current) => current || result.actions[0]?.action_id || "");
    } catch (err) {
      setError(err instanceof Error ? err.message : "Action Inbox failed to load.");
    } finally {
      setLoading(false);
    }
  }, []);

  React.useEffect(() => { void loadActions(); }, [loadActions]);

  async function updateStatus(status: CampaignActionStatus) {
    if (!selected) return;
    setUpdating(true);
    setError("");
    try {
      const updated = await apiFetch<CampaignAction>(`/api/campaign-intelligence/actions/${encodeURIComponent(selected.action_id)}`, {
        method: "PATCH",
        body: JSON.stringify({ status })
      });
      setPayload((current) => current ? {
        ...current,
        actions: current.actions.map((action) => action.action_id === updated.action_id ? updated : action)
      } : current);
    } catch (err) {
      setError(err instanceof Error ? err.message : "Action status failed to update.");
    } finally {
      setUpdating(false);
    }
  }

  const statusCounts = actions.reduce<Record<CampaignActionStatus, number>>((counts, action) => {
    counts[action.status] += 1;
    return counts;
  }, { NEEDS_VERIFICATION: 0, OPEN: 0, IN_PROGRESS: 0, DONE: 0, DISMISSED: 0 });
  const activeCount = statusCounts.NEEDS_VERIFICATION + statusCounts.OPEN + statusCounts.IN_PROGRESS;

  return (
    <section className="ticket-page">
      <header className="page-header ticket-header">
        <div>
          <div className="eyebrow">Outlook → AI triage → Ops Center</div>
          <h1>Action inbox</h1>
          <p>One queue for requests, open questions, deadlines, approvals, and blockers across every campaign.</p>
        </div>
        <div className="page-header-side">
          <DataFreshnessStamp />
          <div className="header-actions">
            <span className="ticket-sync-state"><span /> Live campaign action queue</span>
            <button className="primary-button" onClick={() => void loadActions()} disabled={loading}>
              {loading ? <Loader2 className="spin" size={16} /> : <RefreshCcw size={16} />}
              {loading ? "Refreshing" : "Refresh"}
            </button>
          </div>
        </div>
      </header>

      <div className="ticket-metrics">
        <article><span>Active</span><strong>{activeCount}</strong><small>Needs attention now</small></article>
        <article><span>Open</span><strong>{statusCounts.OPEN}</strong><small>Verified and ready</small></article>
        <article className="needs-review"><span>Needs verification</span><strong>{statusCounts.NEEDS_VERIFICATION}</strong><small>Held behind review gate</small></article>
        <article className="created"><span>Completed</span><strong>{statusCounts.DONE}</strong><small>Retained in history</small></article>
      </div>

      <div className="ticket-flow" aria-label="Email processing flow">
        <div><Mail size={18} /><span><b>1. Outlook</b><small>New mail arrives</small></span></div>
        <ArrowRight size={17} />
        <div><Sparkles size={18} /><span><b>2. AI triage</b><small>Extract action + fields</small></span></div>
        <ArrowRight size={17} />
        <div><Eye size={18} /><span><b>3. Review gate</b><small>Check uncertain items</small></span></div>
        <ArrowRight size={17} />
        <div><Check size={18} /><span><b>4. Ops Center</b><small>Track to resolution</small></span></div>
      </div>

      {error && <div className="state-box error"><AlertTriangle size={18} /> {error}</div>}

      <div className="ticket-toolbar">
        <div className="searchbox">
          <Search size={17} />
          <input value={query} onChange={(event) => setQuery(event.target.value)} placeholder="Search sender, subject, action…" />
        </div>
        <div className="segmented ticket-filters" aria-label="Filter action inbox">
          {([
            ["ACTIVE", "Active", activeCount],
            ["NEEDS_VERIFICATION", "Verify", statusCounts.NEEDS_VERIFICATION],
            ["OPEN", "Open", statusCounts.OPEN],
            ["IN_PROGRESS", "In progress", statusCounts.IN_PROGRESS],
            ["DONE", "Done", statusCounts.DONE],
            ["ALL", "All", actions.length]
          ] as Array<["ACTIVE" | CampaignActionStatus | "ALL", string, number]>).map(([value, label, count]) => (
            <button key={value} className={filter === value ? "active" : ""} onClick={() => setFilter(value)}>
              {label} <span>{count}</span>
            </button>
          ))}
        </div>
      </div>

      <div className="ticket-workspace">
        <div className="ticket-queue" aria-label="Candidate tickets">
          <div className="ticket-queue-head">
            <div><span className="eyebrow">Campaign actions</span><strong>{filteredActions.length} items</strong></div>
            <SlidersHorizontal size={17} />
          </div>
          <div className="ticket-list">
            {filteredActions.map((action) => (
              <button key={action.action_id} className={`ticket-card ${selected?.action_id === action.action_id ? "selected" : ""}`} onClick={() => setSelectedId(action.action_id)}>
                <div className="ticket-card-top">
                  <span className={`ticket-priority ${(action.priority || "medium").toLowerCase()}`}>{intelligenceStatusLabel(action.priority || "MEDIUM")}</span>
                  <span>Job {action.job_number}</span>
                </div>
                <strong>{action.title}</strong>
                <p>{action.detail || action.source_subject || "No additional detail"}</p>
                <div className="ticket-card-meta">
                  <span>{action.owner || "Unassigned"}</span>
                  <span className={`ticket-status ${action.status.toLowerCase()}`}>{intelligenceStatusLabel(action.status)}</span>
                </div>
              </button>
            ))}
            {!loading && !filteredActions.length && <div className="ticket-empty">No actions match this view.</div>}
            {loading && <div className="ticket-empty"><Loader2 className="spin" size={20} /> Loading campaign actions…</div>}
          </div>
        </div>

        {selected ? <article className="ticket-inspector">
          <div className="ticket-inspector-head">
            <div>
              <span className="eyebrow">Job {selected.job_number} · {INTELLIGENCE_CATEGORY_LABELS[selected.category] || selected.category}</span>
              <h2>{selected.title}</h2>
            </div>
            <span className={`ticket-confidence ${(selected.confidence || 0) < 0.85 ? "review" : ""}`}>
              {typeof selected.confidence === "number" ? `${Math.round(selected.confidence * (selected.confidence <= 1 ? 100 : 1))}% confidence` : "Confidence unavailable"}
            </span>
          </div>

          <div className="email-source">
            <div className="email-avatar">{(selected.source_sender_name || selected.source_sender_email || "Email").split(" ").map((part) => part[0]).join("").slice(0, 2)}</div>
            <div><strong>{selected.source_sender_name || selected.source_sender_email || "Outlook source"}</strong><span>{selected.source_subject || "Source email"} · {intelligenceDate(selected.source_received_at)}</span></div>
            <Mail size={18} />
          </div>
          <p className="email-preview">“{selected.evidence_excerpt || selected.detail || "No evidence excerpt was stored."}”</p>

          <div className="ticket-fields">
            <label className="ticket-field-wide"><span>Action</span><strong>{selected.title}</strong></label>
            <label><span>Status</span><strong>{intelligenceStatusLabel(selected.status)}</strong></label>
            <label><span>Priority</span><strong>{intelligenceStatusLabel(selected.priority || "MEDIUM")}</strong></label>
            <label><span>Owner</span><strong>{selected.owner || "Unassigned"}</strong></label>
            <label><span>Due</span><strong>{selected.due_at ? intelligenceDate(selected.due_at) : "No deadline captured"}</strong></label>
          </div>

          {selected.reasoning && <div className="ticket-reasoning">
            <Sparkles size={17} />
            <div><strong>Why this became an action</strong><p>{selected.reasoning}</p></div>
          </div>}

          {selected.status === "DONE" && <div className="ticket-created-banner"><Check size={17} /> Completed and retained in campaign history</div>}
          {selected.status === "DISMISSED" && <div className="ticket-ignored-banner"><Minus size={17} /> Dismissed as not actionable</div>}

          <div className="ticket-actions">
            {selected.source_web_link && <a className="ghost-button" href={selected.source_web_link} target="_blank" rel="noreferrer"><Eye size={15} /> View email</a>}
            <button className="ghost-button" onClick={() => void updateStatus("DISMISSED")} disabled={updating || selected.status === "DISMISSED"}>Not actionable</button>
            {selected.status === "NEEDS_VERIFICATION" && <button className="ghost-button" onClick={() => void updateStatus("OPEN")} disabled={updating}><ShieldCheck size={16} /> Verify action</button>}
            {selected.status === "OPEN" && <button className="ghost-button" onClick={() => void updateStatus("IN_PROGRESS")} disabled={updating}>Start work</button>}
            <button className="primary-button" onClick={() => void updateStatus("DONE")} disabled={updating || selected.status === "DONE" || selected.status === "DISMISSED"}>
              {updating ? <Loader2 className="spin" size={16} /> : <Check size={16} />} Mark done
            </button>
          </div>
          <small className="ticket-safety-note"><ShieldCheck size={14} /> Unverified items are held from execution until Ashwin or Zane reviews them.</small>
        </article> : <article className="ticket-inspector ticket-empty"><Inbox size={28} /> Select an action to inspect its evidence.</article>}
      </div>
    </section>
  );
}

function PlaceholderPage({ title, body }: { title: string; body: string }) {
  return (
    <section className="placeholder">
      <PageHeader
        eyebrow="Acquire Ops"
        title={title}
        subtitle={body}
        loading={false}
      />
    </section>
  );
}

function avg(values: number[]) {
  const clean = values.filter((value) => Number.isFinite(value));
  if (!clean.length) return null;
  return clean.reduce((sum, value) => sum + value, 0) / clean.length;
}

ReactDOM.createRoot(document.getElementById("root")!).render(
  <React.StrictMode>
    <App />
  </React.StrictMode>
);
