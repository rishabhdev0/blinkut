"use client";

import Image from "next/image";
import { FormEvent, useCallback, useEffect, useMemo, useRef, useState } from "react";
import "@/app/ops.css";
import {
  analyzeOpsIncident,
  fetchAdminStoreInventory,
  fetchDemoCredentials,
  fetchOpsNotifications,
  fetchOpsOverview,
  fetchRestockSuggestions,
  fetchStores,
  injectDLQPoison,
  loginAccount,
  replayDLQ,
  restockInventory,
  runFlashDropBurst,
  runOpsReconcile,
} from "@/lib/api";
import {
  OPS_SERVER_RESTOCK,
  OPS_SIGNIN_LAPTOP,
  OPS_WAREHOUSE_HERO,
} from "@/lib/productImages";
import {
  formatINR,
  type AuthSession,
  type BurstSimulationResult,
  type DemoCredentials,
  type DLQTopicSummary,
  type IncidentReport,
  type InventoryRow,
  type NotificationJob,
  type OpsOverview,
  type RestockSuggestion,
  type Store,
} from "@/lib/types";

const ADMIN_STORAGE_KEY = "blinkut_ops_admin_session_v1";

type OpsNavSection = "operations" | "analytics" | "inventory" | "settings";

function BlinkutBMark() {
  return (
    <svg width="32" height="32" viewBox="0 0 36 36" fill="none" aria-hidden="true">
      <rect width="36" height="36" rx="10" fill="#f8cb46" />
      <path
        d="M11 8.5H19.6C23.1 8.5 25.4 10.4 25.4 13.3C25.4 15.2 24.3 16.6 22.7 17.3C24.8 18 26.2 19.7 26.2 22C26.2 25.3 23.6 27.5 19.7 27.5H11V8.5ZM15.4 15.9H18.9C20.3 15.9 21.1 15.1 21.1 14C21.1 12.8 20.3 12.1 18.9 12.1H15.4V15.9ZM15.4 23.8H19.3C20.9 23.8 21.8 22.9 21.8 21.6C21.8 20.3 20.9 19.5 19.3 19.5H15.4V23.8Z"
        fill="#111827"
      />
    </svg>
  );
}

function OpsNavIcon({ section }: { section: OpsNavSection }) {
  const props = {
    width: 17,
    height: 17,
    viewBox: "0 0 24 24",
    fill: "none",
    stroke: "currentColor",
    strokeWidth: 2,
    strokeLinecap: "round" as const,
    strokeLinejoin: "round" as const,
    "aria-hidden": true as const,
  };
  if (section === "operations") {
    return (
      <svg {...props}>
        <path d="M3 10.5L12 3l9 7.5V20a1 1 0 0 1-1 1h-5v-6h-6v6H4a1 1 0 0 1-1-1v-9.5z" />
      </svg>
    );
  }
  if (section === "analytics") {
    return (
      <svg {...props}>
        <path d="M18 20V10M12 20V4M6 20v-6" />
      </svg>
    );
  }
  if (section === "inventory") {
    return (
      <svg {...props}>
        <path d="M21 8l-9-5-9 5v8l9 5 9-5V8z" />
        <path d="M3 8l9 5 9-5M12 13v8" />
      </svg>
    );
  }
  return (
    <svg {...props}>
      <circle cx="12" cy="12" r="3" />
      <path d="M19.4 15a1.65 1.65 0 0 0 .33 1.82l.06.06a2 2 0 1 1-2.83 2.83l-.06-.06a1.65 1.65 0 0 0-1.82-.33 1.65 1.65 0 0 0-1 1.51V21a2 2 0 1 1-4 0v-.09a1.65 1.65 0 0 0-1-1.51 1.65 1.65 0 0 0-1.82.33l-.06.06a2 2 0 1 1-2.83-2.83l.06-.06a1.65 1.65 0 0 0 .33-1.82 1.65 1.65 0 0 0-1.51-1H3a2 2 0 1 1 0-4h.09a1.65 1.65 0 0 0 1.51-1 1.65 1.65 0 0 0-.33-1.82l-.06-.06a2 2 0 1 1 2.83-2.83l.06.06a1.65 1.65 0 0 0 1.82.33H9a1.65 1.65 0 0 0 1-1.51V3a2 2 0 1 1 4 0v.09a1.65 1.65 0 0 0 1 1.51 1.65 1.65 0 0 0 1.82-.33l.06-.06a2 2 0 1 1 2.83 2.83l-.06.06a1.65 1.65 0 0 0-.33 1.82V9c.26.6.77 1 1.51 1H21a2 2 0 1 1 0 4h-.09c-.74 0-1.25.4-1.51 1z" />
    </svg>
  );
}

export default function OpsConsole() {
  const [adminSession, setAdminSession] = useState<AuthSession | null>(null);
  const [email, setEmail] = useState("ops@blinkut.local");
  const [password, setPassword] = useState("");
  const [showPassword, setShowPassword] = useState(false);
  const [authBusy, setAuthBusy] = useState(false);
  const [activeNav, setActiveNav] = useState<OpsNavSection>("operations");

  const [overview, setOverview] = useState<OpsOverview | null>(null);
  const [stores, setStores] = useState<Store[]>([]);
  const [selectedStoreId, setSelectedStoreId] = useState("store_001");
  const [inventoryRows, setInventoryRows] = useState<InventoryRow[]>([]);
  const [restockProductId, setRestockProductId] = useState("");
  const [restockQty, setRestockQty] = useState("25");

  const [loadingOverview, setLoadingOverview] = useState(false);
  const [reconciling, setReconciling] = useState(false);
  const [restockingKey, setRestockingKey] = useState<string | null>(null);
  const [replayingTopic, setReplayingTopic] = useState<string | null>(null);
  const [expandedDlqTopic, setExpandedDlqTopic] = useState<string | null>(null);

  const [restockSuggestions, setRestockSuggestions] = useState<RestockSuggestion[]>([]);
  const [restockAllHubs, setRestockAllHubs] = useState(false);

  const [notificationJobs, setNotificationJobs] = useState<NotificationJob[]>([]);
  const [notifChannelFilter, setNotifChannelFilter] = useState<"" | "email" | "push" | "sms">("");
  const [loadingNotifs, setLoadingNotifs] = useState(false);

  const [simStoreId, setSimStoreId] = useState("store_sim");
  const [simProductId, setSimProductId] = useState("hot_01");
  const [simStock, setSimStock] = useState("10");
  const [simRequests, setSimRequests] = useState("50");
  const [simConcurrency, setSimConcurrency] = useState("25");
  const [simReleaseAfter, setSimReleaseAfter] = useState(false);
  const [simRunning, setSimRunning] = useState(false);
  const [simResult, setSimResult] = useState<BurstSimulationResult | null>(null);
  const [injectingDlq, setInjectingDlq] = useState(false);

  const [analyzeQuestion, setAnalyzeQuestion] = useState("Why did checkout errors spike?");
  const [analyzeWindow, setAnalyzeWindow] = useState("15m");
  const [analyzing, setAnalyzing] = useState(false);
  const [incidentReport, setIncidentReport] = useState<IncidentReport | null>(null);

  const [statusMessage, setStatusMessage] = useState<string | null>(null);
  const [errorMessage, setErrorMessage] = useState<string | null>(null);
  const [authHydrated, setAuthHydrated] = useState(false);
  const [demoCreds, setDemoCreds] = useState<DemoCredentials | null>(null);
  const [copiedDemoPwd, setCopiedDemoPwd] = useState(false);

  const passwordInputRef = useRef<HTMLInputElement | null>(null);
  const storesLoadedRef = useRef(false);

  useEffect(() => {
    try {
      const raw = window.sessionStorage.getItem(ADMIN_STORAGE_KEY);
      if (raw) {
        const parsed = JSON.parse(raw) as AuthSession;
        if (parsed?.token && parsed?.user?.role === "admin") {
          setAdminSession(parsed);
        }
      }
    } catch {
      // Ignore corrupted session storage
    } finally {
      setAuthHydrated(true);
    }
  }, []);

  useEffect(() => {
    if (!authHydrated || adminSession) return;
    let active = true;
    void fetchDemoCredentials()
      .then((creds) => {
        if (!active) return;
        setDemoCreds(creds);
        if (creds.demo_mode && creds.email && creds.password) {
          setEmail(creds.email);
          setPassword((prev) => prev || creds.password || "");
        }
      })
      .catch(() => {
        // Non-fatal: operator can still sign in manually with ADMIN_PASSWORD
      });
    return () => {
      active = false;
    };
  }, [authHydrated, adminSession]);

  const handleFillDemoCredentials = () => {
    if (!demoCreds?.demo_mode || !demoCreds.email || !demoCreds.password) return;
    setEmail(demoCreds.email);
    setPassword(demoCreds.password);
    passwordInputRef.current?.focus();
  };

  const handleCopyDemoPassword = async () => {
    if (!demoCreds?.password) return;
    try {
      await navigator.clipboard.writeText(demoCreds.password);
      setCopiedDemoPwd(true);
      window.setTimeout(() => setCopiedDemoPwd(false), 1800);
    } catch {
      handleFillDemoCredentials();
    }
  };

  const loadTelemetry = useCallback(
    async (token: string, storeId: string) => {
      setLoadingOverview(true);
      setErrorMessage(null);
      try {
        const [ov, storeList, invRows, restockRes, notifFeed] = await Promise.all([
          fetchOpsOverview(token),
          storesLoadedRef.current ? Promise.resolve([] as Store[]) : fetchStores(100),
          fetchAdminStoreInventory(token, storeId),
          fetchRestockSuggestions(token, restockAllHubs ? "" : storeId, 60, 20),
          fetchOpsNotifications(token, { channel: notifChannelFilter, limit: 25 }),
        ]);
        setOverview(ov);
        if (storeList.length > 0) {
          storesLoadedRef.current = true;
          setStores(storeList);
        }
        setInventoryRows(invRows);
        setRestockSuggestions(restockRes.suggestions);
        setNotificationJobs(notifFeed.jobs);
        if (invRows.length > 0) {
          setRestockProductId((prev) => prev || invRows[0].product_id);
        }
      } catch (err) {
        setErrorMessage(err instanceof Error ? err.message : "Failed to load ops telemetry.");
      } finally {
        setLoadingOverview(false);
      }
    },
    [restockAllHubs, notifChannelFilter]
  );

  useEffect(() => {
    if (adminSession?.token) {
      void loadTelemetry(adminSession.token, selectedStoreId);
    }
  }, [adminSession?.token, selectedStoreId, loadTelemetry]);

  const handleLogin = async (e: FormEvent) => {
    e.preventDefault();
    setAuthBusy(true);
    setErrorMessage(null);
    setStatusMessage(null);
    try {
      const res = await loginAccount(email.trim(), password);
      if (res.user.role !== "admin") {
        setErrorMessage("Account does not hold admin operator permissions.");
        return;
      }
      window.sessionStorage.setItem(ADMIN_STORAGE_KEY, JSON.stringify(res));
      setPassword("");
      setAdminSession(res);
    } catch (err) {
      setErrorMessage(err instanceof Error ? err.message : "Operator sign-in failed.");
    } finally {
      setAuthBusy(false);
    }
  };

  const handleSignOut = () => {
    window.sessionStorage.removeItem(ADMIN_STORAGE_KEY);
    setAdminSession(null);
    setOverview(null);
    setInventoryRows([]);
    setStatusMessage(null);
    setErrorMessage(null);
  };

  const handleReconcile = async () => {
    if (!adminSession) return;
    setReconciling(true);
    setErrorMessage(null);
    setStatusMessage(null);
    try {
      const rep = await runOpsReconcile(adminSession.token);
      setOverview((prev) => (prev ? { ...prev, reconciliation: rep } : prev));
      setStatusMessage(
        `Reconciliation audited ${rep.total_inventory_rows} rows: ${rep.invariant_violations} invariant violations, ${rep.reservation_drifts + rep.sold_order_drifts} drifts.`
      );
    } catch (err) {
      setErrorMessage(err instanceof Error ? err.message : "Reconciliation audit failed.");
    } finally {
      setReconciling(false);
    }
  };

  const handleRestock = async (
    productId: string,
    qty: number,
    targetStoreId = selectedStoreId
  ) => {
    if (!adminSession) return;
    if (!productId.trim() || !Number.isFinite(qty) || qty <= 0) {
      setErrorMessage("Provide a valid product ID and positive restock quantity.");
      return;
    }
    const key = `${targetStoreId}:${productId}`;
    setRestockingKey(key);
    setErrorMessage(null);
    setStatusMessage(null);
    try {
      const updated = await restockInventory(
        adminSession.token,
        targetStoreId,
        productId.trim(),
        Math.floor(qty)
      );
      setStatusMessage(
        `Restocked ${updated.product_id} at ${updated.store_id}: ${updated.available_stock} available (${updated.total_stock} total, v${updated.version}).`
      );
      await loadTelemetry(adminSession.token, selectedStoreId);
    } catch (err) {
      setErrorMessage(err instanceof Error ? err.message : "Restock request failed.");
    } finally {
      setRestockingKey(null);
    }
  };

  const handleAnalyzeIncident = async (questionOverride?: string) => {
    if (!adminSession) return;
    const q = (questionOverride ?? analyzeQuestion).trim();
    if (!q) return;
    if (questionOverride) {
      setAnalyzeQuestion(questionOverride);
    }
    setAnalyzing(true);
    setErrorMessage(null);
    try {
      const rep = await analyzeOpsIncident(adminSession.token, q, analyzeWindow);
      setIncidentReport(rep);
    } catch (err) {
      setErrorMessage(err instanceof Error ? err.message : "Telemetry analysis failed.");
    } finally {
      setAnalyzing(false);
    }
  };

  const handleCustomRestockSubmit = async (e: FormEvent) => {
    e.preventDefault();
    await handleRestock(restockProductId, Number(restockQty));
  };

  const handleReplay = async (topic: string, dryRun: boolean, eventId?: string) => {
    if (!adminSession) return;
    setReplayingTopic(topic);
    setErrorMessage(null);
    setStatusMessage(null);
    try {
      const res = await replayDLQ(adminSession.token, topic, {
        eventId,
        dryRun,
        limit: 100,
      });
      setStatusMessage(
        dryRun
          ? `Dry run on ${res.topic}: ${res.replayed} candidate envelope(s) ready.`
          : `Replayed ${res.replayed} envelope(s) from ${res.topic} to source topic.`
      );
      await loadTelemetry(adminSession.token, selectedStoreId);
    } catch (err) {
      setErrorMessage(err instanceof Error ? err.message : "DLQ replay failed.");
    } finally {
      setReplayingTopic(null);
    }
  };

  const handleRefreshNotifications = async (channelOverride?: "" | "email" | "push" | "sms") => {
    if (!adminSession) return;
    const ch = channelOverride ?? notifChannelFilter;
    setLoadingNotifs(true);
    try {
      const feed = await fetchOpsNotifications(adminSession.token, { channel: ch, limit: 25 });
      setNotificationJobs(feed.jobs);
      setOverview((prev) => (prev ? { ...prev, notifications: feed.summary } : prev));
    } catch (err) {
      setErrorMessage(err instanceof Error ? err.message : "Could not refresh notification log.");
    } finally {
      setLoadingNotifs(false);
    }
  };

  const handleRunBurst = async (e: FormEvent) => {
    e.preventDefault();
    if (!adminSession) return;
    setSimRunning(true);
    setErrorMessage(null);
    setStatusMessage(null);
    try {
      const res = await runFlashDropBurst(adminSession.token, {
        store_id: simStoreId.trim() || "store_sim",
        product_id: simProductId.trim() || "hot_01",
        stock: Math.max(1, Number(simStock) || 10),
        requests: Math.max(5, Number(simRequests) || 50),
        concurrency: Math.max(1, Number(simConcurrency) || 25),
        qty_per_request: 1,
        release_after: simReleaseAfter,
      });
      setSimResult(res);
      setStatusMessage(
        `Flash-drop burst completed: ${res.reserved_201} held, ${res.conflicts_409} 409 conflicts, ${res.rate_limited_429} 429 waiting-room sheds, ${res.oversell_units} oversold.`
      );
      await loadTelemetry(adminSession.token, selectedStoreId);
    } catch (err) {
      setErrorMessage(err instanceof Error ? err.message : "Flash-drop burst failed.");
    } finally {
      setSimRunning(false);
    }
  };

  const handleInjectDLQ = async () => {
    if (!adminSession) return;
    setInjectingDlq(true);
    setErrorMessage(null);
    setStatusMessage(null);
    try {
      const res = await injectDLQPoison(
        adminSession.token,
        simStoreId.trim() || "store_sim",
        "OrderConfirmed"
      );
      setExpandedDlqTopic(res.dlq_topic);
      setStatusMessage(
        `Queued synthetic DLQ event ${res.event_id} (${res.order_id}) on ${res.dlq_topic}. Click "Replay all" below to deliver via notification-worker.`
      );
      await loadTelemetry(adminSession.token, selectedStoreId);
    } catch (err) {
      setErrorMessage(err instanceof Error ? err.message : "DLQ simulation injection failed.");
    } finally {
      setInjectingDlq(false);
    }
  };

  const focusSignInForTask = (hint: string) => {
    setStatusMessage(hint);
    passwordInputRef.current?.focus();
    passwordInputRef.current?.scrollIntoView({ behavior: "smooth", block: "center" });
  };

  const navigateSection = (section: OpsNavSection) => {
    setActiveNav(section);
    if (!adminSession) {
      focusSignInForTask(`Sign in below with operator credentials to open ${section}.`);
      return;
    }
    const targetId =
      section === "operations"
        ? "ops-top"
        : section === "analytics"
        ? "ops-analytics"
        : section === "inventory"
        ? "ops-inventory"
        : "ops-settings";
    document.getElementById(targetId)?.scrollIntoView({ behavior: "smooth", block: "start" });
  };

  const rep = overview?.reconciliation;
  const totalDrifts = rep ? rep.reservation_drifts + rep.sold_order_drifts : 0;
  const totalDlqPending = (overview?.dlq || []).reduce((sum, item) => sum + item.pending_count, 0);
  const systemHealthy = !rep || (rep.invariant_violations === 0 && totalDrifts === 0);

  const selectedSkuRow = useMemo(() => {
    const target = restockProductId.trim().toLowerCase();
    return (
      inventoryRows.find((r) => r.product_id.toLowerCase() === target) || inventoryRows[0] || null
    );
  }, [inventoryRows, restockProductId]);

  const operatorInitials = useMemo(() => {
    const raw = adminSession?.user?.name || adminSession?.user?.email || "OP";
    return (
      raw
        .split(/[\s.@]+/)
        .filter(Boolean)
        .slice(0, 2)
        .map((part) => part.charAt(0).toUpperCase())
        .join("")
        .slice(0, 2) || "OP"
    );
  }, [adminSession]);

  const renderConservationCard = () => (
    <aside className="ops-card" aria-label="Platform conservation invariants">
      <div className="ops-card-head">
        <h2 className="ops-card-title">
          <svg width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2" aria-hidden="true">
            <path d="M22 12h-4l-3 9L9 3l-3 9H2" />
          </svg>
          <span>Stock Conservation Monitor</span>
        </h2>
        <span className="ops-live-pill">
          <span className="ops-status-dot" aria-hidden="true" />
          Live
        </span>
      </div>

      <p className="ops-formula-note">
        total_stock = available + reserved + sold across inventory_db and order_db
      </p>

      <div className="ops-monitor-grid">
        <div className="ops-stat-tile">
          <div className="ops-stat-top">
            <span className={`ops-stat-val num ${rep && rep.invariant_violations > 0 ? "danger" : ""}`}>
              {rep ? rep.invariant_violations : "-"}
            </span>
            <svg width="17" height="17" viewBox="0 0 24 24" fill="none" stroke="#eab308" strokeWidth="2.1" aria-hidden="true">
              <path d="M10.29 3.86L1.82 18a2 2 0 0 0 1.71 3h16.94a2 2 0 0 0 1.71-3L13.71 3.86a2 2 0 0 0-3.42 0z" />
              <path d="M12 9v4M12 17h.01" />
            </svg>
          </div>
          <span className="ops-stat-label">Invariant violations</span>
        </div>

        <div className="ops-stat-tile">
          <div className="ops-stat-top">
            <span className={`ops-stat-val num ${rep && totalDrifts > 0 ? "danger" : ""}`}>
              {rep ? totalDrifts : "-"}
            </span>
            <svg width="17" height="17" viewBox="0 0 24 24" fill="none" stroke="#2563eb" strokeWidth="2.1" aria-hidden="true">
              <path d="M17 2l4 4-4 4" />
              <path d="M3 11v-1a4 4 0 0 1 4-4h14" />
              <path d="M7 22l-4-4 4-4" />
              <path d="M21 13v1a4 4 0 0 1-4 4H3" />
            </svg>
          </div>
          <span className="ops-stat-label">Order &amp; hold drifts</span>
        </div>

        <div className="ops-stat-tile">
          <div className="ops-stat-top">
            <span className="ops-stat-val num">{overview ? totalDlqPending : "-"}</span>
            <svg width="17" height="17" viewBox="0 0 24 24" fill="none" stroke="#7c3aed" strokeWidth="2.1" aria-hidden="true">
              <rect x="3" y="4" width="18" height="16" rx="2" />
              <path d="M3 10h18M9 14h6" />
            </svg>
          </div>
          <span className="ops-stat-label">Pending DLQ events</span>
        </div>
      </div>

      <div>
        <div className="ops-kv-row">
          <span>Audited inventory rows</span>
          <strong className="num">{rep ? rep.total_inventory_rows.toLocaleString() : "-"}</strong>
        </div>
        <div className="ops-kv-row">
          <span>Catalog projection lag rows</span>
          <strong className="num">{rep ? rep.catalog_lagging_rows : "-"}</strong>
        </div>
      </div>
    </aside>
  );

  return (
    <div className="ops-shell">
      <aside className="ops-sidebar" aria-label="Operations navigation">
        <div>
          <a className="ops-sidebar-brand" href="/ops">
            <span className="ops-brand-b-mark">
              <BlinkutBMark />
            </span>
            <span className="ops-sidebar-wordmark">BLINKUT</span>
          </a>

          <nav className="ops-nav-list" aria-label="Dashboard sections">
            {(
              [
                { id: "operations", label: "Operations" },
                { id: "analytics", label: "Analytics" },
                { id: "inventory", label: "Inventory" },
                { id: "settings", label: "Settings" },
              ] as const
            ).map((item) => (
              <button
                key={item.id}
                type="button"
                className={`ops-nav-item ${activeNav === item.id ? "active" : ""}`}
                onClick={() => navigateSection(item.id)}
              >
                <OpsNavIcon section={item.id} />
                <span>{item.label}</span>
              </button>
            ))}
          </nav>
        </div>

        <div className="ops-sidebar-status">
          <div className="ops-status-line">
            <span className={`ops-status-dot ${systemHealthy ? "" : "warn"}`} aria-hidden="true" />
            <span>{systemHealthy ? "System Online" : "Audit Attention"}</span>
          </div>
          <span className="ops-status-sub">
            {systemHealthy ? "All systems healthy" : "Inspect invariant monitor"}
          </span>
        </div>
      </aside>

      <div className="ops-workspace">
        <header className="ops-topbar" id="ops-top">
          <div className="ops-topbar-left">
            <a className="ops-badge-dark" href="/ops">
              BLINKUT OPS
            </a>
            <span className={`ops-auth-chip ${adminSession ? "authed" : ""}`}>
              {adminSession ? (
                <>
                  <span className="ops-status-dot" aria-hidden="true" />
                  <span>Operator: {adminSession.user.email}</span>
                </>
              ) : (
                <>
                  <svg width="13" height="13" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2.1" aria-hidden="true">
                    <rect x="3" y="11" width="18" height="11" rx="2" />
                    <path d="M7 11V7a5 5 0 0 1 10 0v4" />
                  </svg>
                  <span>Admin auth required</span>
                </>
              )}
            </span>
          </div>

          <div className="ops-topbar-actions">
            <a className="ops-pill-btn" href="/">
              Storefront ↗
            </a>
            <a className="ops-pill-btn" href="/docs">
              &lt;/&gt; API contracts
            </a>
            {adminSession && (
              <>
                <button
                  type="button"
                  className="ops-pill-btn"
                  disabled={loadingOverview}
                  onClick={() => void loadTelemetry(adminSession.token, selectedStoreId)}
                >
                  {loadingOverview ? "Refreshing…" : "↻ Refresh telemetry"}
                </button>
                <button type="button" className="ops-pill-btn" onClick={handleSignOut}>
                  Sign out
                </button>
              </>
            )}
            <span className="ops-avatar" aria-label="Operator profile">
              {operatorInitials}
            </span>
          </div>
        </header>

        <main className="ops-content">
          {errorMessage && (
            <div className="ops-alert error" role="alert">
              {errorMessage}
            </div>
          )}
          {statusMessage && (
            <div className="ops-alert ok" role="status">
              {statusMessage}
            </div>
          )}

          {!adminSession ? (
            <>
              <section className="ops-hero-bento" aria-label="Operations overview">
                <div className="ops-hero-banner">
                  <div className="ops-hero-visual-bg">
                    <div>
                      <div className="ops-hero-bar" aria-hidden="true" />
                      <h1 className="ops-hero-h1">Blinkut operations desk</h1>
                      <p className="ops-hero-sub">
                        Verify inventory conservation laws, replay dead-letter topics, and restock hubs.
                      </p>
                    </div>

                    <div className="ops-warehouse-art-wrap">
                      <Image
                        src={OPS_WAREHOUSE_HERO}
                        alt="Blinkut dark-store fulfillment hub with electric delivery vans"
                        width={560}
                        height={315}
                        sizes="(max-width: 900px) 0px, 320px"
                        priority
                        className="ops-warehouse-img"
                      />
                    </div>
                  </div>

                  <div className="ops-action-cards">
                    <button
                      type="button"
                      className="ops-action-tile"
                      onClick={() =>
                        focusSignInForTask("Sign in below to run live PostgreSQL conservation audits.")
                      }
                    >
                      <div style={{ display: "flex", alignItems: "center", gap: 10 }}>
                        <span className="ops-action-icon amber" aria-hidden="true">
                          <svg width="17" height="17" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2.1">
                            <path d="M12 22s8-4 8-10V5l-8-3-8 3v7c0 6 8 10 8 10z" />
                            <path d="M9 12l2 2 4-4" />
                          </svg>
                        </span>
                        <div>
                          <strong>Audit Inventory</strong>
                          <span>Check conservation compliance</span>
                        </div>
                      </div>
                      <span aria-hidden="true">›</span>
                    </button>

                    <button
                      type="button"
                      className="ops-action-tile"
                      onClick={() =>
                        focusSignInForTask("Sign in below to inspect and replay Redpanda DLQ topics.")
                      }
                    >
                      <div style={{ display: "flex", alignItems: "center", gap: 10 }}>
                        <span className="ops-action-icon blue" aria-hidden="true">
                          <svg width="17" height="17" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2.1">
                            <path d="M23 4v6h-6" />
                            <path d="M1 20v-6h6" />
                            <path d="M3.51 9a9 9 0 0 1 14.85-3.36L23 10M1 14l4.64 4.36A9 9 0 0 0 20.49 15" />
                          </svg>
                        </span>
                        <div>
                          <strong>Replay DLQ Topics</strong>
                          <span>Reprocess failed events</span>
                        </div>
                      </div>
                      <span aria-hidden="true">›</span>
                    </button>

                    <button
                      type="button"
                      className="ops-action-tile"
                      onClick={() =>
                        focusSignInForTask("Sign in below to manage atomic stock across 500 dark stores.")
                      }
                    >
                      <div style={{ display: "flex", alignItems: "center", gap: 10 }}>
                        <span className="ops-action-icon green" aria-hidden="true">
                          <svg width="17" height="17" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2.1">
                            <path d="M21 8l-9-5-9 5v8l9 5 9-5V8z" />
                            <path d="M3 8l9 5 9-5M12 13v8" />
                          </svg>
                        </span>
                        <div>
                          <strong>Restock Hubs</strong>
                          <span>Manage stock levels</span>
                        </div>
                      </div>
                      <span aria-hidden="true">›</span>
                    </button>
                  </div>
                </div>

                {renderConservationCard()}
              </section>

              <section className="ops-signin-banner" aria-label="Operator login">
                <div className="ops-signin-art">
                  <Image
                    src={OPS_SIGNIN_LAPTOP}
                    alt="Blinkut operator authentication laptop"
                    width={380}
                    height={285}
                    sizes="240px"
                    priority
                    className="ops-signin-laptop-img"
                  />
                </div>

                <div className="ops-signin-body">
                  <div className="ops-card-head" style={{ marginBottom: 0 }}>
                    <div>
                      <h2 className="ops-card-title">
                        <svg width="17" height="17" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2.1" aria-hidden="true">
                          <circle cx="12" cy="8" r="4" />
                          <path d="M4 21v-1a6 6 0 0 1 16 0v1" />
                        </svg>
                        <span>Operator Sign-In</span>
                      </h2>
                      <p className="ops-formula-note" style={{ margin: "2px 0 0" }}>
                        Access operations tools, live audits, and atomic restock actions
                      </p>
                    </div>
                    <span className="ops-role-pill">
                      <svg width="13" height="13" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2.1" aria-hidden="true">
                        <path d="M12 22s8-4 8-10V5l-8-3-8 3v7c0 6 8 10 8 10z" />
                      </svg>
                      <span>JWT admin role required</span>
                    </span>
                  </div>

                  <form className="ops-signin-form" onSubmit={(e) => void handleLogin(e)}>
                    <div className="ops-field-group">
                      <label htmlFor="ops-email" className="ops-field-label">
                        Operator email
                      </label>
                      <div className="ops-input-wrap">
                        <span className="ops-input-prefix" aria-hidden="true">
                          <svg width="15" height="15" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2">
                            <rect x="2" y="4" width="20" height="16" rx="2" />
                            <path d="M22 6l-10 7L2 6" />
                          </svg>
                        </span>
                        <input
                          id="ops-email"
                          type="email"
                          required
                          className="ops-input with-prefix"
                          value={email}
                          onChange={(e) => setEmail(e.target.value)}
                        />
                      </div>
                    </div>

                    <div className="ops-field-group">
                      <label htmlFor="ops-password" className="ops-field-label">
                        Password
                      </label>
                      <div className="ops-input-wrap">
                        <span className="ops-input-prefix" aria-hidden="true">
                          <svg width="15" height="15" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2">
                            <rect x="3" y="11" width="18" height="11" rx="2" />
                            <path d="M7 11V7a5 5 0 0 1 10 0v4" />
                          </svg>
                        </span>
                        <input
                          ref={passwordInputRef}
                          id="ops-password"
                          type={showPassword ? "text" : "password"}
                          required
                          placeholder="Configured ADMIN_PASSWORD"
                          className="ops-input with-prefix with-suffix"
                          value={password}
                          onChange={(e) => setPassword(e.target.value)}
                        />
                        <button
                          type="button"
                          className="ops-eye-btn"
                          aria-label={showPassword ? "Hide password" : "Show password"}
                          onClick={() => setShowPassword((prev) => !prev)}
                        >
                          {showPassword ? (
                            <svg width="15" height="15" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2">
                              <path d="M17.94 17.94A10.07 10.07 0 0 1 12 20c-7 0-11-8-11-8a18.45 18.45 0 0 1 5.06-5.94" />
                              <path d="M9.9 4.24A9.12 9.12 0 0 1 12 4c7 0 11 8 11 8a18.5 18.5 0 0 1-2.16 3.19" />
                              <path d="M1 1l22 22" />
                            </svg>
                          ) : (
                            <svg width="15" height="15" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2">
                              <path d="M1 12s4-8 11-8 11 8 11 8-4 8-11 8-11-8-11-8z" />
                              <circle cx="12" cy="12" r="3" />
                            </svg>
                          )}
                        </button>
                      </div>
                    </div>

                    <button type="submit" className="ops-btn-yellow" disabled={authBusy}>
                      {authBusy ? "Signing in…" : "Access operations desk →"}
                    </button>
                  </form>

                  {demoCreds?.demo_mode && demoCreds.email && demoCreds.password ? (
                    <div className="ops-demo-creds-card" role="region" aria-label="Evaluation operator credentials">
                      <div className="ops-demo-creds-head">
                        <span className="ops-demo-badge">
                          <svg width="13" height="13" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2.2" aria-hidden="true">
                            <rect x="3" y="11" width="18" height="11" rx="2" />
                            <path d="M7 11V7a5 5 0 0 1 10 0v4" />
                          </svg>
                          Evaluation Demo Mode Active
                        </span>
                        <span className="ops-demo-shield-note">
                          Password pre-filled above · Guardrails active
                        </span>
                      </div>

                      <div className="ops-demo-creds-grid">
                        <div className="ops-demo-kv-group">
                          <div className="ops-demo-kv-item">
                            <span>Email</span>
                            <code>{demoCreds.email}</code>
                          </div>
                          <div className="ops-demo-kv-item">
                            <span>Password</span>
                            <code>{demoCreds.password}</code>
                          </div>
                        </div>

                        <div className="ops-demo-actions">
                          <button
                            type="button"
                            className="ops-pill-btn ops-btn-sm"
                            onClick={() => void handleCopyDemoPassword()}
                          >
                            {copiedDemoPwd ? "Copied" : "Copy password"}
                          </button>
                          <button
                            type="button"
                            className="ops-pill-btn ops-btn-sm"
                            onClick={handleFillDemoCredentials}
                          >
                            Refill fields
                          </button>
                        </div>
                      </div>

                      {demoCreds.limits ? (
                        <div className="ops-demo-limits-row">
                          <span className="ops-demo-limit-chip">
                            Auth throttle: {demoCreds.limits.login_rate_per_min}/min per IP
                          </span>
                          <span className="ops-demo-limit-chip">
                            Burst sim cap: {demoCreds.limits.max_burst_requests} req (single-flight)
                          </span>
                          <span className="ops-demo-limit-chip">
                            Restock cap: +{demoCreds.limits.max_restock_delta.toLocaleString("en-IN")} units/call
                          </span>
                          <span className="ops-demo-limit-chip">
                            Ingress: Traefik :8080 only (DB/Broker private)
                          </span>
                        </div>
                      ) : null}

                      <p className="ops-demo-footnote">
                        {demoCreds.note ||
                          "Shown only while ENABLE_EVAL_ENDPOINTS=true so reviewers can inspect /ops safely behind rate-limited and capped endpoints."}
                      </p>
                    </div>
                  ) : (
                    <p className="ops-helper-note">
                      <svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2" aria-hidden="true">
                        <circle cx="12" cy="12" r="10" />
                        <path d="M12 16v-4M12 8h.01" />
                      </svg>
                      <span>
                        Use configured ADMIN_PASSWORD credentials from local Docker Compose
                        (ADMIN_EMAIL / ADMIN_PASSWORD).
                      </span>
                    </p>
                  )}
                </div>
              </section>
            </>
          ) : (
            <>
              <section className="ops-signedin-head" aria-label="Control plane header">
                <div>
                  <h1 className="ops-hero-h1">Blinkut operations desk</h1>
                  <p className="ops-hero-sub" style={{ maxWidth: "58ch", marginTop: 6 }}>
                    Verify inventory conservation laws, replay dead-letter topics, and restock hubs.
                  </p>
                </div>
                <div className="ops-topbar-actions">
                  <button
                    type="button"
                    className="ops-btn-yellow"
                    disabled={reconciling}
                    onClick={() => void handleReconcile()}
                  >
                    {reconciling ? "Auditing…" : "Run live reconciliation"}
                  </button>
                  <a
                    className="ops-pill-btn"
                    style={{ height: 40 }}
                    href="http://localhost:3001"
                    target="_blank"
                    rel="noreferrer"
                  >
                    Open Grafana RED board ↗
                  </a>
                </div>
              </section>

              <section className="ops-signedin-bento" aria-label="Session and live invariants">
                <div className="ops-card">
                  <div className="ops-card-head">
                    <h2 className="ops-card-title">
                      <svg width="17" height="17" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2.1" aria-hidden="true">
                        <circle cx="12" cy="8" r="4" />
                        <path d="M4 21v-1a6 6 0 0 1 16 0v1" />
                      </svg>
                      <span>OPERATOR SESSION</span>
                    </h2>
                    <span className="ops-live-pill">✓ JWT admin active</span>
                  </div>

                  <p className="ops-formula-note">
                    Authenticated administrative session governing store inventory mutations,
                    reconciliation audits, and DLQ envelope replay.
                  </p>

                  <div className="ops-kv-row">
                    <span>Operator account</span>
                    <strong className="num">{adminSession.user.email}</strong>
                  </div>
                  <div className="ops-kv-row">
                    <span>Active dark store hub</span>
                    <strong className="num">{selectedStoreId}</strong>
                  </div>
                  <div className="ops-kv-row">
                    <span>Audited catalog window</span>
                    <strong className="num">{analyzeWindow}</strong>
                  </div>

                  <div className="ops-topbar-actions" style={{ marginTop: 14 }}>
                    <button
                      type="button"
                      className="ops-btn-yellow ops-btn-sm"
                      disabled={loadingOverview}
                      onClick={() => void loadTelemetry(adminSession.token, selectedStoreId)}
                    >
                      {loadingOverview ? "Refreshing…" : "↻ Sync all metrics"}
                    </button>
                    <button
                      type="button"
                      className="ops-pill-btn ops-btn-sm"
                      disabled={reconciling}
                      onClick={() => void handleReconcile()}
                    >
                      {reconciling ? "Auditing…" : "Audit invariants"}
                    </button>
                    <button
                      type="button"
                      className="ops-pill-btn ops-btn-sm"
                      onClick={handleSignOut}
                    >
                      Sign out
                    </button>
                  </div>
                </div>

                {renderConservationCard()}
              </section>

              {(rep?.findings || []).length > 0 && (
                <section className="ops-card" aria-label="Drift findings">
                  <div className="ops-card-head">
                    <h2 className="ops-card-title">Detected invariant findings</h2>
                    <span className="ops-role-pill num">{rep?.findings?.length} findings</span>
                  </div>
                  <div className="ops-table-wrap">
                    <table className="ops-table">
                      <thead>
                        <tr>
                          <th>Store</th>
                          <th>Product</th>
                          <th>Kind</th>
                          <th>Expected</th>
                          <th>Actual</th>
                        </tr>
                      </thead>
                      <tbody>
                        {(rep?.findings || []).map((f, idx) => (
                          <tr key={`${f.store_id}-${f.product_id}-${idx}`}>
                            <td className="num">{f.store_id}</td>
                            <td className="num">{f.product_id}</td>
                            <td>{f.kind}</td>
                            <td className="num">{f.expected}</td>
                            <td className="num">{f.actual}</td>
                          </tr>
                        ))}
                      </tbody>
                    </table>
                  </div>
                </section>
              )}

              <section className="ops-card" id="ops-simulator" aria-label="Flash-drop concurrency and DLQ simulator">
                <div className="ops-card-head">
                  <div>
                    <h2 className="ops-card-title">Flash-drop stress &amp; DLQ replay simulator</h2>
                    <p className="ops-formula-note" style={{ margin: "4px 0 0" }}>
                      Fires real concurrent HTTP POST /api/cart/reserve holds through Redis Waiting Room and PostgreSQL, or queues a dead-letter order event for live replay.
                    </p>
                  </div>
                  <span className="ops-role-pill">Admin sandbox drill</span>
                </div>

                <form className="ops-sim-form" onSubmit={(e) => void handleRunBurst(e)}>
                  <div className="ops-field">
                    <label htmlFor="sim-store" className="ops-field-label">
                      Target hub
                    </label>
                    <select
                      id="sim-store"
                      className="ops-select"
                      value={simStoreId}
                      onChange={(e) => setSimStoreId(e.target.value)}
                    >
                      <option value="store_sim">store_sim (Isolated sandbox hub)</option>
                      <option value="store_001">store_001 (Koramangala live SSE)</option>
                    </select>
                  </div>

                  <div className="ops-field">
                    <label htmlFor="sim-sku" className="ops-field-label">
                      Product ID
                    </label>
                    <input
                      id="sim-sku"
                      className="ops-input"
                      value={simProductId}
                      onChange={(e) => setSimProductId(e.target.value)}
                      required
                    />
                  </div>

                  <div className="ops-field">
                    <label htmlFor="sim-stock" className="ops-field-label">
                      Seed stock
                    </label>
                    <input
                      id="sim-stock"
                      type="number"
                      min={1}
                      max={500}
                      className="ops-input"
                      value={simStock}
                      onChange={(e) => setSimStock(e.target.value)}
                      required
                    />
                  </div>

                  <div className="ops-field">
                    <label htmlFor="sim-reqs" className="ops-field-label">
                      Total requests
                    </label>
                    <input
                      id="sim-reqs"
                      type="number"
                      min={5}
                      max={200}
                      className="ops-input"
                      value={simRequests}
                      onChange={(e) => setSimRequests(e.target.value)}
                      required
                    />
                  </div>

                  <div className="ops-field">
                    <label htmlFor="sim-conc" className="ops-field-label">
                      Concurrency
                    </label>
                    <input
                      id="sim-conc"
                      type="number"
                      min={1}
                      max={100}
                      className="ops-input"
                      value={simConcurrency}
                      onChange={(e) => setSimConcurrency(e.target.value)}
                      required
                    />
                  </div>

                  <div className="ops-sim-actions">
                    <label className="ops-checkbox-label">
                      <input
                        type="checkbox"
                        checked={simReleaseAfter}
                        onChange={(e) => setSimReleaseAfter(e.target.checked)}
                      />
                      <span>Auto-release holds after check</span>
                    </label>

                    <div className="ops-inline-actions">
                      <button type="submit" className="ops-btn-yellow" disabled={simRunning}>
                        {simRunning ? "Running burst…" : "Launch flash-drop burst →"}
                      </button>
                      <button
                        type="button"
                        className="ops-pill-btn"
                        disabled={injectingDlq}
                        onClick={() => void handleInjectDLQ()}
                      >
                        {injectingDlq ? "Queueing…" : "Inject DLQ poison event"}
                      </button>
                    </div>
                  </div>
                </form>

                {simResult && (
                  <div className="ops-sim-results">
                    <div className="ops-sim-tiles">
                      <div className="ops-stat-tile ok">
                        <span className="ops-stat-val num">{simResult.reserved_201}</span>
                        <span className="ops-stat-label">Reserved (201)</span>
                      </div>
                      <div className="ops-stat-tile warn">
                        <span className="ops-stat-val num">{simResult.conflicts_409}</span>
                        <span className="ops-stat-label">Sold out (409)</span>
                      </div>
                      <div className="ops-stat-tile warn">
                        <span className="ops-stat-val num">{simResult.rate_limited_429}</span>
                        <span className="ops-stat-label">Load shed (429)</span>
                      </div>
                      <div className={`ops-stat-tile ${simResult.oversell_units === 0 && simResult.conservation_ok ? "ok" : "warn"}`}>
                        <span className="ops-stat-val num">{simResult.oversell_units}</span>
                        <span className="ops-stat-label">
                          Oversell ({simResult.conservation_ok ? "CONSERVATION OK" : "DRIFT"})
                        </span>
                      </div>
                    </div>

                    <div className="ops-sim-meta num">
                      <span>Target: {simResult.store_id} / {simResult.product_id}</span>
                      <span>Duration: {simResult.duration_ms}ms</span>
                      <span>p50: {simResult.p50_latency_ms}ms</span>
                      <span>p95: {simResult.p95_latency_ms}ms</span>
                      {simResult.inventory_after && (
                        <span>
                          inventory_db: total={simResult.inventory_after.total_stock}, avail={simResult.inventory_after.available_stock}, reserved={simResult.inventory_after.reserved_stock}, sold={simResult.inventory_after.sold_stock}
                        </span>
                      )}
                    </div>
                  </div>
                )}
              </section>

              <section className="ops-card" id="ops-inventory" aria-label="Dark-store inventory and restock">
                <div className="ops-card-head">
                  <h2 className="ops-card-title">
                    <svg width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2" aria-hidden="true">
                      <path d="M3 9l2-5h14l2 5v11H3V9z" />
                      <path d="M9 20v-6h6v6" />
                    </svg>
                    <span>Dark-Store Stock &amp; Atomic Restock</span>
                  </h2>
                  <div style={{ display: "flex", alignItems: "center", gap: 10 }}>
                    <label htmlFor="ops-store-select" className="ops-field-label">
                      Store hub
                    </label>
                    <select
                      id="ops-store-select"
                      className="ops-select"
                      value={selectedStoreId}
                      onChange={(e) => setSelectedStoreId(e.target.value)}
                    >
                      {stores.length === 0 ? (
                        <option value={selectedStoreId}>{selectedStoreId}</option>
                      ) : (
                        stores.map((s) => (
                          <option key={s.id} value={s.id}>
                            {s.city} - {s.zone} ({s.id})
                          </option>
                        ))
                      )}
                    </select>
                  </div>
                </div>

                <div className="ops-restock-layout">
                  <div className="ops-restock-art-box">
                    <Image
                      src={OPS_SERVER_RESTOCK}
                      alt="Isometric atomic inventory database servers"
                      width={104}
                      height={104}
                      className="ops-server-img"
                    />
                  </div>

                  <form
                    className="ops-signin-form"
                    onSubmit={(e) => void handleCustomRestockSubmit(e)}
                  >
                    <div className="ops-field-group">
                      <label htmlFor="restock-sku" className="ops-field-label">
                        Product ID
                      </label>
                      <input
                        id="restock-sku"
                        type="text"
                        className="ops-input"
                        value={restockProductId}
                        onChange={(e) => setRestockProductId(e.target.value)}
                        placeholder="hot_02"
                      />
                    </div>
                    <div className="ops-field-group">
                      <label htmlFor="restock-qty" className="ops-field-label">
                        Add units
                      </label>
                      <input
                        id="restock-qty"
                        type="number"
                        min={1}
                        className="ops-input num"
                        value={restockQty}
                        onChange={(e) => setRestockQty(e.target.value)}
                      />
                    </div>
                    <button
                      type="submit"
                      className="ops-btn-yellow"
                      disabled={restockingKey !== null}
                    >
                      {restockingKey ? "Applying…" : "↻ Restock SKU"}
                    </button>
                  </form>
                </div>

                {selectedSkuRow && (
                  <div className="ops-sku-strip" aria-label="Selected SKU snapshot">
                    <div className="ops-strip-cell">
                      <span className="ops-strip-label">Product ID</span>
                      <span className="ops-strip-val num">{selectedSkuRow.product_id}</span>
                    </div>
                    <div className="ops-strip-cell">
                      <span className="ops-strip-label">Total</span>
                      <span className="ops-strip-val num">{selectedSkuRow.total_stock}</span>
                    </div>
                    <div className="ops-strip-cell">
                      <span className="ops-strip-label">Available</span>
                      <span className="ops-strip-val num">{selectedSkuRow.available_stock}</span>
                    </div>
                    <div className="ops-strip-cell">
                      <span className="ops-strip-label">Reserved</span>
                      <span className="ops-strip-val num">{selectedSkuRow.reserved_stock}</span>
                    </div>
                    <div className="ops-strip-cell">
                      <span className="ops-strip-label">Sold</span>
                      <span className="ops-strip-val num">{selectedSkuRow.sold_stock}</span>
                    </div>
                    <div className="ops-strip-cell">
                      <span className="ops-strip-label">Version</span>
                      <span className="ops-strip-val num">v{selectedSkuRow.version}</span>
                    </div>
                    <div className="ops-strip-cell">
                      <span className="ops-strip-label">Action</span>
                      <button
                        type="button"
                        className="ops-pill-btn ops-btn-sm"
                        disabled={
                          restockingKey === `${selectedSkuRow.store_id}:${selectedSkuRow.product_id}`
                        }
                        onClick={() =>
                          void handleRestock(selectedSkuRow.product_id, 25, selectedSkuRow.store_id)
                        }
                      >
                        {restockingKey === `${selectedSkuRow.store_id}:${selectedSkuRow.product_id}`
                          ? "Adding…"
                          : "+25 units"}
                      </button>
                    </div>
                  </div>
                )}

                <div className="ops-table-wrap">
                  <table className="ops-table">
                    <thead>
                      <tr>
                        <th>Product ID</th>
                        <th>Total</th>
                        <th>Available</th>
                        <th>Reserved</th>
                        <th>Sold</th>
                        <th>Version</th>
                        <th>Action</th>
                      </tr>
                    </thead>
                    <tbody>
                      {inventoryRows.map((row) => {
                        const selected =
                          row.product_id.toLowerCase() === restockProductId.trim().toLowerCase();
                        return (
                          <tr
                            key={`${row.store_id}:${row.product_id}`}
                            className={selected ? "selected" : ""}
                            onClick={() => setRestockProductId(row.product_id)}
                            style={{ cursor: "pointer" }}
                          >
                            <td className="num">
                              <strong>{row.product_id}</strong>
                            </td>
                            <td className="num">{row.total_stock}</td>
                            <td className="num">{row.available_stock}</td>
                            <td className="num">{row.reserved_stock}</td>
                            <td className="num">{row.sold_stock}</td>
                            <td className="num">v{row.version}</td>
                            <td>
                              <button
                                type="button"
                                className="ops-pill-btn ops-btn-sm"
                                disabled={restockingKey === `${row.store_id}:${row.product_id}`}
                                onClick={(e) => {
                                  e.stopPropagation();
                                  void handleRestock(row.product_id, 25, row.store_id);
                                }}
                              >
                                {restockingKey === `${row.store_id}:${row.product_id}`
                                  ? "Adding…"
                                  : "+25 units"}
                              </button>
                            </td>
                          </tr>
                        );
                      })}
                    </tbody>
                  </table>
                </div>
              </section>

              <section className="ops-card" aria-label="Sales-velocity restock recommendations">
                <div className="ops-card-head">
                  <h2 className="ops-card-title">Sales-velocity restock recommendations</h2>
                  <button
                    type="button"
                    className="ops-pill-btn ops-btn-sm"
                    onClick={() => setRestockAllHubs((prev) => !prev)}
                  >
                    {restockAllHubs ? "Showing all hubs" : `Scope: ${selectedStoreId}`}
                  </button>
                </div>
                {restockSuggestions.length === 0 ? (
                  <p className="ops-formula-note" style={{ marginBottom: 0 }}>
                    No reserve or confirmed velocity recorded in the last 60 minutes.
                  </p>
                ) : (
                  <div className="ops-table-wrap">
                    <table className="ops-table">
                      <thead>
                        <tr>
                          <th>Store</th>
                          <th>Product</th>
                          <th>Available</th>
                          <th>Demand (60m)</th>
                          <th>Burn / min</th>
                          <th>Stockout ETA</th>
                          <th>Suggested qty</th>
                          <th>Signal</th>
                          <th>Action</th>
                        </tr>
                      </thead>
                      <tbody>
                        {restockSuggestions.map((s) => (
                          <tr key={`${s.store_id}:${s.product_id}`}>
                            <td className="num">{s.store_id}</td>
                            <td className="num">
                              <strong>{s.product_id}</strong>
                            </td>
                            <td className="num">{s.available_stock}</td>
                            <td className="num">{s.demand_units_in_window}</td>
                            <td className="num">{s.velocity_per_minute.toFixed(2)}</td>
                            <td className="num">
                              {s.minutes_to_stockout >= 0
                                ? `${Math.round(s.minutes_to_stockout)}m`
                                : "Stable"}
                            </td>
                            <td className="num">+{s.recommended_restock_qty}</td>
                            <td>{s.reason}</td>
                            <td>
                              <button
                                type="button"
                                className="ops-btn-yellow ops-btn-sm"
                                disabled={restockingKey === `${s.store_id}:${s.product_id}`}
                                onClick={() =>
                                  void handleRestock(
                                    s.product_id,
                                    s.recommended_restock_qty,
                                    s.store_id
                                  )
                                }
                              >
                                {restockingKey === `${s.store_id}:${s.product_id}`
                                  ? "Restocking…"
                                  : "Apply restock"}
                              </button>
                            </td>
                          </tr>
                        ))}
                      </tbody>
                    </table>
                  </div>
                )}
              </section>

              <div className="ops-two-col" id="ops-analytics">
                <section className="ops-card" aria-label="Outbox and notification pipeline">
                  <div className="ops-card-head">
                    <h2 className="ops-card-title">Outbox backlog</h2>
                  </div>
                  <div className="ops-table-wrap" style={{ marginTop: 0 }}>
                    <table className="ops-table">
                      <thead>
                        <tr>
                          <th>Database</th>
                          <th>Pending</th>
                          <th>Oldest age (s)</th>
                          <th>Max attempts</th>
                        </tr>
                      </thead>
                      <tbody>
                        {(overview?.outbox || []).map((ob) => (
                          <tr key={ob.source}>
                            <td>
                              <strong>{ob.source}</strong>
                            </td>
                            <td className="num">{ob.pending_count}</td>
                            <td className="num">{ob.oldest_age_seconds}</td>
                            <td className="num">{ob.max_attempts}</td>
                          </tr>
                        ))}
                      </tbody>
                    </table>
                  </div>

                  <div className="ops-card-head" style={{ marginTop: 20 }}>
                    <h2 className="ops-card-title">Notification worker jobs</h2>
                  </div>
                  <div className="ops-kv-row">
                    <span>Delivered</span>
                    <strong className="num">{overview?.notifications.delivered_count ?? 0}</strong>
                  </div>
                  <div className="ops-kv-row">
                    <span>Pending / retrying</span>
                    <strong className="num">
                      {(overview?.notifications.pending_count ?? 0) +
                        (overview?.notifications.retrying_count ?? 0)}
                    </strong>
                  </div>
                  <div className="ops-kv-row">
                    <span>Dead-lettered</span>
                    <strong className="num">{overview?.notifications.dead_letter_count ?? 0}</strong>
                  </div>
                </section>

                <section className="ops-card" aria-label="Recent failed and pending sagas">
                  <div className="ops-card-head">
                    <h2 className="ops-card-title">Failed &amp; active sagas</h2>
                    <span className="ops-role-pill num">
                      {(overview?.recent_failed_sagas || []).length} shown
                    </span>
                  </div>
                  {(overview?.recent_failed_sagas || []).length === 0 ? (
                    <p className="ops-formula-note" style={{ marginBottom: 0 }}>
                      No cancelled or stalled checkouts recorded in order_db.
                    </p>
                  ) : (
                    <div className="ops-table-wrap" style={{ marginTop: 0 }}>
                      <table className="ops-table">
                        <thead>
                          <tr>
                            <th>Order</th>
                            <th>Store</th>
                            <th>Status</th>
                            <th>Total</th>
                            <th>Reason</th>
                          </tr>
                        </thead>
                        <tbody>
                          {(overview?.recent_failed_sagas || []).map((s) => (
                            <tr key={s.order_id}>
                              <td className="num">{s.order_id}</td>
                              <td className="num">{s.store_id}</td>
                              <td>{s.status}</td>
                              <td className="num">{formatINR(s.total_amount_paise)}</td>
                              <td>{s.failure_reason || "-"}</td>
                            </tr>
                          ))}
                        </tbody>
                      </table>
                    </div>
                  )}
                </section>
              </div>

              <section className="ops-card" id="ops-notifications" aria-label="Async notification delivery pipeline">
                <div className="ops-card-head">
                  <div>
                    <h2 className="ops-card-title">Async notification pipeline</h2>
                    <p className="ops-formula-note" style={{ margin: "4px 0 0" }}>
                      Recent email, push, and SMS jobs processed asynchronously from Redpanda order.events.v1 (SMTP emails archived in Mailpit :8025).
                    </p>
                  </div>
                  <div className="ops-inline-actions">
                    {(["", "email", "push", "sms"] as const).map((ch) => (
                      <button
                        key={ch || "all"}
                        type="button"
                        className={notifChannelFilter === ch ? "ops-btn-yellow ops-btn-sm" : "ops-pill-btn ops-btn-sm"}
                        onClick={() => {
                          setNotifChannelFilter(ch);
                          void handleRefreshNotifications(ch);
                        }}
                      >
                        {ch ? ch.toUpperCase() : "All channels"}
                      </button>
                    ))}
                    <button
                      type="button"
                      className="ops-pill-btn ops-btn-sm"
                      disabled={loadingNotifs}
                      onClick={() => void handleRefreshNotifications()}
                    >
                      {loadingNotifs ? "Syncing…" : "↻ Refresh log"}
                    </button>
                  </div>
                </div>

                {notificationJobs.length === 0 ? (
                  <p className="ops-formula-note" style={{ marginBottom: 0 }}>
                    No notification delivery jobs recorded for this filter yet. Complete a checkout or replay the synthetic DLQ event to watch email/push workers execute here.
                  </p>
                ) : (
                  <div className="ops-table-wrap" style={{ marginTop: 0 }}>
                    <table className="ops-table">
                      <thead>
                        <tr>
                          <th>Channel</th>
                          <th>Status</th>
                          <th>Order ID</th>
                          <th>Provider</th>
                          <th>Attempts</th>
                          <th>Message</th>
                          <th>Updated</th>
                        </tr>
                      </thead>
                      <tbody>
                        {notificationJobs.map((job) => (
                          <tr key={job.id}>
                            <td>
                              <span className="ops-channel-pill">{job.channel}</span>
                            </td>
                            <td>
                              <span
                                className={`ops-status-tag ${
                                  job.status === "DELIVERED"
                                    ? "ok"
                                    : job.status === "DEAD_LETTERED"
                                    ? "err"
                                    : "warn"
                                }`}
                              >
                                {job.status}
                              </span>
                            </td>
                            <td className="num">{job.order_id}</td>
                            <td className="num">{job.last_provider || "-"}</td>
                            <td className="num">
                              {job.attempts}/{job.max_attempts}
                            </td>
                            <td title={job.body || job.last_error || ""}>
                              <strong style={{ display: "block", fontSize: "0.8rem" }}>
                                {job.subject || job.dedup_key}
                              </strong>
                              <span style={{ fontSize: "0.75rem", color: "var(--ops-muted)" }}>
                                {job.last_error || job.body || "-"}
                              </span>
                            </td>
                            <td className="num">{new Date(job.updated_at).toLocaleTimeString()}</td>
                          </tr>
                        ))}
                      </tbody>
                    </table>
                  </div>
                )}
              </section>

              <section className="ops-card" aria-label="Dead-letter queue inspector and replay">
                <div className="ops-card-head">
                  <h2 className="ops-card-title">Dead-letter queues &amp; replay</h2>
                  <span className="ops-role-pill num">{totalDlqPending} pending</span>
                </div>
                <div className="ops-table-wrap" style={{ marginTop: 0 }}>
                  <table className="ops-table">
                    <thead>
                      <tr>
                        <th>DLQ topic</th>
                        <th>Pending</th>
                        <th>Total log</th>
                        <th>Actions</th>
                      </tr>
                    </thead>
                    <tbody>
                      {(overview?.dlq || []).map((item: DLQTopicSummary) => (
                        <tr key={item.topic}>
                          <td className="num">
                            <strong>{item.topic}</strong>
                          </td>
                          <td className="num">{item.pending_count}</td>
                          <td className="num">{item.total_messages}</td>
                          <td>
                            <div className="ops-inline-actions">
                              <button
                                type="button"
                                className="ops-pill-btn ops-btn-sm"
                                onClick={() =>
                                  setExpandedDlqTopic(
                                    expandedDlqTopic === item.topic ? null : item.topic
                                  )
                                }
                              >
                                {expandedDlqTopic === item.topic ? "Hide events" : "Inspect"}
                              </button>
                              <button
                                type="button"
                                className="ops-pill-btn ops-btn-sm"
                                disabled={replayingTopic === item.topic || item.pending_count === 0}
                                onClick={() => void handleReplay(item.topic, true)}
                              >
                                Dry run
                              </button>
                              <button
                                type="button"
                                className="ops-btn-yellow ops-btn-sm"
                                disabled={replayingTopic === item.topic || item.pending_count === 0}
                                onClick={() => void handleReplay(item.topic, false)}
                              >
                                {replayingTopic === item.topic ? "Replaying…" : "Replay all"}
                              </button>
                            </div>
                          </td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>

                {expandedDlqTopic && (
                  <div className="ops-dlq-drawer">
                    <h3 style={{ margin: "0 0 10px", fontSize: "0.9rem", fontWeight: 800 }}>
                      Envelopes in {expandedDlqTopic}
                    </h3>
                    {((overview?.dlq || []).find((d) => d.topic === expandedDlqTopic)?.records || [])
                      .length === 0 ? (
                      <p className="ops-formula-note" style={{ marginBottom: 0 }}>
                        No pending records waiting on {expandedDlqTopic}.
                      </p>
                    ) : (
                      <div className="ops-table-wrap" style={{ marginTop: 0 }}>
                        <table className="ops-table">
                          <thead>
                            <tr>
                              <th>Event ID</th>
                              <th>Consumer</th>
                              <th>Error</th>
                              <th>Attempts</th>
                              <th>Offset</th>
                              <th>Replay</th>
                            </tr>
                          </thead>
                          <tbody>
                            {(
                              overview?.dlq.find((d) => d.topic === expandedDlqTopic)?.records || []
                            ).map((rec) => (
                              <tr key={`${rec.partition}:${rec.offset}`}>
                                <td className="num">{rec.envelope.original_event_id}</td>
                                <td>{rec.envelope.consumer}</td>
                                <td>
                                  {rec.envelope.error_code}
                                  {rec.envelope.error_message ? `: ${rec.envelope.error_message}` : ""}
                                </td>
                                <td className="num">{rec.envelope.attempts}</td>
                                <td className="num">
                                  p{rec.partition}@{rec.offset}
                                </td>
                                <td>
                                  <button
                                    type="button"
                                    className="ops-pill-btn ops-btn-sm"
                                    disabled={replayingTopic === expandedDlqTopic}
                                    onClick={() =>
                                      void handleReplay(
                                        expandedDlqTopic,
                                        false,
                                        rec.envelope.original_event_id
                                      )
                                    }
                                  >
                                    Replay ID
                                  </button>
                                </td>
                              </tr>
                            ))}
                          </tbody>
                        </table>
                      </div>
                    )}
                  </div>
                )}
              </section>

              <section className="ops-card" aria-label="Telemetry incident analyzer">
                <div className="ops-card-head">
                  <h2 className="ops-card-title">Grounded AI Ops incident analyzer</h2>
                  <span className="ops-role-pill">
                    Prometheus + Loki + Tempo + PostgreSQL evidence
                  </span>
                </div>

                <div className="ops-chip-row">
                  {[
                    "Why did checkout errors spike?",
                    "Why is checkout latency increasing?",
                    "Summarize current inventory and outbox health",
                  ].map((preset) => (
                    <button
                      key={preset}
                      type="button"
                      className="ops-pill-btn ops-btn-sm"
                      disabled={analyzing}
                      onClick={() => void handleAnalyzeIncident(preset)}
                    >
                      {preset}
                    </button>
                  ))}
                </div>

                <form
                  className="ops-signin-form"
                  onSubmit={(e) => {
                    e.preventDefault();
                    void handleAnalyzeIncident();
                  }}
                >
                  <div className="ops-field-group">
                    <label htmlFor="ops-analyze-question" className="ops-field-label">
                      Incident question
                    </label>
                    <input
                      id="ops-analyze-question"
                      type="text"
                      required
                      className="ops-input"
                      value={analyzeQuestion}
                      onChange={(e) => setAnalyzeQuestion(e.target.value)}
                    />
                  </div>
                  <div className="ops-field-group">
                    <label htmlFor="ops-analyze-window" className="ops-field-label">
                      Telemetry window
                    </label>
                    <select
                      id="ops-analyze-window"
                      className="ops-select"
                      value={analyzeWindow}
                      onChange={(e) => setAnalyzeWindow(e.target.value)}
                    >
                      <option value="5m">5m</option>
                      <option value="15m">15m</option>
                      <option value="60m">60m</option>
                    </select>
                  </div>
                  <button type="submit" className="ops-btn-yellow" disabled={analyzing}>
                    {analyzing ? "Analyzing…" : "Analyze telemetry"}
                  </button>
                </form>

                {incidentReport && (
                  <div>
                    <div className="ops-report-grid">
                      <div className="ops-report-box">
                        <h3>Observed metrics</h3>
                        <ul className="ops-report-list">
                          {(incidentReport.observed || []).map((line, i) => (
                            <li key={i}>{line}</li>
                          ))}
                        </ul>
                      </div>
                      <div className="ops-report-box">
                        <h3>Likely causes</h3>
                        <ul className="ops-report-list">
                          {(incidentReport.likely_causes || []).length === 0 ? (
                            <li>No anomalies flagged in the selected window.</li>
                          ) : (
                            incidentReport.likely_causes.map((line, i) => <li key={i}>{line}</li>)
                          )}
                        </ul>
                      </div>
                      <div className="ops-report-box">
                        <h3>Suggested actions</h3>
                        <ul className="ops-report-list">
                          {(incidentReport.suggested_actions || []).length === 0 ? (
                            <li>Continue monitoring invariant and consumer lag trends.</li>
                          ) : (
                            incidentReport.suggested_actions.map((line, i) => (
                              <li key={i}>{line}</li>
                            ))
                          )}
                        </ul>
                      </div>
                    </div>

                    {(incidentReport.evidence || []).length > 0 && (
                      <div className="ops-table-wrap">
                        <table className="ops-table">
                          <thead>
                            <tr>
                              <th>Source</th>
                              <th>Measured detail</th>
                            </tr>
                          </thead>
                          <tbody>
                            {incidentReport.evidence.map((ev, idx) => (
                              <tr key={`${ev.source}-${idx}`}>
                                <td className="num">
                                  <strong>{ev.source}</strong>
                                </td>
                                <td className="num">{ev.detail}</td>
                              </tr>
                            ))}
                          </tbody>
                        </table>
                      </div>
                    )}
                  </div>
                )}
              </section>

              <section className="ops-card" id="ops-settings" aria-label="Control plane settings">
                <div className="ops-card-head">
                  <h2 className="ops-card-title">
                    <OpsNavIcon section="settings" />
                    <span>Control Plane &amp; Observability Endpoints</span>
                  </h2>
                  <span className="ops-role-pill">Read &amp; control links</span>
                </div>
                <div className="ops-kv-row">
                  <span>OpenAPI &amp; AsyncAPI specifications</span>
                  <a className="ops-pill-btn ops-btn-sm" href="/docs">
                    Open /docs ↗
                  </a>
                </div>
                <div className="ops-kv-row">
                  <span>Grafana RED metrics &amp; tracing board</span>
                  <a
                    className="ops-pill-btn ops-btn-sm"
                    href="http://localhost:3001"
                    target="_blank"
                    rel="noreferrer"
                  >
                    Open :3001 ↗
                  </a>
                </div>
                <div className="ops-kv-row">
                  <span>Shopper storefront entry</span>
                  <a className="ops-pill-btn ops-btn-sm" href="/">
                    Open / ↗
                  </a>
                </div>
              </section>
            </>
          )}
        </main>

        <footer className="ops-footer">
          <span>Blinkut Operations Control Plane</span>
          <span>Authoritative PostgreSQL reconciliation + Redpanda DLQ replay</span>
        </footer>
      </div>
    </div>
  );
}
