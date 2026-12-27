"use client";

import Image from "next/image";
import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import "@/app/storefront.css";
import {
  ApiError,
  createGuestSession,
  createIdempotencyKey,
  fetchNearestAvailableStores,
  fetchOrder,
  fetchOrders,
  fetchReservation,
  fetchStoreCatalog,
  fetchStores,
  fetchWaitingRoomStatus,
  releaseReservation,
  reserveBasket,
  startCheckout,
} from "@/lib/api";
import {
  BANNER_FESTIVAL_BAG,
  BANNER_FESTIVAL_DROP,
  resolveFallbackImage,
  resolveProductImage,
} from "@/lib/productImages";
import {
  AuthSession,
  NearestStoreMatch,
  Order,
  Reservation,
  Store,
  StoreProduct,
  WaitingRoomTicket,
  formatCountdown,
  formatINR,
} from "@/lib/types";

const SESSION_STORAGE_KEY = "blinkut_shopper_session_v1";
const HOLD_STORAGE_KEY = "blinkut_shopper_hold_v1";
const ORDER_STORAGE_KEY = "blinkut_shopper_order_v1";
const NOTIFIED_ORDERS_KEY = "blinkut_notified_orders_v1";
const HERO_SLIDE_COUNT = 3;
const HERO_AUTO_MS = 1000;
const CATALOG_POLL_INTERVAL_MS = 4000;
const HOLD_TTL_TOTAL_MS = 300000;

const MEGA_AISLES: Array<{ id: string; title: string; categories: string[] }> = [
  { id: "aisle:festival", title: "Festival & Sweets", categories: ["Festival Fruit", "Sweets", "Dry Fruits"] },
  { id: "aisle:beverages", title: "Beverages & Snacks", categories: ["Beverages", "Snacks"] },
  { id: "aisle:fresh", title: "Fresh, Dairy & Bakery", categories: ["Dairy", "Bakery", "Produce"] },
  { id: "aisle:pantry", title: "Pantry & Decor", categories: ["Pantry", "Festive Decor", "Home"] },
];

type ActiveHoldLine = {
  product: StoreProduct;
  qty: number;
};

type ActiveHoldState = {
  reservation: Reservation;
  storeId: string;
  items: ActiveHoldLine[];
};

type ShopperOrderAlert = {
  id: string;
  orderId: string;
  status: "CONFIRMED" | "CANCELLED";
  title: string;
  body: string;
  createdAt: string;
  read: boolean;
};

function normalizeSavedHold(raw: unknown): ActiveHoldState | null {
  if (!raw || typeof raw !== "object") return null;
  const candidate = raw as {
    reservation?: Reservation;
    storeId?: string;
    items?: ActiveHoldLine[];
    product?: StoreProduct;
    qty?: number;
  };
  if (!candidate.reservation?.reservation_id) return null;
  if (Array.isArray(candidate.items) && candidate.items.length > 0) {
    return {
      reservation: candidate.reservation,
      storeId: candidate.storeId || candidate.reservation.store_id || candidate.items[0].product.store_id,
      items: candidate.items,
    };
  }
  if (candidate.product && typeof candidate.qty === "number" && candidate.qty > 0) {
    return {
      reservation: candidate.reservation,
      storeId: candidate.product.store_id,
      items: [{ product: candidate.product, qty: candidate.qty }],
    };
  }
  return null;
}

function SparkIcon({ className }: { className?: string }) {
  return (
    <svg className={className} viewBox="0 0 24 24" fill="currentColor" aria-hidden="true">
      <path d="M12 2L14.8 9.2L22 12L14.8 14.8L12 22L9.2 14.8L2 12L9.2 9.2L12 2Z" />
    </svg>
  );
}

function CategoryGlyph({ name }: { name: string }) {
  const n = name.toLowerCase();
  const props = {
    width: 15,
    height: 15,
    viewBox: "0 0 24 24",
    fill: "none",
    stroke: "currentColor",
    strokeWidth: 1.8,
    strokeLinecap: "round" as const,
    strokeLinejoin: "round" as const,
    "aria-hidden": true as const,
  };

  if (n === "all") {
    return (
      <svg {...props}>
        <rect x="3" y="3" width="7" height="7" rx="1.5" />
        <rect x="14" y="3" width="7" height="7" rx="1.5" />
        <rect x="3" y="14" width="7" height="7" rx="1.5" />
        <rect x="14" y="14" width="7" height="7" rx="1.5" />
      </svg>
    );
  }
  if (n === "drop" || n.includes("festival")) {
    return (
      <svg {...props}>
        <path d="M20.59 13.41L13.42 20.58A2 2 0 0 1 10.59 20.58L3 13V4H12L19.59 11.59A2 2 0 0 1 20.59 13.41Z" />
        <circle cx="7.5" cy="8.5" r="1.5" />
      </svg>
    );
  }
  if (n.includes("sweet") || n.includes("bakery")) {
    return (
      <svg {...props}>
        <path d="M4 18H20V21H4V18Z" />
        <path d="M6 18V12A6 6 0 0 1 18 12V18" />
        <path d="M12 3V6" />
      </svg>
    );
  }
  if (n.includes("beverage")) {
    return (
      <svg {...props}>
        <path d="M6 8H17V16A4 4 0 0 1 13 20H10A4 4 0 0 1 6 16V8Z" />
        <path d="M17 10H19A2 2 0 0 1 19 14H17" />
        <path d="M9 4V6M13 4V6" />
      </svg>
    );
  }
  if (n.includes("dairy")) {
    return (
      <svg {...props}>
        <path d="M8 3H16L17 8V21H7V8L8 3Z" />
        <path d="M7 8H17" />
      </svg>
    );
  }
  if (n.includes("decor") || n.includes("home")) {
    return (
      <svg {...props}>
        <rect x="3" y="8" width="18" height="13" rx="2" />
        <path d="M12 8V21M3 13H21" />
        <path d="M12 8C9 8 8 4 10 4C11.5 4 12 6 12 8ZM12 8C15 8 16 4 14 4C12.5 4 12 6 12 8Z" />
      </svg>
    );
  }
  return (
    <svg {...props}>
      <circle cx="12" cy="12" r="8" />
      <path d="M12 8V12L15 14" />
    </svg>
  );
}

function ProductThumb({
  item,
  size,
  priority = false,
}: {
  item: StoreProduct;
  size: number;
  priority?: boolean;
}) {
  const primarySrc = resolveProductImage(item);
  const fallbackSrc = resolveFallbackImage(item);
  const [src, setSrc] = useState(primarySrc);

  useEffect(() => {
    setSrc(primarySrc);
  }, [primarySrc]);

  return (
    <Image
      src={src}
      alt={item.name}
      width={size}
      height={size}
      sizes={`${size}px`}
      loading={priority ? undefined : "lazy"}
      priority={priority}
      className="sf-thumb-img"
      onError={() => {
        if (src !== fallbackSrc) {
          setSrc(fallbackSrc);
        }
      }}
    />
  );
}

export default function StorefrontApp() {
  const [stores, setStores] = useState<Store[]>([]);
  const [selectedStoreId, setSelectedStoreId] = useState("store_001");
  const [products, setProducts] = useState<StoreProduct[]>([]);
  const [loadingCatalog, setLoadingCatalog] = useState(true);
  const [streamState, setStreamState] = useState<"connecting" | "live" | "polling">("connecting");
  const [isOffline, setIsOffline] = useState(false);
  const [sseNonce, setSseNonce] = useState(0);

  const [categoryFilter, setCategoryFilter] = useState<string>("all");
  const [megaMenuOpen, setMegaMenuOpen] = useState(false);
  const [megaTab, setMegaTab] = useState<"all" | "drop" | "essentials" | "low" | "instock">("all");

  const [searchQuery, setSearchQuery] = useState("");
  const [viewMode, setViewMode] = useState<"slider" | "grid" | "list">("slider");
  const [heroSlide, setHeroSlide] = useState(0);
  const [autoSlide, setAutoSlide] = useState(true);
  const [heroHovered, setHeroHovered] = useState(false);
  const [checkoutOpen, setCheckoutOpen] = useState(false);
  const [storageReady, setStorageReady] = useState(false);

  const [session, setSession] = useState<AuthSession | null>(null);
  const [sessionBusy, setSessionBusy] = useState(false);

  const [qtyByProduct, setQtyByProduct] = useState<Record<string, number>>({});
  const [activeHold, setActiveHold] = useState<ActiveHoldState | null>(null);
  const [ttlRemainingMs, setTtlRemainingMs] = useState(0);
  const [reservingProductId, setReservingProductId] = useState<string | null>(null);

  const [waitingRoom, setWaitingRoom] = useState<{
    product: StoreProduct;
    ticket: WaitingRoomTicket;
    countdownSec: number;
  } | null>(null);

  const [paymentMode, setPaymentMode] = useState<"auto_succeed" | "auto_fail">("auto_succeed");
  const [copiedHoldId, setCopiedHoldId] = useState(false);
  const [checkoutBusy, setCheckoutBusy] = useState(false);
  const [checkoutPhase, setCheckoutPhase] = useState<"idle" | "claiming" | "verifying">("idle");
  const [activeOrder, setActiveOrder] = useState<Order | null>(null);
  const [orderSyncState, setOrderSyncState] = useState<"idle" | "polling" | "reconnecting">("idle");
  const [errorBanner, setErrorBanner] = useState<string | null>(null);

  const [orderHistory, setOrderHistory] = useState<Order[]>([]);
  const [ordersLoading, setOrdersLoading] = useState(false);
  const [ordersDrawerOpen, setOrdersDrawerOpen] = useState(false);

  const [alerts, setAlerts] = useState<ShopperOrderAlert[]>([]);
  const [alertsMenuOpen, setAlertsMenuOpen] = useState(false);
  const [activeToast, setActiveToast] = useState<ShopperOrderAlert | null>(null);
  const [browserNotifPermission, setBrowserNotifPermission] = useState<NotificationPermission | "unsupported">("default");

  const [dropStartsAt, setDropStartsAt] = useState<string | null>(null);
  const [dropRemainingMs, setDropRemainingMs] = useState(0);
  const [nearestFallback, setNearestFallback] = useState<{
    product: StoreProduct;
    matches: NearestStoreMatch[];
    loading: boolean;
  } | null>(null);

  const railRef = useRef<HTMLElement | null>(null);
  const searchRef = useRef<HTMLInputElement | null>(null);
  const catbarRef = useRef<HTMLElement | null>(null);
  const catScrollRef = useRef<HTMLDivElement | null>(null);
  const shelfTrackRef = useRef<HTMLDivElement | null>(null);
  const alertsWrapRef = useRef<HTMLDivElement | null>(null);
  const reserveIntentRef = useRef<{ sig: string; key: string } | null>(null);
  const verifiedStorageRef = useRef(false);
  const checkoutTimerRef = useRef<number | null>(null);
  const toastTimerRef = useRef<number | null>(null);
  const notifiedOrdersRef = useRef<Set<string>>(new Set());

  const refreshStoreProducts = useCallback(
    async (storeId: string, options: { silent?: boolean } = {}) => {
      if (!options.silent) {
        setLoadingCatalog(true);
      }
      try {
        const cat = await fetchStoreCatalog(storeId);
        setProducts(cat.products);
        setDropStartsAt(cat.drop_starts_at || null);
      } catch (err) {
        if (!options.silent) {
          setErrorBanner(err instanceof Error ? err.message : "Unable to load store inventory.");
        }
      } finally {
        if (!options.silent) {
          setLoadingCatalog(false);
        }
      }
    },
    []
  );

  const ensureSession = useCallback(async (): Promise<AuthSession> => {
    if (session) return session;
    const saved =
      typeof window !== "undefined" ? window.sessionStorage.getItem(SESSION_STORAGE_KEY) : null;
    if (saved) {
      try {
        const parsed = JSON.parse(saved) as AuthSession;
        if (parsed?.token) {
          setSession(parsed);
          return parsed;
        }
      } catch {
        // Re-issue clean session below
      }
    }
    const created = await createGuestSession("Aarav");
    if (typeof window !== "undefined") {
      window.sessionStorage.setItem(SESSION_STORAGE_KEY, JSON.stringify(created));
    }
    setSession(created);
    return created;
  }, [session]);

  // Hydrate guest session, saved hold/order, and store directory once on mount
  useEffect(() => {
    let active = true;

    if (typeof window !== "undefined") {
      const savedSession = window.sessionStorage.getItem(SESSION_STORAGE_KEY);
      if (savedSession) {
        try {
          const parsed = JSON.parse(savedSession) as AuthSession;
          if (parsed?.token) {
            setSession(parsed);
          }
        } catch {
          // Retry lazily on reserve click
        }
      } else {
        void createGuestSession("Aarav")
          .then((created) => {
            if (!active) return;
            window.sessionStorage.setItem(SESSION_STORAGE_KEY, JSON.stringify(created));
            setSession(created);
          })
          .catch(() => {
            // Guest session retries lazily on reserve
          });
      }

      const savedHoldRaw = window.sessionStorage.getItem(HOLD_STORAGE_KEY);
      if (savedHoldRaw) {
        try {
          const parsedHold = normalizeSavedHold(JSON.parse(savedHoldRaw));
          if (
            parsedHold?.reservation?.reservation_id &&
            new Date(parsedHold.reservation.expires_at).getTime() > Date.now()
          ) {
            setActiveHold(parsedHold);
            setCheckoutOpen(true);
            setSelectedStoreId(parsedHold.storeId);
          } else {
            window.sessionStorage.removeItem(HOLD_STORAGE_KEY);
          }
        } catch {
          window.sessionStorage.removeItem(HOLD_STORAGE_KEY);
        }
      }

      const savedNotifiedRaw = window.sessionStorage.getItem(NOTIFIED_ORDERS_KEY);
      if (savedNotifiedRaw) {
        try {
          const arr = JSON.parse(savedNotifiedRaw) as string[];
          if (Array.isArray(arr)) {
            notifiedOrdersRef.current = new Set(arr);
          }
        } catch {
          // Ignore malformed storage
        }
      }

      if ("Notification" in window) {
        setBrowserNotifPermission(window.Notification.permission);
      } else {
        setBrowserNotifPermission("unsupported");
      }

      const savedOrderRaw = window.sessionStorage.getItem(ORDER_STORAGE_KEY);
      if (savedOrderRaw) {
        try {
          const parsedOrder = JSON.parse(savedOrderRaw) as Order;
          if (parsedOrder?.id) {
            setActiveOrder(parsedOrder);
            setCheckoutOpen(true);
          }
        } catch {
          window.sessionStorage.removeItem(ORDER_STORAGE_KEY);
        }
      }

      setIsOffline(typeof navigator !== "undefined" ? !navigator.onLine : false);
    }

    setStorageReady(true);

    fetchStores(50)
      .then((list) => {
        if (!active || list.length === 0) return;
        setStores(list);
        setSelectedStoreId((curr) => (list.some((s) => s.id === curr) ? curr : list[0].id));
      })
      .catch((err) => {
        if (active) {
          setErrorBanner(err instanceof Error ? err.message : "Failed to load dark stores.");
        }
      });

    return () => {
      active = false;
      if (checkoutTimerRef.current !== null) {
        window.clearTimeout(checkoutTimerRef.current);
      }
      if (toastTimerRef.current !== null) {
        window.clearTimeout(toastTimerRef.current);
      }
    };
  }, []);

  const refreshOrderHistory = useCallback(
    async (token: string, options: { silent?: boolean } = {}) => {
      if (!options.silent) {
        setOrdersLoading(true);
      }
      try {
        const list = await fetchOrders(token, 20);
        setOrderHistory(list);
      } catch {
        // Ignore non-fatal background order fetch failures
      } finally {
        if (!options.silent) {
          setOrdersLoading(false);
        }
      }
    },
    []
  );

  const dispatchOrderNotification = useCallback((order: Order) => {
    if (order.status !== "CONFIRMED" && order.status !== "CANCELLED") return;
    const dedupKey = `${order.id}:${order.status}`;
    if (notifiedOrdersRef.current.has(dedupKey)) return;
    notifiedOrdersRef.current.add(dedupKey);
    if (typeof window !== "undefined") {
      try {
        window.sessionStorage.setItem(
          NOTIFIED_ORDERS_KEY,
          JSON.stringify(Array.from(notifiedOrdersRef.current).slice(-50))
        );
      } catch {
        // Ignore quota errors
      }
    }

    const totalText = formatINR(order.total_amount_paise);
    const title =
      order.status === "CONFIRMED"
        ? `Order confirmed · ${totalText}`
        : `Order cancelled · ${totalText}`;
    const body =
      order.status === "CONFIRMED"
        ? `${order.id} committed at ${order.store_id} and queued for Mailpit & Push dispatch.`
        : `${order.id} released reserved units back to ${order.store_id} (${order.failure_reason || "payment declined"}).`;

    const alert: ShopperOrderAlert = {
      id: `alert_${order.id}_${order.status}`,
      orderId: order.id,
      status: order.status,
      title,
      body,
      createdAt: new Date().toISOString(),
      read: false,
    };

    setAlerts((prev) => [alert, ...prev.slice(0, 14)]);
    setActiveToast(alert);
    if (toastTimerRef.current !== null) {
      window.clearTimeout(toastTimerRef.current);
    }
    toastTimerRef.current = window.setTimeout(() => {
      setActiveToast(null);
    }, 7000);

    if (
      typeof window !== "undefined" &&
      "Notification" in window &&
      window.Notification.permission === "granted"
    ) {
      try {
        new window.Notification(title, {
          body,
          tag: `blinkut-order-${order.id}`,
          icon: BANNER_FESTIVAL_BAG,
        });
      } catch {
        // Ignore restricted WebView Notification constructors
      }
    }
  }, []);

  const handleRequestBrowserAlerts = async () => {
    if (typeof window === "undefined" || !("Notification" in window)) {
      setBrowserNotifPermission("unsupported");
      return;
    }
    try {
      const perm = await window.Notification.requestPermission();
      setBrowserNotifPermission(perm);
    } catch {
      setBrowserNotifPermission(window.Notification.permission);
    }
  };

  // Keep activeHold and activeOrder persisted across browser refreshes / mobile background reloads
  useEffect(() => {
    if (!storageReady || typeof window === "undefined") return;
    if (activeHold) {
      window.sessionStorage.setItem(HOLD_STORAGE_KEY, JSON.stringify(activeHold));
    } else {
      window.sessionStorage.removeItem(HOLD_STORAGE_KEY);
    }
  }, [activeHold, storageReady]);

  useEffect(() => {
    if (!storageReady || typeof window === "undefined") return;
    if (activeOrder) {
      window.sessionStorage.setItem(ORDER_STORAGE_KEY, JSON.stringify(activeOrder));
    } else {
      window.sessionStorage.removeItem(ORDER_STORAGE_KEY);
    }
  }, [activeOrder, storageReady]);

  // Verify persisted hold & order against authoritative server endpoints after mount or reconnect
  const verifyPersistedState = useCallback(
    async (token: string) => {
      if (activeHold) {
        try {
          const srvRes = await fetchReservation(token, activeHold.reservation.reservation_id);
          if (srvRes.status === "ACTIVE" && new Date(srvRes.expires_at).getTime() > Date.now()) {
            setActiveHold((prev) => (prev ? { ...prev, reservation: srvRes } : prev));
          } else if (
            (srvRes.status === "COMMITTING" || srvRes.status === "CONFIRMED") &&
            srvRes.order_id
          ) {
            setActiveHold(null);
            const srvOrder = await fetchOrder(token, srvRes.order_id);
            setActiveOrder(srvOrder);
            setCheckoutOpen(true);
          } else {
            setActiveHold(null);
            setErrorBanner("Previous reservation expired while disconnected — live stock refreshed.");
            void refreshStoreProducts(selectedStoreId, { silent: true });
          }
        } catch (err) {
          if (err instanceof ApiError && (err.status === 404 || err.status === 403 || err.status === 409)) {
            setActiveHold(null);
          }
        }
      }

      if (activeOrder) {
        try {
          const latest = await fetchOrder(token, activeOrder.id);
          setActiveOrder(latest);
          if (latest.status === "CONFIRMED" || latest.status === "CANCELLED") {
            dispatchOrderNotification(latest);
          }
        } catch {
          // Handled cleanly by polling backoff effect
        }
      }
      await refreshOrderHistory(token, { silent: true });
    },
    [activeHold, activeOrder, dispatchOrderNotification, refreshOrderHistory, refreshStoreProducts, selectedStoreId]
  );

  useEffect(() => {
    if (session?.token && !isOffline) {
      void refreshOrderHistory(session.token, { silent: true });
    }
  }, [session?.token, isOffline, refreshOrderHistory]);

  useEffect(() => {
    if (!ordersDrawerOpen || !session?.token || isOffline) return;
    const hasPending = orderHistory.some(
      (o) => o.status !== "CONFIRMED" && o.status !== "CANCELLED"
    );
    if (!hasPending) return;
    const id = window.setInterval(() => {
      void refreshOrderHistory(session.token, { silent: true });
    }, 2500);
    return () => window.clearInterval(id);
  }, [ordersDrawerOpen, orderHistory, session?.token, isOffline, refreshOrderHistory]);

  useEffect(() => {
    if (!storageReady || !session?.token || verifiedStorageRef.current) return;
    verifiedStorageRef.current = true;
    void verifyPersistedState(session.token);
  }, [storageReady, session?.token, verifyPersistedState]);

  // Online / Offline listeners: pause noisy requests offline and sync seamlessly on reconnect
  useEffect(() => {
    const handleOffline = () => {
      setIsOffline(true);
      setStreamState("polling");
    };
    const handleOnline = () => {
      setIsOffline(false);
      setErrorBanner(null);
      setSseNonce((n) => n + 1);
      void refreshStoreProducts(selectedStoreId, { silent: true });
      if (session?.token) {
        void verifyPersistedState(session.token);
      }
    };
    window.addEventListener("offline", handleOffline);
    window.addEventListener("online", handleOnline);
    return () => {
      window.removeEventListener("offline", handleOffline);
      window.removeEventListener("online", handleOnline);
    };
  }, [selectedStoreId, refreshStoreProducts, session?.token, verifyPersistedState]);

  // Cmd/Ctrl+K shortcut + close Mega-Menu on outside click or Escape
  useEffect(() => {
    const onKeyDown = (e: KeyboardEvent) => {
      if ((e.metaKey || e.ctrlKey) && e.key.toLowerCase() === "k") {
        e.preventDefault();
        searchRef.current?.focus();
      } else if (e.key === "Escape") {
        setMegaMenuOpen(false);
        setAlertsMenuOpen(false);
        setOrdersDrawerOpen(false);
      }
    };
    const onMouseDown = (e: MouseEvent) => {
      if (megaMenuOpen && catbarRef.current && !catbarRef.current.contains(e.target as Node)) {
        setMegaMenuOpen(false);
      }
      if (alertsMenuOpen && alertsWrapRef.current && !alertsWrapRef.current.contains(e.target as Node)) {
        setAlertsMenuOpen(false);
      }
    };
    window.addEventListener("keydown", onKeyDown);
    window.addEventListener("mousedown", onMouseDown);
    return () => {
      window.removeEventListener("keydown", onKeyDown);
      window.removeEventListener("mousedown", onMouseDown);
    };
  }, [megaMenuOpen, alertsMenuOpen]);

  // Smooth 1-second hero carousel auto-advance when enabled (pauses on hover/focus/menu open)
  useEffect(() => {
    if (!autoSlide || heroHovered || megaMenuOpen) return;
    const id = window.setInterval(() => {
      setHeroSlide((prev) => (prev + 1) % HERO_SLIDE_COUNT);
    }, HERO_AUTO_MS);
    return () => window.clearInterval(id);
  }, [autoSlide, heroHovered, megaMenuOpen]);

  const handleRotateGuestSession = async () => {
    setSessionBusy(true);
    setErrorBanner(null);
    try {
      if (activeHold && session?.token) {
        await releaseReservation(session.token, activeHold.reservation.reservation_id);
        setActiveHold(null);
      }
      setActiveOrder(null);
      setOrderHistory([]);
      setAlerts([]);
      setWaitingRoom(null);
      reserveIntentRef.current = null;
      const created = await createGuestSession(`Shopper ${Math.floor(Math.random() * 900 + 100)}`);
      if (typeof window !== "undefined") {
        window.sessionStorage.setItem(SESSION_STORAGE_KEY, JSON.stringify(created));
      }
      setSession(created);
      void refreshStoreProducts(selectedStoreId);
    } catch (err) {
      setErrorBanner(err instanceof Error ? err.message : "Could not rotate shopper session.");
    } finally {
      setSessionBusy(false);
    }
  };

  useEffect(() => {
    if (!dropStartsAt) {
      setDropRemainingMs(0);
      return;
    }
    const tick = () => {
      const rem = new Date(dropStartsAt).getTime() - Date.now();
      setDropRemainingMs(rem > 0 ? rem : 0);
    };
    tick();
    const id = window.setInterval(tick, 1000);
    return () => window.clearInterval(id);
  }, [dropStartsAt]);

  // SSE subscription + real reconnect trigger on network restoration
  useEffect(() => {
    void refreshStoreProducts(selectedStoreId);
    if (isOffline) {
      setStreamState("polling");
      return;
    }

    setStreamState("connecting");
    const es = new EventSource(`/api/stores/${encodeURIComponent(selectedStoreId)}/events`);
    const handleStreamPayload = (ev: MessageEvent) => {
      try {
        const parsed = JSON.parse(ev.data) as { products?: StoreProduct[] };
        if (Array.isArray(parsed.products)) {
          setProducts(parsed.products);
          setLoadingCatalog(false);
          setStreamState("live");
        }
      } catch {
        // Ignore non-JSON heartbeat frames
      }
    };
    es.addEventListener("snapshot", handleStreamPayload);
    es.addEventListener("stock_update", handleStreamPayload);
    es.onopen = () => setStreamState("live");
    es.onerror = () => setStreamState("polling");

    return () => {
      es.close();
    };
  }, [selectedStoreId, refreshStoreProducts, isOffline, sseNonce]);

  // Real 4-second HTTP fallback poll when SSE drops while online
  useEffect(() => {
    if (streamState !== "polling" || isOffline) return;
    const id = window.setInterval(() => {
      void refreshStoreProducts(selectedStoreId, { silent: true });
    }, CATALOG_POLL_INTERVAL_MS);
    return () => window.clearInterval(id);
  }, [streamState, isOffline, selectedStoreId, refreshStoreProducts]);

  // 5-minute atomic reservation TTL countdown ticker
  useEffect(() => {
    if (!activeHold) {
      setTtlRemainingMs(0);
      return;
    }
    const updateTick = () => {
      const exp = new Date(activeHold.reservation.expires_at).getTime();
      const rem = exp - Date.now();
      setTtlRemainingMs(rem > 0 ? rem : 0);
      if (rem <= 0) {
        setActiveHold(null);
        setErrorBanner("Reservation expired after 5 minutes and units were returned to store stock.");
        void refreshStoreProducts(selectedStoreId, { silent: true });
      }
    };
    updateTick();
    const id = window.setInterval(updateTick, 1000);
    return () => window.clearInterval(id);
  }, [activeHold, refreshStoreProducts, selectedStoreId]);

  // Waiting room Retry-After backoff countdown
  useEffect(() => {
    if (!waitingRoom || waitingRoom.countdownSec <= 0) return;
    const id = window.setInterval(() => {
      setWaitingRoom((prev) =>
        prev ? { ...prev, countdownSec: Math.max(0, prev.countdownSec - 1) } : null
      );
    }, 1000);
    return () => window.clearInterval(id);
  }, [waitingRoom]);

  // Bounded exponential backoff order polling (300ms -> 1s -> 2s -> 4s) on transient outages
  useEffect(() => {
    if (!activeOrder || !session?.token) {
      setOrderSyncState("idle");
      return;
    }
    if (activeOrder.status === "CONFIRMED" || activeOrder.status === "CANCELLED") {
      setOrderSyncState("idle");
      return;
    }

    let cancelled = false;
    let delayMs = 300;
    let timerId = 0;

    const pollOnce = async () => {
      if (cancelled) return;
      if (isOffline) {
        setOrderSyncState("reconnecting");
        timerId = window.setTimeout(() => void pollOnce(), 1500);
        return;
      }

      try {
        const latest = await fetchOrder(session.token, activeOrder.id);
        if (cancelled) return;
        setActiveOrder(latest);
        if (latest.status === "CONFIRMED" || latest.status === "CANCELLED") {
          setOrderSyncState("idle");
          dispatchOrderNotification(latest);
          void refreshOrderHistory(session.token, { silent: true });
          void refreshStoreProducts(selectedStoreId, { silent: true });
          return;
        }
        delayMs = 300;
        setOrderSyncState("polling");
      } catch {
        if (cancelled) return;
        setOrderSyncState("reconnecting");
        delayMs = delayMs < 1000 ? 1000 : Math.min(delayMs * 2, 4000);
      }

      if (!cancelled) {
        timerId = window.setTimeout(() => void pollOnce(), delayMs);
      }
    };

    setOrderSyncState("polling");
    timerId = window.setTimeout(() => void pollOnce(), delayMs);

    return () => {
      cancelled = true;
      window.clearTimeout(timerId);
    };
  }, [activeOrder, dispatchOrderNotification, isOffline, refreshOrderHistory, refreshStoreProducts, selectedStoreId, session?.token]);

  const categories = useMemo(() => {
    const unique = Array.from(new Set(products.map((p) => p.category))).sort();
    return ["drop", ...unique];
  }, [products]);

  const megaGroups = useMemo(() => {
    const tabFiltered = products.filter((p) => {
      if (megaTab === "drop" && !p.is_hot) return false;
      if (megaTab === "essentials" && p.is_hot) return false;
      if (megaTab === "low" && p.availability !== "LOW_STOCK") return false;
      if (megaTab === "instock" && p.available_stock <= 0) return false;
      return true;
    });

    const mapped = MEGA_AISLES.map((aisle) => {
      const items = tabFiltered.filter((p) => aisle.categories.includes(p.category));
      return {
        title: aisle.title,
        filterValue: megaTab === "drop" ? "drop" : aisle.id,
        items: items.slice(0, 5),
      };
    }).filter((a) => a.items.length > 0);

    if (mapped.length > 0) {
      return mapped;
    }

    const byCat = new Map<string, StoreProduct[]>();
    for (const p of tabFiltered) {
      const list = byCat.get(p.category) || [];
      list.push(p);
      byCat.set(p.category, list);
    }
    return Array.from(byCat.entries())
      .slice(0, 4)
      .map(([category, items]) => ({
        title: category,
        filterValue: category,
        items: items.slice(0, 5),
      }));
  }, [products, megaTab]);

  const filteredProducts = useMemo(() => {
    const q = searchQuery.trim().toLowerCase();
    const matchedAisle = MEGA_AISLES.find((a) => a.id === categoryFilter);
    return products.filter((p) => {
      if (matchedAisle && !matchedAisle.categories.includes(p.category)) return false;
      if (categoryFilter === "drop" && !p.is_hot) return false;
      if (categoryFilter === "essentials" && p.is_hot) return false;
      if (categoryFilter === "low" && p.availability !== "LOW_STOCK") return false;
      if (categoryFilter === "instock" && p.available_stock <= 0) return false;
      if (
        !matchedAisle &&
        categoryFilter !== "all" &&
        categoryFilter !== "drop" &&
        categoryFilter !== "essentials" &&
        categoryFilter !== "low" &&
        categoryFilter !== "instock" &&
        p.category !== categoryFilter
      ) {
        return false;
      }
      if (q && !p.name.toLowerCase().includes(q) && !p.category.toLowerCase().includes(q)) {
        return false;
      }
      return true;
    });
  }, [products, categoryFilter, searchQuery]);

  const selectedStore = useMemo(
    () => stores.find((s) => s.id === selectedStoreId) || null,
    [stores, selectedStoreId]
  );

  const hubSummary = useMemo(() => {
    const hotItems = products.filter((p) => p.is_hot);
    const hotUnits = hotItems.reduce((acc, item) => acc + item.available_stock, 0);
    const inStockSkus = products.filter((p) => p.available_stock > 0).length;
    return {
      totalSkus: products.length,
      inStockSkus,
      hotUnits,
      featured: hotItems.find((i) => i.available_stock > 0) || products[0] || null,
    };
  }, [products]);

  const scrollToShelf = useCallback(() => {
    if (typeof document !== "undefined") {
      document.getElementById("catalog-shelf")?.scrollIntoView({ behavior: "smooth" });
    }
  }, []);

  const openAndFocusCheckout = useCallback(() => {
    setCheckoutOpen(true);
    window.setTimeout(() => {
      railRef.current?.scrollIntoView({ behavior: "smooth", block: "nearest" });
    }, 50);
  }, []);

  const handleFindNearestStore = useCallback(async (item: StoreProduct) => {
    setNearestFallback({ product: item, matches: [], loading: true });
    try {
      const matches = await fetchNearestAvailableStores(item.store_id, item.product_id, 1);
      setNearestFallback({ product: item, matches, loading: false });
    } catch {
      setNearestFallback({ product: item, matches: [], loading: false });
    }
  }, []);

  const selectedQty = (item: StoreProduct): number => {
    const saved = qtyByProduct[item.product_id] ?? 1;
    return Math.max(1, Math.min(saved, Math.max(1, Math.min(item.available_stock, 10))));
  };

  const adjustQty = (item: StoreProduct, delta: number) => {
    const maxAllowed = Math.max(1, Math.min(item.available_stock, 10));
    setQtyByProduct((prev) => {
      const next = Math.max(1, Math.min((prev[item.product_id] ?? 1) + delta, maxAllowed));
      return { ...prev, [item.product_id]: next };
    });
  };

  const holdStats = useMemo(() => {
    if (!activeHold) {
      return { totalUnits: 0, totalPaise: 0 };
    }
    return activeHold.items.reduce(
      (acc, line) => ({
        totalUnits: acc.totalUnits + line.qty,
        totalPaise: acc.totalPaise + line.product.price_paise * line.qty,
      }),
      { totalUnits: 0, totalPaise: 0 }
    );
  }, [activeHold]);

  const unreadAlertCount = useMemo(
    () => alerts.filter((a) => !a.read).length,
    [alerts]
  );

  const handleReserve = async (item: StoreProduct, explicitQty?: number) => {
    const qty = explicitQty ?? selectedQty(item);
    setErrorBanner(null);
    setNearestFallback(null);
    setReservingProductId(item.product_id);

    const baseLines: ActiveHoldLine[] =
      activeHold && activeHold.storeId === item.store_id ? [...activeHold.items] : [];
    const existingIdx = baseLines.findIndex((l) => l.product.product_id === item.product_id);
    if (existingIdx >= 0) {
      const currQty = baseLines[existingIdx].qty;
      const nextQty =
        explicitQty === undefined || currQty === qty
          ? Math.min(currQty + 1, Math.max(1, Math.min(item.available_stock + currQty, 10)))
          : qty;
      baseLines[existingIdx] = { product: item, qty: nextQty };
    } else {
      baseLines.push({ product: item, qty });
    }

    const sortedLines = [...baseLines].sort((a, b) =>
      a.product.product_id.localeCompare(b.product.product_id)
    );
    const intentSig = `${item.store_id}:${sortedLines
      .map((l) => `${l.product.product_id}=${l.qty}`)
      .join(",")}`;
    if (reserveIntentRef.current?.sig !== intentSig) {
      reserveIntentRef.current = { sig: intentSig, key: createIdempotencyKey("res") };
    }
    const reserveIdemKey = reserveIntentRef.current.key;

    try {
      const auth = await ensureSession();
      if (activeHold) {
        try {
          await releaseReservation(auth.token, activeHold.reservation.reservation_id);
        } catch (relErr) {
          if (!(relErr instanceof ApiError && relErr.status === 403)) {
            throw relErr;
          }
        }
      }
      const res = await reserveBasket(
        auth.token,
        item.store_id,
        sortedLines.map((l) => ({ product_id: l.product.product_id, qty: l.qty })),
        reserveIdemKey
      );
      reserveIntentRef.current = null;
      setWaitingRoom(null);
      setActiveOrder(null);
      setCheckoutPhase("idle");
      setActiveHold({ reservation: res, storeId: item.store_id, items: sortedLines });
      setCheckoutOpen(true);
      void refreshStoreProducts(item.store_id, { silent: true });
    } catch (err) {
      if (activeHold) {
        // Previous hold was released before re-reserving the expanded basket; clear stale local state cleanly.
        setActiveHold(null);
      }
      if (err instanceof ApiError && err.status === 409) {
        reserveIntentRef.current = null;
        if (err.code === "DROP_NOT_LIVE" || err.code === "PER_USER_CAP_EXCEEDED") {
          setErrorBanner(err.message);
        } else {
          setErrorBanner(`${item.name} just sold out at ${item.store_id}. Checking nearest dark stores…`);
          void handleFindNearestStore(item);
        }
        void refreshStoreProducts(item.store_id, { silent: true });
      } else if (err instanceof ApiError && err.status === 429) {
        setCheckoutOpen(true);
        const waitSec = err.retryAfterSeconds || 2;
        setWaitingRoom({
          product: item,
          ticket: err.waitingRoom || {
            admitted: false,
            active_inflight: 24,
            queue_position: 1,
            queue_depth: 1,
            retry_after_seconds: waitSec,
          },
          countdownSec: waitSec,
        });
      } else if (
        err instanceof ApiError &&
        (err.code === "REQUEST_TIMEOUT" || err.code === "NETWORK_OFFLINE")
      ) {
        setErrorBanner(err.message);
      } else {
        reserveIntentRef.current = null;
        setErrorBanner(err instanceof Error ? err.message : "Could not reserve unit.");
      }
    } finally {
      setReservingProductId(null);
    }
  };

  const handleRemoveHoldItem = async (productId: string) => {
    if (!activeHold) return;
    const remaining = activeHold.items.filter((l) => l.product.product_id !== productId);
    if (remaining.length === 0) {
      await handleReleaseHold();
      return;
    }

    setErrorBanner(null);
    setReservingProductId(productId);
    try {
      const auth = await ensureSession();
      await releaseReservation(auth.token, activeHold.reservation.reservation_id);
      const res = await reserveBasket(
        auth.token,
        activeHold.storeId,
        remaining.map((l) => ({ product_id: l.product.product_id, qty: l.qty })),
        createIdempotencyKey("res")
      );
      setActiveHold({ reservation: res, storeId: activeHold.storeId, items: remaining });
      void refreshStoreProducts(activeHold.storeId, { silent: true });
    } catch (err) {
      setActiveHold(null);
      setErrorBanner(err instanceof Error ? err.message : "Could not update reserved basket.");
    } finally {
      setReservingProductId(null);
    }
  };

  const handleRefreshWaitingRoom = async () => {
    if (!waitingRoom) return;
    try {
      const auth = await ensureSession();
      const status = await fetchWaitingRoomStatus(
        auth.token,
        waitingRoom.product.store_id,
        waitingRoom.product.product_id
      );
      if (status.admitted) {
        await handleReserve(waitingRoom.product);
      } else {
        setWaitingRoom({
          ...waitingRoom,
          ticket: status,
          countdownSec: status.retry_after_seconds || 1,
        });
      }
    } catch (err) {
      setErrorBanner(err instanceof Error ? err.message : "Waiting room check failed.");
    }
  };

  const handleReleaseHold = async () => {
    if (!activeHold) return;
    setErrorBanner(null);
    try {
      const auth = await ensureSession();
      await releaseReservation(auth.token, activeHold.reservation.reservation_id);
      setActiveHold(null);
      reserveIntentRef.current = null;
      void refreshStoreProducts(selectedStoreId, { silent: true });
    } catch (err) {
      if (err instanceof ApiError && err.status === 403) {
        setActiveHold(null);
        return;
      }
      setErrorBanner(err instanceof Error ? err.message : "Could not release hold.");
    }
  };

  const handleCheckout = async () => {
    if (!activeHold) return;
    setCheckoutBusy(true);
    setCheckoutPhase("claiming");
    setErrorBanner(null);
    setCheckoutOpen(true);

    if (checkoutTimerRef.current !== null) {
      window.clearTimeout(checkoutTimerRef.current);
      checkoutTimerRef.current = null;
    }

    try {
      const auth = await ensureSession();
      const idemKey = `web-${activeHold.reservation.reservation_id}`;
      const order = await startCheckout(
        auth.token,
        activeHold.reservation.reservation_id,
        idemKey,
        paymentMode
      );

      setCheckoutPhase("verifying");
      const settleOrder = () => {
        setCheckoutPhase("idle");
        setCheckoutBusy(false);
        setActiveOrder(order);
        setActiveHold(null);
        void refreshOrderHistory(auth.token, { silent: true });
        if (order.status === "CONFIRMED" || order.status === "CANCELLED") {
          dispatchOrderNotification(order);
          void refreshStoreProducts(selectedStoreId, { silent: true });
        }
      };

      if (order.status === "CONFIRMED" || order.status === "CANCELLED") {
        checkoutTimerRef.current = window.setTimeout(settleOrder, 360);
      } else {
        settleOrder();
      }
    } catch (err) {
      setCheckoutPhase("idle");
      setCheckoutBusy(false);
      setErrorBanner(err instanceof Error ? err.message : "Checkout failed.");
    }
  };

  const showRail = checkoutOpen;
  const shopperInitial = session?.user?.name?.trim()?.charAt(0)?.toUpperCase() || "A";

  return (
    <div className="sf-shell">
      <header className="sf-topbar">
        <div className="sf-container sf-topbar-inner">
          <div className="sf-brand-left">
            <a className="sf-brand-link" href="/">
              <SparkIcon className="sf-brand-spark" />
              <span>BLINKUT</span>
            </a>

            <div className="sf-store-select-wrap">
              <svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2" aria-hidden="true">
                <path d="M12 21s-7-6.5-7-11.5A7 7 0 0 1 19 9.5C19 14.5 12 21 12 21Z" />
                <circle cx="12" cy="9.5" r="2.5" />
              </svg>
              <label htmlFor="store-select" className="visually-hidden">
                Dark store
              </label>
              <select
                id="store-select"
                className="sf-store-select"
                value={selectedStoreId}
                onChange={(e) => {
                  setSelectedStoreId(e.target.value);
                  setWaitingRoom(null);
                  setNearestFallback(null);
                }}
              >
                {stores.length === 0 ? (
                  <option value={selectedStoreId}>{selectedStoreId}</option>
                ) : (
                  stores.map((st) => (
                    <option key={st.id} value={st.id}>
                      {st.city} - {st.zone} ({st.id})
                    </option>
                  ))
                )}
              </select>
            </div>
          </div>

          <div className="sf-search-wrap">
            <svg className="sf-search-icon" width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2" aria-hidden="true">
              <circle cx="11" cy="11" r="7" />
              <path d="M20 20l-3.5-3.5" />
            </svg>
            <input
              ref={searchRef}
              type="search"
              className="sf-search-input"
              aria-label="Search store inventory"
              placeholder="Search SKUs, products…"
              value={searchQuery}
              onChange={(e) => setSearchQuery(e.target.value)}
            />
            <span className="sf-kbd-hint" aria-hidden="true">
              ⌘K
            </span>
          </div>

          <div className="sf-top-actions">
            <span className={`sf-pill-status ${streamState === "live" && !isOffline ? "live" : ""}`}>
              <span className="sf-dot" aria-hidden="true" />
              {isOffline
                ? "Offline — paused"
                : streamState === "live"
                ? "SSE stock stream active"
                : streamState === "connecting"
                ? "Connecting stream"
                : "Polling catalog (4s)"}
            </span>
            <button
              type="button"
              className="sf-pill-btn"
              disabled={sessionBusy}
              onClick={handleRotateGuestSession}
              title="Rotate guest shopper session"
            >
              {session ? `Session: ${session.user.name} ▾` : "Start session"}
            </button>
            <button
              type="button"
              className="sf-pill-btn"
              onClick={() => {
                setOrdersDrawerOpen(true);
                setAlertsMenuOpen(false);
                if (session?.token) {
                  void refreshOrderHistory(session.token);
                }
              }}
            >
              <span>Orders</span>
              {orderHistory.length > 0 && (
                <span className="sf-count-chip num">{orderHistory.length}</span>
              )}
            </button>

            <div className="sf-alerts-wrap" ref={alertsWrapRef}>
              <button
                type="button"
                className="sf-pill-btn"
                aria-expanded={alertsMenuOpen}
                aria-label="Order notifications"
                onClick={() => {
                  setAlertsMenuOpen((prev) => !prev);
                  setAlerts((curr) => curr.map((a) => ({ ...a, read: true })));
                }}
              >
                <svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2.1" aria-hidden="true">
                  <path d="M18 8A6 6 0 0 0 6 8c0 7-3 9-3 9h18s-3-2-3-9" />
                  <path d="M13.73 21a2 2 0 0 1-3.46 0" />
                </svg>
                <span>Alerts</span>
                {unreadAlertCount > 0 && (
                  <span className="sf-count-chip alert num">{unreadAlertCount}</span>
                )}
              </button>

              {alertsMenuOpen && (
                <div className="sf-alerts-popover" role="dialog" aria-label="Order delivery notifications">
                  <div className="sf-alerts-head">
                    <strong>Order alerts</strong>
                    {browserNotifPermission === "default" ? (
                      <button
                        type="button"
                        className="sf-btn-yellow"
                        style={{ height: 28, padding: "0 10px", fontSize: "0.72rem" }}
                        onClick={() => void handleRequestBrowserAlerts()}
                      >
                        Enable browser pop-ups
                      </button>
                    ) : browserNotifPermission === "granted" ? (
                      <span className="sf-notif-badge ok">Browser pop-ups on</span>
                    ) : (
                      <span className="sf-notif-badge">In-app active</span>
                    )}
                  </div>

                  {alerts.length === 0 ? (
                    <p className="sf-alerts-empty">
                      Order confirmation and release alerts from the async saga appear here immediately.
                    </p>
                  ) : (
                    <ul className="sf-alerts-list">
                      {alerts.map((al) => (
                        <li key={al.id}>
                          <button
                            type="button"
                            className="sf-alerts-item"
                            onClick={() => {
                              const found = orderHistory.find((o) => o.id === al.orderId);
                              if (found) {
                                setActiveOrder(found);
                              } else if (session?.token) {
                                void fetchOrder(session.token, al.orderId).then(setActiveOrder);
                              }
                              setCheckoutOpen(true);
                              setAlertsMenuOpen(false);
                            }}
                          >
                            <span className={`sf-alert-dot ${al.status === "CONFIRMED" ? "ok" : "warn"}`} />
                            <div style={{ minWidth: 0 }}>
                              <strong style={{ display: "block", fontSize: "0.8rem" }}>{al.title}</strong>
                              <span style={{ fontSize: "0.73rem", color: "var(--sf-muted)" }}>
                                {al.orderId} · {al.status}
                              </span>
                            </div>
                          </button>
                        </li>
                      ))}
                    </ul>
                  )}
                </div>
              )}
            </div>

            <a className="sf-pill-btn" href="/docs">
              API contracts
            </a>
            <a className="sf-pill-btn" href="/ops">
              Ops desk
            </a>
            <span className="sf-avatar-circle" aria-hidden="true">
              {shopperInitial}
            </span>
          </div>
        </div>
      </header>

      <nav className="sf-catbar" ref={catbarRef} aria-label="Product categories">
        <div className="sf-container sf-catbar-container">
          <div className="sf-catbar-inner">
            <button
              type="button"
              className="sf-cat-all-btn"
              aria-expanded={megaMenuOpen}
              aria-haspopup="true"
              onClick={() => setMegaMenuOpen((open) => !open)}
            >
              <CategoryGlyph name="all" />
              <span>All Items</span>
              <svg
                className="sf-cat-all-chevron"
                width="14"
                height="14"
                viewBox="0 0 24 24"
                fill="none"
                stroke="currentColor"
                strokeWidth="2.4"
                aria-hidden="true"
              >
                <path d="M6 9l6 6 6-6" />
              </svg>
            </button>

            <div className="sf-cat-scroll" ref={catScrollRef} role="group" aria-label="Product filters">
              {categories.map((cat) => (
                <button
                  key={cat}
                  type="button"
                  className="sf-cat-pill"
                  aria-pressed={categoryFilter === cat}
                  onClick={() => {
                    setCategoryFilter(cat);
                    setMegaMenuOpen(false);
                  }}
                >
                  <CategoryGlyph name={cat} />
                  <span>{cat === "drop" ? "Festival drops" : cat}</span>
                </button>
              ))}
            </div>

            <button
              type="button"
              className="sf-cat-next"
              aria-label="Scroll categories right"
              onClick={() => catScrollRef.current?.scrollBy({ left: 220, behavior: "smooth" })}
            >
              ›
            </button>
          </div>

          {megaMenuOpen && (
            <div className="sf-mega-menu" role="region" aria-label="All categories menu">
              <div className="sf-mega-sidebar">
                {(
                  [
                    { id: "all", label: "All Categories", filter: "all" },
                    { id: "drop", label: "Festival Specials", filter: "drop" },
                    { id: "essentials", label: "Daily Staples", filter: "essentials" },
                    { id: "low", label: "Low Stock Alerts", filter: "low" },
                    { id: "instock", label: "In Stock Now", filter: "instock" },
                  ] as const
                ).map((tab) => (
                  <button
                    key={tab.id}
                    type="button"
                    className={`sf-mega-tab ${megaTab === tab.id ? "active" : ""}`}
                    onMouseEnter={() => setMegaTab(tab.id)}
                    onClick={() => {
                      setMegaTab(tab.id);
                      setCategoryFilter(tab.filter);
                      setMegaMenuOpen(false);
                      scrollToShelf();
                    }}
                  >
                    <CategoryGlyph name={tab.id === "drop" ? "drop" : tab.id} />
                    <span>{tab.label}</span>
                  </button>
                ))}
              </div>

              <div className="sf-mega-cols">
                {megaGroups.map((group) => (
                  <div key={group.title} className="sf-mega-col">
                    <h3 className="sf-mega-col-title">{group.title}</h3>
                    {group.items.map((item) => (
                      <button
                        key={item.product_id}
                        type="button"
                        className="sf-mega-item-btn"
                        onClick={() => {
                          setCategoryFilter(item.category);
                          setSearchQuery(item.name);
                          setMegaMenuOpen(false);
                          scrollToShelf();
                        }}
                      >
                        <span className="sf-mega-item-thumb">
                          <ProductThumb item={item} size={22} priority />
                        </span>
                        <span className="sf-mega-item-label">{item.name}</span>
                      </button>
                    ))}
                    <button
                      type="button"
                      className="sf-mega-view-all"
                      onClick={() => {
                        setCategoryFilter(group.filterValue);
                        setSearchQuery("");
                        setMegaMenuOpen(false);
                        scrollToShelf();
                      }}
                    >
                      View all →
                    </button>
                  </div>
                ))}
              </div>

              <div className="sf-mega-promo">
                <div className="sf-mega-promo-copy">
                  <h3 className="sf-mega-promo-title">Festival Drop Live Now!</h3>
                  <p className="sf-mega-promo-sub num">
                    {hubSummary.hotUnits} units ready · Zero oversell
                  </p>
                  <button
                    type="button"
                    className="sf-btn-dark"
                    style={{ height: 34, padding: "0 14px", fontSize: "0.78rem", marginTop: 4 }}
                    onClick={() => {
                      setCategoryFilter("drop");
                      setSearchQuery("");
                      setMegaMenuOpen(false);
                      scrollToShelf();
                    }}
                  >
                    Shop Deals →
                  </button>
                </div>
                <div className="sf-mega-promo-img-wrap">
                  <Image
                    src={BANNER_FESTIVAL_BAG}
                    alt="Blinkut festival bag with diya and sweets"
                    width={240}
                    height={180}
                    className="sf-mega-promo-img"
                  />
                </div>
              </div>
            </div>
          )}
        </div>
      </nav>

      <section className="sf-hero">
        <div className="sf-container sf-hero-grid">
          <div
            className="sf-hero-carousel"
            onMouseEnter={() => setHeroHovered(true)}
            onMouseLeave={() => setHeroHovered(false)}
            onTouchStart={() => setHeroHovered(true)}
            onTouchEnd={() => setHeroHovered(false)}
            onFocusCapture={() => setHeroHovered(true)}
            onBlurCapture={() => setHeroHovered(false)}
          >
            <button
              type="button"
              className="sf-hero-arrow prev"
              aria-label="Previous highlight"
              onClick={() => setHeroSlide((prev) => (prev - 1 + HERO_SLIDE_COUNT) % HERO_SLIDE_COUNT)}
            >
              ‹
            </button>

            <div className="sf-hero-viewport">
              <div
                className="sf-hero-track"
                style={{ transform: `translateX(-${heroSlide * (100 / HERO_SLIDE_COUNT)}%)` }}
              >
                <div className="sf-hero-slide">
                  <div className="sf-hero-copy">
                    <span className="sf-promo-pill">⚡ Limited time offer</span>
                    <h1 className="sf-hero-title">Festival drop, zero oversell</h1>
                    <p className="sf-hero-lead">
                      Atomic PostgreSQL stock holds with five-minute countdowns and zero overselling.
                    </p>
                    <div className="sf-hero-ctas">
                      <button
                        type="button"
                        className="sf-btn-yellow"
                        onClick={() => {
                          setCategoryFilter("drop");
                          scrollToShelf();
                        }}
                      >
                        Shop Festival Deals →
                      </button>
                      <button
                        type="button"
                        className="sf-btn-outline"
                        onClick={() => void refreshStoreProducts(selectedStoreId)}
                      >
                        ↻ Refresh read model
                      </button>
                    </div>
                  </div>

                  <div className="sf-hero-slide-visual">
                    <Image
                      src={BANNER_FESTIVAL_BAG}
                      alt="Blinkut festival bag with diya, besan laddoos, and gift boxes"
                      width={420}
                      height={315}
                      sizes="(max-width: 768px) 240px, 360px"
                      priority
                      className="sf-hero-bag-img"
                    />
                  </div>
                </div>

                <div className="sf-hero-slide">
                  <div className="sf-hero-copy">
                    <span className="sf-promo-pill">✦ Five-minute atomic hold</span>
                    <h2 className="sf-hero-title">Five-minute holds, zero oversell</h2>
                    <p className="sf-hero-lead">
                      Rate-limited admission waiting room and signed webhook checkout protect contested SKUs under peak load.
                    </p>
                    <div className="sf-hero-ctas">
                      <a className="sf-btn-dark" href="#catalog-shelf">
                        Browse shelf →
                      </a>
                      <a className="sf-btn-outline" href="/docs">
                        API contracts
                      </a>
                    </div>
                  </div>

                  <div className="sf-hero-slide-visual">
                    <Image
                      src={BANNER_FESTIVAL_DROP}
                      alt="Shopping cart loaded with Blinkut festival drop gift boxes"
                      width={320}
                      height={320}
                      sizes="(max-width: 768px) 170px, 280px"
                      priority
                      className="sf-hero-cart-img"
                    />
                  </div>
                </div>

                <div className="sf-hero-slide">
                  <div className="sf-hero-copy">
                    <span className="sf-promo-pill">● 500 Regional Dark Stores</span>
                    <h2 className="sf-hero-title">500 regional hubs synced live</h2>
                    <p className="sf-hero-lead">
                      Redis CQRS catalog cache refreshes within seconds over Redpanda transactional outbox workers.
                    </p>
                    <div className="sf-hero-ctas">
                      <button
                        type="button"
                        className="sf-btn-dark"
                        onClick={() => void refreshStoreProducts(selectedStoreId)}
                      >
                        ↻ Sync hub read view
                      </button>
                      <a className="sf-btn-outline" href="/ops">
                        Open Ops desk
                      </a>
                    </div>
                  </div>

                  <div className="sf-hero-slide-visual">
                    <div className="sf-hero-trio">
                      {products.slice(0, 4).map((p) => (
                        <div key={p.product_id} className="sf-hero-trio-tile">
                          <ProductThumb item={p} size={110} priority />
                        </div>
                      ))}
                    </div>
                  </div>
                </div>
              </div>
            </div>

            <button
              type="button"
              className="sf-hero-arrow next"
              aria-label="Next highlight"
              onClick={() => setHeroSlide((prev) => (prev + 1) % HERO_SLIDE_COUNT)}
            >
              ›
            </button>

            <div className="sf-hero-controls">
              <div className="sf-hero-controls-left">
                <button
                  type="button"
                  className="sf-hero-inline-arrow"
                  aria-label="Previous highlight"
                  onClick={() =>
                    setHeroSlide((prev) => (prev - 1 + HERO_SLIDE_COUNT) % HERO_SLIDE_COUNT)
                  }
                >
                  ‹
                </button>
                <div className="sf-carousel-dots" role="tablist" aria-label="Highlight slides">
                  {[0, 1, 2].map((idx) => (
                    <button
                      key={idx}
                      type="button"
                      role="tab"
                      aria-selected={heroSlide === idx}
                      aria-label={`Slide ${idx + 1}`}
                      className={`sf-carousel-dot ${heroSlide === idx ? "active" : ""}`}
                      onClick={() => setHeroSlide(idx)}
                    />
                  ))}
                </div>
                <button
                  type="button"
                  className="sf-hero-inline-arrow"
                  aria-label="Next highlight"
                  onClick={() => setHeroSlide((prev) => (prev + 1) % HERO_SLIDE_COUNT)}
                >
                  ›
                </button>
              </div>

              <button
                type="button"
                role="switch"
                aria-checked={autoSlide}
                className="sf-auto-toggle"
                onClick={() => setAutoSlide((v) => !v)}
              >
                <span>Auto</span>
                <span className="sf-auto-switch" aria-hidden="true">
                  <span className="sf-auto-knob" />
                </span>
              </button>
            </div>
          </div>

          <aside className="sf-hub-card" aria-label="Active dark store stock summary">
            <div className="sf-hub-head">
              <div className="sf-hub-identity">
                <div className="sf-hub-icon-box" aria-hidden="true">
                  <svg width="20" height="20" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2">
                    <path d="M3 9L5 4H19L21 9V20H3V9Z" />
                    <path d="M9 20V14H15V20" />
                  </svg>
                </div>
                <div>
                  <h2 className="sf-hub-title">
                    {selectedStore ? selectedStore.name : `Hub ${selectedStoreId}`}
                  </h2>
                  <p className="sf-hub-sub">
                    {selectedStore ? `${selectedStore.zone}, ${selectedStore.city}` : "CQRS Redis read view"}
                  </p>
                </div>
              </div>
              <span className="sf-live-tag">
                <span
                  className="sf-dot"
                  style={{ background: isOffline ? "#f59e0b" : "#22c55e" }}
                  aria-hidden="true"
                />
                {isOffline ? "Offline" : "Live"}
              </span>
            </div>

            <div className="sf-hub-metrics">
              <div className="sf-hub-stat">
                <div className="sf-hub-stat-top">
                  <span className="sf-hub-stat-val num">{hubSummary.totalSkus}</span>
                  <span aria-hidden="true">📦</span>
                </div>
                <span className="sf-hub-stat-label">Seeded SKUs</span>
              </div>
              <div className="sf-hub-stat">
                <div className="sf-hub-stat-top">
                  <span className="sf-hub-stat-val num">{hubSummary.inStockSkus}</span>
                  <span style={{ color: "#16a34a" }} aria-hidden="true">✓</span>
                </div>
                <span className="sf-hub-stat-label">In stock</span>
              </div>
              <div className="sf-hub-stat">
                <div className="sf-hub-stat-top">
                  <span className="sf-hub-stat-val num">{hubSummary.hotUnits}</span>
                  <span aria-hidden="true">🔥</span>
                </div>
                <span className="sf-hub-stat-label">Drop left</span>
              </div>
            </div>

            {hubSummary.featured && (
              <div className="sf-hub-featured">
                <div className="sf-hub-feat-info">
                  <div className="sf-hub-feat-thumb">
                    <ProductThumb item={hubSummary.featured} size={44} priority />
                  </div>
                  <div style={{ minWidth: 0 }}>
                    <strong
                      style={{
                        display: "block",
                        fontSize: "0.88rem",
                        whiteSpace: "nowrap",
                        overflow: "hidden",
                        textOverflow: "ellipsis",
                      }}
                    >
                      {hubSummary.featured.name}
                    </strong>
                    <span className="num" style={{ fontSize: "0.78rem", color: "#15803d", fontWeight: 600 }}>
                      {formatINR(hubSummary.featured.price_paise)} ({hubSummary.featured.available_stock} units available)
                    </span>
                  </div>
                </div>
                <button
                  type="button"
                  className="sf-btn-yellow"
                  style={{ height: 36, padding: "0 14px", flexShrink: 0 }}
                  disabled={
                    dropRemainingMs > 0 ||
                    hubSummary.featured.available_stock <= 0 ||
                    reservingProductId === hubSummary.featured.product_id
                  }
                  onClick={() => void handleReserve(hubSummary.featured!, 1)}
                >
                  {dropRemainingMs > 0
                    ? "Drop locked"
                    : reservingProductId === hubSummary.featured.product_id
                    ? "Reserving…"
                    : "Hold 1 unit"}
                </button>
              </div>
            )}
          </aside>
        </div>
      </section>

      <main className="sf-main" id="catalog-shelf">
        <div className={`sf-container sf-main-grid ${showRail ? "with-rail" : ""}`}>
          <section className="sf-shelf-shell" aria-label="Dark Store Shelf">
            <div className="sf-shelf-head">
              <div className="sf-shelf-title-row">
                <svg width="20" height="20" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2" aria-hidden="true">
                  <path d="M21 8L12 3L3 8V16L12 21L21 16V8Z" />
                  <path d="M3 8L12 13L21 8M12 13V21" />
                </svg>
                <h2>Dark Store Shelf</h2>
              </div>

              <div className="sf-shelf-tools">
                {(categoryFilter !== "all" || searchQuery.trim() !== "") && (
                  <button
                    type="button"
                    className="sf-pill-btn"
                    style={{ height: 30, padding: "0 10px", fontSize: "0.76rem" }}
                    onClick={() => {
                      setCategoryFilter("all");
                      setSearchQuery("");
                    }}
                  >
                    ✕ Clear filter
                  </button>
                )}
                <span className="num" style={{ fontSize: "0.84rem", color: "var(--sf-muted)" }}>
                  {loadingCatalog ? "Loading catalog…" : `${filteredProducts.length} items shown`}
                </span>
                <div className="sf-view-toggle" role="group" aria-label="Catalog view">
                  <button
                    type="button"
                    className="sf-view-btn"
                    title="Slider shelf view"
                    aria-label="Slider shelf view"
                    aria-pressed={viewMode === "slider"}
                    onClick={() => setViewMode("slider")}
                  >
                    ◫
                  </button>
                  <button
                    type="button"
                    className="sf-view-btn"
                    title="Grid view"
                    aria-label="Grid view"
                    aria-pressed={viewMode === "grid"}
                    onClick={() => setViewMode("grid")}
                  >
                    ⊞
                  </button>
                  <button
                    type="button"
                    className="sf-view-btn"
                    title="List view"
                    aria-label="List view"
                    aria-pressed={viewMode === "list"}
                    onClick={() => setViewMode("list")}
                  >
                    ☰
                  </button>
                </div>

                <button
                  type="button"
                  className="sf-rail-trigger-btn"
                  aria-expanded={showRail}
                  onClick={() => setCheckoutOpen((prev) => !prev)}
                >
                  <svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2" aria-hidden="true">
                    <circle cx="9" cy="20" r="1.5" />
                    <circle cx="18" cy="20" r="1.5" />
                    <path d="M2 3H5L7.6 15.2A2 2 0 0 0 9.6 16.8H18.4A2 2 0 0 0 20.4 15.2L22 7H6" />
                  </svg>
                  <span>Reservation &amp; checkout</span>
                  <span className={`sf-rail-badge ${activeHold ? "holding" : ""}`}>
                    {activeHold
                      ? formatCountdown(ttlRemainingMs)
                      : activeOrder
                      ? activeOrder.status
                      : "Idle"}
                  </span>
                </button>
              </div>
            </div>

            {isOffline && (
              <div className="sf-offline-banner" role="status">
                <span>Connection lost — waiting to reconnect</span>
                <button
                  type="button"
                  className="sf-pill-btn"
                  style={{ height: 28, padding: "0 10px", fontSize: "0.74rem" }}
                  onClick={() => void refreshStoreProducts(selectedStoreId)}
                >
                  Retry now
                </button>
              </div>
            )}

            {errorBanner && (
              <div className="sf-alert-box sf-alert-error" role="alert">
                {errorBanner}
              </div>
            )}

            {dropRemainingMs > 0 && dropStartsAt && (
              <div className="sf-alert-box sf-alert-amber" role="status">
                <strong>
                  Festival drop opens in <span className="num">{formatCountdown(dropRemainingMs)}</span>
                </strong>
                <span style={{ fontSize: "0.82rem", color: "var(--sf-ink-soft)" }}>
                  Stock holds unlock at {new Date(dropStartsAt).toLocaleTimeString()}. Browsing remains live.
                </span>
              </div>
            )}

            {nearestFallback && (
              <div className="sf-alert-box sf-alert-neutral" role="region" aria-label="Nearest stocked dark stores">
                <div style={{ display: "flex", justifyContent: "space-between", alignItems: "center", gap: 10 }}>
                  <strong>Nearest dark stores stocking {nearestFallback.product.name}</strong>
                  <button
                    type="button"
                    className="sf-pill-btn"
                    style={{ height: 30, padding: "0 10px" }}
                    onClick={() => setNearestFallback(null)}
                  >
                    Close
                  </button>
                </div>
                {nearestFallback.loading ? (
                  <span style={{ fontSize: "0.84rem" }}>Searching nearby dark stores…</span>
                ) : nearestFallback.matches.length === 0 ? (
                  <span style={{ fontSize: "0.84rem", color: "var(--sf-muted)" }}>
                    No nearby dark stores currently hold available units for {nearestFallback.product.product_id}.
                  </span>
                ) : (
                  <div>
                    {nearestFallback.matches.map((m) => (
                      <div key={m.store.id} className="sf-nearest-row">
                        <div>
                          <strong style={{ fontSize: "0.88rem" }}>
                            {m.store.name} ({m.store.zone}, {m.store.city})
                          </strong>
                          <div className="num" style={{ fontSize: "0.78rem", color: "var(--sf-muted)" }}>
                            {m.distance_km.toFixed(2)} km away, {m.available_stock} available
                          </div>
                        </div>
                        <button
                          type="button"
                          className="sf-hold-mini"
                          onClick={() => {
                            setSelectedStoreId(m.store.id);
                            setNearestFallback(null);
                            setWaitingRoom(null);
                          }}
                        >
                          Switch to {m.store.id}
                        </button>
                      </div>
                    ))}
                  </div>
                )}
              </div>
            )}

            {loadingCatalog && products.length === 0 ? (
              <p>Loading dark store products…</p>
            ) : filteredProducts.length === 0 ? (
              <div className="sf-alert-box sf-alert-neutral">
                <p>No items match this filter at {selectedStoreId}.</p>
                <div>
                  <button
                    type="button"
                    className="sf-btn-outline"
                    style={{ height: 36, padding: "0 14px" }}
                    onClick={() => {
                      setCategoryFilter("all");
                      setSearchQuery("");
                    }}
                  >
                    Clear filters
                  </button>
                </div>
              </div>
            ) : viewMode === "slider" ? (
              <div className="sf-sku-slider-wrap">
                <button
                  type="button"
                  className="sf-slider-arrow prev"
                  aria-label="Scroll shelf left"
                  onClick={() => shelfTrackRef.current?.scrollBy({ left: -380, behavior: "smooth" })}
                >
                  ‹
                </button>

                <div className="sf-sku-slider-track" ref={shelfTrackRef}>
                  {filteredProducts.map((item, idx) => {
                    const isSoldOut = item.available_stock <= 0 || item.availability === "SOLD_OUT";
                    const heldLine =
                      activeHold?.storeId === item.store_id
                        ? activeHold.items.find((l) => l.product.product_id === item.product_id)
                        : undefined;
                    const isHeld = Boolean(heldLine);
                    const qty = selectedQty(item);
                    const maxAllowed = Math.max(1, Math.min(item.available_stock, 10));

                    return (
                      <article
                        key={item.product_id}
                        className={`sf-slider-card ${isHeld ? "held" : ""}`}
                      >
                        <div className="sf-slider-thumb-stage">
                          <ProductThumb item={item} size={136} priority={idx < 6} />

                          {(isHeld || isSoldOut || item.availability === "LOW_STOCK" || item.is_hot) && (
                            <span
                              className={`sf-slider-tag ${
                                isHeld
                                  ? "held"
                                  : isSoldOut
                                  ? "out"
                                  : item.availability === "LOW_STOCK"
                                  ? "low"
                                  : "drop"
                              }`}
                            >
                              {isHeld
                                ? `Held (${heldLine?.qty})`
                                : isSoldOut
                                ? "Sold out"
                                : item.availability === "LOW_STOCK"
                                ? "Low stock"
                                : "Drop"}
                            </span>
                          )}

                          {!isSoldOut && (
                            <button
                              type="button"
                              className={`sf-quick-add-btn ${isHeld ? "active" : ""}`}
                              aria-label={`Hold ${qty} of ${item.name}`}
                              disabled={dropRemainingMs > 0 || reservingProductId === item.product_id}
                              onClick={() => void handleReserve(item, qty)}
                            >
                              {reservingProductId === item.product_id ? "…" : isHeld ? "✓" : "+"}
                            </button>
                          )}
                        </div>

                        <h3 className="sf-slider-card-name">{item.name}</h3>
                        <p className="sf-slider-card-sub">
                          {item.unit} · <span className="num">{item.available_stock} left</span>
                        </p>

                        <div className="sf-slider-card-foot">
                          <span className="sf-sku-price num">{formatINR(item.price_paise)}</span>

                          {isSoldOut ? (
                            <button
                              type="button"
                              className="sf-pill-btn"
                              style={{ height: 30, padding: "0 10px", fontSize: "0.74rem" }}
                              onClick={() => void handleFindNearestStore(item)}
                            >
                              Nearest store
                            </button>
                          ) : (
                            <div className="sf-stepper" aria-label={`Quantity for ${item.name}`}>
                              <button
                                type="button"
                                className="sf-step-btn"
                                aria-label={`Decrease ${item.name} quantity`}
                                disabled={qty <= 1 || dropRemainingMs > 0}
                                onClick={() => adjustQty(item, -1)}
                              >
                                −
                              </button>
                              <span className="sf-step-val num">{qty}</span>
                              <button
                                type="button"
                                className="sf-step-btn"
                                aria-label={`Increase ${item.name} quantity`}
                                disabled={qty >= maxAllowed || dropRemainingMs > 0}
                                onClick={() => adjustQty(item, 1)}
                              >
                                +
                              </button>
                            </div>
                          )}
                        </div>
                      </article>
                    );
                  })}
                </div>

                <button
                  type="button"
                  className="sf-slider-arrow next"
                  aria-label="Scroll shelf right"
                  onClick={() => shelfTrackRef.current?.scrollBy({ left: 380, behavior: "smooth" })}
                >
                  ›
                </button>
              </div>
            ) : (
              <div className={`sf-sku-grid ${viewMode === "list" ? "list" : ""}`}>
                {filteredProducts.map((item, idx) => {
                  const isSoldOut = item.available_stock <= 0 || item.availability === "SOLD_OUT";
                  const heldLine =
                    activeHold?.storeId === item.store_id
                      ? activeHold.items.find((l) => l.product.product_id === item.product_id)
                      : undefined;
                  const isHeld = Boolean(heldLine);
                  const qty = selectedQty(item);
                  const maxAllowed = Math.max(1, Math.min(item.available_stock, 10));

                  return (
                    <article
                      key={item.product_id}
                      className={`sf-sku-card ${isHeld ? "held" : ""}`}
                    >
                      <div className="sf-sku-card-top">
                        <span className="sf-cat-badge">
                          <CategoryGlyph name={item.category} />
                          {item.category}
                        </span>
                        <span
                          className={`sf-stock-badge ${
                            isSoldOut
                              ? "out"
                              : item.availability === "LOW_STOCK"
                              ? "low"
                              : item.is_hot
                              ? "drop"
                              : "ok"
                          }`}
                        >
                          {isSoldOut
                            ? "Sold out"
                            : item.availability === "LOW_STOCK"
                            ? "Low stock"
                            : item.is_hot
                            ? "Festival drop"
                            : "Available"}
                        </span>
                      </div>

                      <div className="sf-sku-body">
                        <div className="sf-thumb-box">
                          <ProductThumb item={item} size={84} priority={idx < 4} />
                        </div>

                        <div className="sf-sku-meta">
                          <h3 className="sf-sku-name">{item.name}</h3>
                          <p className="sf-sku-unit">{item.unit}</p>

                          <div className="sf-sku-bottom">
                            <div className="sf-sku-price-col">
                              <span className="sf-sku-price num">{formatINR(item.price_paise)}</span>
                              <span className="sf-sku-stock-hint num">
                                {item.available_stock} left
                              </span>
                            </div>

                            {isSoldOut ? (
                              <button
                                type="button"
                                className="sf-pill-btn"
                                onClick={() => void handleFindNearestStore(item)}
                              >
                                Nearest store
                              </button>
                            ) : (
                              <div className="sf-qty-actions">
                                <div className="sf-stepper" aria-label={`Quantity for ${item.name}`}>
                                  <button
                                    type="button"
                                    className="sf-step-btn"
                                    aria-label={`Decrease ${item.name} quantity`}
                                    disabled={qty <= 1 || dropRemainingMs > 0}
                                    onClick={() => adjustQty(item, -1)}
                                  >
                                    −
                                  </button>
                                  <span className="sf-step-val num">{qty}</span>
                                  <button
                                    type="button"
                                    className="sf-step-btn"
                                    aria-label={`Increase ${item.name} quantity`}
                                    disabled={qty >= maxAllowed || dropRemainingMs > 0}
                                    onClick={() => adjustQty(item, 1)}
                                  >
                                    +
                                  </button>
                                </div>
                                <button
                                  type="button"
                                  className={`sf-hold-mini ${isHeld ? "active" : ""}`}
                                  disabled={dropRemainingMs > 0 || reservingProductId === item.product_id}
                                  onClick={() => void handleReserve(item, qty)}
                                >
                                  {dropRemainingMs > 0
                                    ? "Locked"
                                    : reservingProductId === item.product_id
                                    ? "Holding…"
                                    : isHeld
                                    ? `Held (${heldLine?.qty})`
                                    : `Hold ${qty}`}
                                </button>
                              </div>
                            )}
                          </div>
                        </div>
                      </div>
                    </article>
                  );
                })}
              </div>
            )}
          </section>

          {showRail && (
            <aside
              id="checkout-rail"
              className="sf-rail"
              ref={railRef}
              aria-label="Reservation and checkout panel"
            >
              <div className="sf-rail-head">
                <h2 className="sf-rail-head-title">
                  <svg width="17" height="17" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2" aria-hidden="true">
                    <circle cx="9" cy="20" r="1.5" />
                    <circle cx="18" cy="20" r="1.5" />
                    <path d="M2 3H5L7.6 15.2A2 2 0 0 0 9.6 16.8H18.4A2 2 0 0 0 20.4 15.2L22 7H6" />
                  </svg>
                  <span>Reservation &amp; checkout</span>
                </h2>
                <span className={`sf-rail-badge ${activeHold ? "holding" : ""}`}>
                  {checkoutPhase !== "idle"
                    ? "PROCESSING"
                    : activeHold
                    ? formatCountdown(ttlRemainingMs)
                    : activeOrder
                    ? activeOrder.status
                    : "Idle"}
                </span>
              </div>

              <div className="sf-rail-body">
                {waitingRoom && (
                  <div className="sf-alert-box sf-alert-amber" role="status" style={{ marginBottom: 0 }}>
                    <strong>Waiting room active (HTTP 429)</strong>
                    <p style={{ margin: 0, fontSize: "0.82rem" }}>
                      High demand for {waitingRoom.product.name} queued your hold cleanly.
                    </p>
                    <div className="sf-kv-row">
                      <span>Queue position</span>
                      <strong className="num">#{waitingRoom.ticket.queue_position || 1}</strong>
                    </div>
                    <div className="sf-kv-row">
                      <span>Queue depth</span>
                      <strong className="num">{waitingRoom.ticket.queue_depth}</strong>
                    </div>
                    <div className="sf-kv-row">
                      <span>Retry-After</span>
                      <strong className="num">{waitingRoom.countdownSec}s</strong>
                    </div>
                    <button
                      type="button"
                      className="sf-btn-yellow"
                      disabled={waitingRoom.countdownSec > 0}
                      onClick={() => void handleRefreshWaitingRoom()}
                    >
                      {waitingRoom.countdownSec > 0
                        ? `Retry in ${waitingRoom.countdownSec}s`
                        : "Re-enter reservation"}
                    </button>
                  </div>
                )}

                {checkoutPhase !== "idle" ? (
                  <div className="sf-checkout-progress" role="status" aria-live="polite">
                    <div
                      className={`sf-progress-row ${
                        checkoutPhase === "claiming" ? "active" : "done"
                      }`}
                    >
                      <span className="sf-progress-dot" aria-hidden="true">
                        {checkoutPhase === "claiming" ? "" : "✓"}
                      </span>
                      <span>Claiming atomic inventory hold</span>
                    </div>
                    <div
                      className={`sf-progress-row ${
                        checkoutPhase === "verifying" ? "active" : ""
                      }`}
                    >
                      <span className="sf-progress-dot" aria-hidden="true" />
                      <span>Verifying signed HMAC payment webhook</span>
                    </div>
                    <div className="sf-progress-row">
                      <span className="sf-progress-dot" aria-hidden="true" />
                      <span>Finalizing order &amp; ledger</span>
                    </div>
                  </div>
                ) : activeHold ? (
                  <>
                    <div className="sf-ttl-card">
                      <div className="sf-ttl-top">
                        <div style={{ minWidth: 0 }}>
                          <strong style={{ display: "block", fontSize: "0.86rem" }}>
                            Atomic hold active
                          </strong>
                          <div className="sf-ttl-id-row">
                            <span
                              className="sf-hold-id-chip num"
                              title={activeHold.reservation.reservation_id}
                            >
                              {activeHold.reservation.reservation_id.length > 18
                                ? `${activeHold.reservation.reservation_id.slice(0, 10)}…${activeHold.reservation.reservation_id.slice(-6)}`
                                : activeHold.reservation.reservation_id}
                            </span>
                            <button
                              type="button"
                              className="sf-copy-mini"
                              onClick={() => {
                                if (typeof navigator !== "undefined" && navigator.clipboard) {
                                  void navigator.clipboard.writeText(
                                    activeHold.reservation.reservation_id
                                  );
                                  setCopiedHoldId(true);
                                  window.setTimeout(() => setCopiedHoldId(false), 1500);
                                }
                              }}
                            >
                              {copiedHoldId ? "Copied" : "Copy ID"}
                            </button>
                          </div>
                        </div>
                        <span className="sf-ttl-timer num">{formatCountdown(ttlRemainingMs)}</span>
                      </div>

                      <div className="sf-ttl-progress-track" aria-hidden="true">
                        <div
                          className="sf-ttl-progress-fill"
                          style={{
                            width: `${Math.max(4, Math.min(100, (ttlRemainingMs / HOLD_TTL_TOTAL_MS) * 100))}%`,
                          }}
                        />
                      </div>
                    </div>

                    <div className="sf-hold-basket-list">
                      {activeHold.items.map((line) => (
                        <div key={line.product.product_id} className="sf-hold-item-preview">
                          <div className="sf-hold-thumb">
                            <ProductThumb item={line.product} size={44} priority />
                          </div>
                          <div style={{ flex: "1 1 auto", minWidth: 0 }}>
                            <strong
                              style={{
                                display: "block",
                                fontSize: "0.86rem",
                                whiteSpace: "nowrap",
                                overflow: "hidden",
                                textOverflow: "ellipsis",
                              }}
                            >
                              {line.product.name}
                            </strong>
                            <span className="num" style={{ fontSize: "0.75rem", color: "var(--sf-muted)" }}>
                              {line.product.unit} × {line.qty}
                            </span>
                          </div>
                          <strong className="num" style={{ fontSize: "0.9rem", flexShrink: 0 }}>
                            {formatINR(line.product.price_paise * line.qty)}
                          </strong>
                          <button
                            type="button"
                            className="sf-remove-line-btn"
                            aria-label={`Remove ${line.product.name} from reservation`}
                            disabled={reservingProductId === line.product.product_id}
                            onClick={() => void handleRemoveHoldItem(line.product.product_id)}
                          >
                            ×
                          </button>
                        </div>
                      ))}
                    </div>

                    <div>
                      <div className="sf-kv-row">
                        <span>Reserved items</span>
                        <span className="num">
                          {activeHold.items.length} SKU(s) · {holdStats.totalUnits} unit(s)
                        </span>
                      </div>
                      <div className="sf-kv-row">
                        <span>Dark store lock</span>
                        <span className="num">{activeHold.storeId}</span>
                      </div>
                      <div className="sf-kv-row">
                        <span>Server total</span>
                        <strong className="num">
                          {formatINR(holdStats.totalPaise)}
                        </strong>
                      </div>
                    </div>

                    <div>
                      <span
                        style={{
                          display: "block",
                          fontSize: "0.76rem",
                          fontWeight: 600,
                          color: "var(--sf-muted)",
                          marginBottom: 8,
                        }}
                      >
                        Payment webhook behavior
                      </span>
                      <div className="sf-pay-modes" role="radiogroup" aria-label="Mock payment webhook behavior">
                        <button
                          type="button"
                          role="radio"
                          aria-checked={paymentMode === "auto_succeed"}
                          className={`sf-pay-mode-btn ${paymentMode === "auto_succeed" ? "active" : ""}`}
                          onClick={() => setPaymentMode("auto_succeed")}
                        >
                          <span>✓ Succeed webhook</span>
                          <span className="sf-pay-mode-sub">HMAC-SHA256 confirm</span>
                        </button>
                        <button
                          type="button"
                          role="radio"
                          aria-checked={paymentMode === "auto_fail"}
                          className={`sf-pay-mode-btn ${paymentMode === "auto_fail" ? "active" : ""}`}
                          onClick={() => setPaymentMode("auto_fail")}
                        >
                          <span>↺ Fail webhook</span>
                          <span className="sf-pay-mode-sub">Test saga release</span>
                        </button>
                      </div>
                    </div>

                    <div style={{ display: "flex", flexDirection: "column", gap: 8 }}>
                      <button
                        type="button"
                        className="sf-btn-yellow"
                        style={{ width: "100%", height: 42 }}
                        disabled={checkoutBusy}
                        onClick={() => void handleCheckout()}
                      >
                        {checkoutBusy ? "Running checkout saga…" : "Pay and confirm →"}
                      </button>
                      <button
                        type="button"
                        className="sf-btn-outline"
                        style={{ width: "100%", height: 36, fontSize: "0.82rem" }}
                        onClick={() => void handleReleaseHold()}
                      >
                        Release hold early
                      </button>
                    </div>
                  </>
                ) : !activeOrder ? (
                  <div className="sf-empty-rail">
                    <svg
                      width="18"
                      height="18"
                      viewBox="0 0 24 24"
                      fill="none"
                      stroke="currentColor"
                      strokeWidth="1.8"
                      style={{ flexShrink: 0, marginTop: 2 }}
                      aria-hidden="true"
                    >
                      <circle cx="12" cy="12" r="9" />
                      <path d="M12 7V12L15 14" />
                    </svg>
                    <p style={{ margin: 0 }}>
                      Click + on any available SKU to lock stock for five minutes inside inventory_db before paying.
                    </p>
                  </div>
                ) : null}

                {activeOrder && checkoutPhase === "idle" && (
                  <div>
                    <div
                      className={`sf-order-status-card ${
                        activeOrder.status === "CONFIRMED"
                          ? "confirmed"
                          : activeOrder.status === "CANCELLED"
                          ? "cancelled"
                          : "pending"
                      }`}
                    >
                      <span className="sf-status-emblem" aria-hidden="true">
                        {activeOrder.status === "CONFIRMED"
                          ? "✓"
                          : activeOrder.status === "CANCELLED"
                          ? "✕"
                          : ""}
                      </span>
                      <div style={{ minWidth: 0 }}>
                        <strong style={{ display: "block", fontSize: "0.92rem" }}>
                          {activeOrder.status === "CONFIRMED"
                            ? "Payment verified · Order confirmed"
                            : activeOrder.status === "CANCELLED"
                            ? "Payment declined · Hold released"
                            : "Awaiting signed payment webhook"}
                        </strong>
                        <span style={{ fontSize: "0.76rem", color: "var(--sf-ink-soft)" }}>
                          {activeOrder.status === "CONFIRMED"
                            ? "Inventory committed inside PostgreSQL"
                            : activeOrder.status === "CANCELLED"
                            ? "Reserved units returned cleanly"
                            : "Polling saga state automatically"}
                        </span>
                      </div>
                    </div>

                    {orderSyncState === "reconnecting" && (
                      <div className="sf-reconnect-pill" role="status">
                        <span>Reconnecting to check order status…</span>
                      </div>
                    )}

                    <div className="sf-kv-row">
                      <span>Order ID</span>
                      <strong className="num" style={{ fontSize: "0.78rem" }}>{activeOrder.id}</strong>
                    </div>
                    <div className="sf-kv-row">
                      <span>Saga status</span>
                      <strong>{activeOrder.status}</strong>
                    </div>
                    {(activeOrder.items || []).length > 0 && (
                      <div className="sf-order-lines-mini">
                        {(activeOrder.items || []).map((it) => {
                          const prod = products.find((p) => p.product_id === it.product_id);
                          return (
                            <div key={it.product_id} className="sf-kv-row">
                              <span>
                                {prod ? prod.name : it.product_id} × {it.quantity}
                              </span>
                              <span className="num">{formatINR(it.unit_price_paise * it.quantity)}</span>
                            </div>
                          );
                        })}
                      </div>
                    )}
                    <div className="sf-kv-row">
                      <span>Verified total</span>
                      <strong className="num">{formatINR(activeOrder.total_amount_paise)}</strong>
                    </div>
                    {activeOrder.failure_reason && (
                      <div className="sf-kv-row">
                        <span>Compensation reason</span>
                        <span>{activeOrder.failure_reason}</span>
                      </div>
                    )}
                    {browserNotifPermission === "default" && (
                      <button
                        type="button"
                        className="sf-pill-btn"
                        style={{ width: "100%", height: 32, justifyContent: "center", marginTop: 8, fontSize: "0.76rem" }}
                        onClick={() => void handleRequestBrowserAlerts()}
                      >
                        Enable desktop/mobile order pop-up alerts
                      </button>
                    )}

                    <h3 style={{ fontSize: "0.84rem", margin: "14px 0 8px", fontWeight: 700 }}>
                      Dark-store dispatch ticket
                    </h3>
                    <table className="sf-saga-table">
                      <thead>
                        <tr>
                          <th>Step</th>
                          <th>State</th>
                        </tr>
                      </thead>
                      <tbody>
                        {(activeOrder.saga_steps || []).map((st, idx) => (
                          <tr key={st.id} style={{ animationDelay: `${idx * 65}ms` }}>
                            <td>{st.step_name}</td>
                            <td>{st.status}</td>
                          </tr>
                        ))}
                      </tbody>
                    </table>

                    {(activeOrder.status === "CONFIRMED" || activeOrder.status === "CANCELLED") && (
                      <button
                        type="button"
                        className="sf-btn-outline"
                        style={{ width: "100%", height: 36, marginTop: 12, fontSize: "0.8rem" }}
                        onClick={() => setActiveOrder(null)}
                      >
                        Start a new reservation
                      </button>
                    )}

                    <p className="sf-demo-note" style={{ marginTop: 12 }}>
                      Driver and rider tracking are simulated for demo transparency; inventory lock,
                      payment HMAC webhook, and order state steps above are real backend writes.
                    </p>
                  </div>
                )}
              </div>
            </aside>
          )}
        </div>
      </main>

      {(activeHold || activeOrder) && (
        <div className="sf-mobile-bar">
          <button
            type="button"
            style={{
              background: "transparent",
              border: 0,
              padding: 0,
              color: "inherit",
              textAlign: "left",
              cursor: "pointer",
              minWidth: 0,
              flex: "1 1 auto",
            }}
            onClick={openAndFocusCheckout}
          >
            {activeHold ? (
              <>
                <strong className="num" style={{ display: "block" }}>
                  Hold {formatCountdown(ttlRemainingMs)} · Details ▾
                </strong>
                <span
                  style={{
                    display: "block",
                    fontSize: "0.78rem",
                    color: "#d1d5db",
                    overflow: "hidden",
                    textOverflow: "ellipsis",
                    whiteSpace: "nowrap",
                  }}
                >
                  {activeHold.items.length === 1
                    ? `${activeHold.items[0].product.name} × ${activeHold.items[0].qty}`
                    : `${activeHold.items[0].product.name} + ${activeHold.items.length - 1} more · ${formatINR(holdStats.totalPaise)}`}
                </span>
              </>
            ) : (
              <>
                <strong style={{ display: "block" }}>{activeOrder?.status}</strong>
                <span className="num" style={{ fontSize: "0.78rem", color: "#d1d5db" }}>
                  {activeOrder?.id}
                </span>
              </>
            )}
          </button>
          {activeHold ? (
            <button
              type="button"
              className="sf-btn-yellow"
              style={{ height: 38, padding: "0 16px", flexShrink: 0 }}
              disabled={checkoutBusy}
              onClick={() => void handleCheckout()}
            >
              {checkoutBusy ? "Paying…" : "Pay and confirm"}
            </button>
          ) : (
            <button
              type="button"
              className="sf-btn-yellow"
              style={{ height: 38, padding: "0 16px", flexShrink: 0 }}
              onClick={openAndFocusCheckout}
            >
              View dispatch ticket
            </button>
          )}
        </div>
      )}

      {activeToast && (
        <aside className="sf-toast-card" role="status" aria-live="polite">
          <span
            className={`sf-status-emblem ${activeToast.status === "CONFIRMED" ? "ok" : "warn"}`}
            aria-hidden="true"
          >
            {activeToast.status === "CONFIRMED" ? "✓" : "!"}
          </span>
          <div style={{ minWidth: 0, flex: "1 1 auto" }}>
            <strong style={{ display: "block", fontSize: "0.86rem" }}>{activeToast.title}</strong>
            <p style={{ margin: "2px 0 8px", fontSize: "0.78rem", color: "var(--sf-muted)" }}>
              {activeToast.body}
            </p>
            <div style={{ display: "flex", gap: 8 }}>
              <button
                type="button"
                className="sf-btn-dark"
                style={{ height: 28, padding: "0 10px", fontSize: "0.74rem" }}
                onClick={() => {
                  const found = orderHistory.find((o) => o.id === activeToast.orderId);
                  if (found) {
                    setActiveOrder(found);
                  }
                  setCheckoutOpen(true);
                  setActiveToast(null);
                }}
              >
                Track dispatch
              </button>
              <button
                type="button"
                className="sf-pill-btn"
                style={{ height: 28, padding: "0 10px", fontSize: "0.74rem" }}
                onClick={() => setActiveToast(null)}
              >
                Dismiss
              </button>
            </div>
          </div>
        </aside>
      )}

      {ordersDrawerOpen && (
        <div
          className="sf-drawer-backdrop"
          role="presentation"
          onClick={(e) => {
            if (e.target === e.currentTarget) {
              setOrdersDrawerOpen(false);
            }
          }}
        >
          <aside className="sf-drawer-panel" role="dialog" aria-modal="true" aria-label="My Orders history">
            <div className="sf-drawer-head">
              <div>
                <h2 style={{ margin: 0, fontSize: "1.08rem", fontWeight: 800 }}>My Orders</h2>
                <span style={{ fontSize: "0.78rem", color: "var(--sf-muted)" }}>
                  Live session history synced from order_db
                </span>
              </div>
              <div style={{ display: "flex", gap: 8, alignItems: "center" }}>
                <button
                  type="button"
                  className="sf-pill-btn"
                  style={{ height: 32, padding: "0 12px", fontSize: "0.78rem" }}
                  disabled={ordersLoading || !session?.token}
                  onClick={() => {
                    if (session?.token) {
                      void refreshOrderHistory(session.token);
                    }
                  }}
                >
                  {ordersLoading ? "Syncing…" : "↻ Refresh"}
                </button>
                <button
                  type="button"
                  className="sf-pill-btn"
                  aria-label="Close orders drawer"
                  style={{ height: 32, width: 32, padding: 0, justifyContent: "center" }}
                  onClick={() => setOrdersDrawerOpen(false)}
                >
                  ✕
                </button>
              </div>
            </div>

            <div className="sf-drawer-body">
              {orderHistory.length === 0 ? (
                <div className="sf-empty-rail" style={{ marginTop: 12 }}>
                  <p style={{ margin: 0 }}>
                    No orders placed in this shopper session yet. Reserve items on the shelf and complete checkout to track live saga orders here.
                  </p>
                </div>
              ) : (
                orderHistory.map((ord) => {
                  const statusClass =
                    ord.status === "CONFIRMED"
                      ? "ok"
                      : ord.status === "CANCELLED"
                      ? "warn"
                      : "pending";
                  return (
                    <article key={ord.id} className="sf-order-history-card">
                      <div className="sf-order-history-top">
                        <div>
                          <strong className="num" style={{ fontSize: "0.82rem", display: "block" }}>
                            {ord.id}
                          </strong>
                          <span className="num" style={{ fontSize: "0.74rem", color: "var(--sf-muted)" }}>
                            {ord.store_id} · {new Date(ord.created_at).toLocaleTimeString()}
                          </span>
                        </div>
                        <span className={`sf-order-pill ${statusClass}`}>{ord.status}</span>
                      </div>

                      {(ord.items || []).length > 0 && (
                        <ul className="sf-order-history-items">
                          {(ord.items || []).map((it) => {
                            const matched = products.find((p) => p.product_id === it.product_id);
                            return (
                              <li key={`${ord.id}-${it.product_id}`}>
                                <span>
                                  {matched ? matched.name : it.product_id} × {it.quantity}
                                </span>
                                <span className="num">
                                  {formatINR(it.unit_price_paise * it.quantity)}
                                </span>
                              </li>
                            );
                          })}
                        </ul>
                      )}

                      <div className="sf-order-history-foot">
                        <strong className="num" style={{ fontSize: "0.94rem" }}>
                          Total {formatINR(ord.total_amount_paise)}
                        </strong>
                        <button
                          type="button"
                          className="sf-btn-dark"
                          style={{ height: 32, padding: "0 12px", fontSize: "0.76rem" }}
                          onClick={() => {
                            setActiveOrder(ord);
                            setCheckoutOpen(true);
                            setOrdersDrawerOpen(false);
                            window.setTimeout(() => {
                              railRef.current?.scrollIntoView({ behavior: "smooth", block: "nearest" });
                            }, 60);
                          }}
                        >
                          Inspect dispatch
                        </button>
                      </div>
                    </article>
                  );
                })
              )}
            </div>
          </aside>
        </div>
      )}

      <footer className="sf-footer">
        <div className="sf-container sf-footer-inner">
          <span>Blinkut Quick-Commerce Platform</span>
          <span>500 regional dark stores synced over Redpanda outbox and Redis CQRS</span>
        </div>
      </footer>
    </div>
  );
}
