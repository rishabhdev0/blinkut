import type {
  AuthSession,
  BurstSimulationRequest,
  BurstSimulationResult,
  DemoCredentials,
  DLQInjectResult,
  IncidentReport,
  InventoryRow,
  NearestStoreMatch,
  NotificationFeed,
  OpsOverview,
  Order,
  ReconciliationReport,
  ReplayResult,
  Reservation,
  ReservationItem,
  RestockSuggestion,
  Store,
  StoreCatalogResult,
  StoreProduct,
  WaitingRoomTicket,
} from "./types";

const DEFAULT_TIMEOUT_MS = 8000;

export class ApiError extends Error {
  status: number;
  code: string;
  retryAfterSeconds?: number;
  waitingRoom?: WaitingRoomTicket;

  constructor(
    status: number,
    code: string,
    message: string,
    retryAfterSeconds?: number,
    waitingRoom?: WaitingRoomTicket
  ) {
    super(message);
    this.status = status;
    this.code = code;
    this.retryAfterSeconds = retryAfterSeconds;
    this.waitingRoom = waitingRoom;
  }
}

export function createIdempotencyKey(prefix: string): string {
  if (typeof crypto !== "undefined" && typeof crypto.randomUUID === "function") {
    return `${prefix}-${crypto.randomUUID()}`;
  }
  return `${prefix}-${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 10)}`;
}

async function fetchWithTimeout(
  input: RequestInfo | URL,
  init: RequestInit = {},
  timeoutMs = DEFAULT_TIMEOUT_MS
): Promise<Response> {
  const controller = new AbortController();
  const timer = globalThis.setTimeout(() => controller.abort(), timeoutMs);
  try {
    return await fetch(input, { ...init, signal: controller.signal });
  } catch (err) {
    if (err instanceof DOMException && err.name === "AbortError") {
      throw new ApiError(
        408,
        "REQUEST_TIMEOUT",
        "Request timed out on a slow network — tap to retry safely."
      );
    }
    throw new ApiError(
      0,
      "NETWORK_OFFLINE",
      "Connection dropped — waiting to reconnect."
    );
  } finally {
    globalThis.clearTimeout(timer);
  }
}

async function parseError(res: Response): Promise<ApiError> {
  const retryHeader = Number(res.headers.get("Retry-After") || "0");
  let code = `HTTP_${res.status}`;
  let message = res.statusText || "Request failed";
  let retryAfter = retryHeader > 0 ? retryHeader : undefined;
  let waitingRoom: WaitingRoomTicket | undefined;

  try {
    const data = await res.json();
    if (typeof data.code === "string") code = data.code;
    if (typeof data.message === "string") message = data.message;
    if (typeof data.retry_after_seconds === "number") {
      retryAfter = data.retry_after_seconds;
    }
    if (data.code === "WAITING_ROOM_ACTIVE") {
      waitingRoom = {
        admitted: false,
        active_inflight: Number(data.active_inflight || 0),
        queue_position: Number(data.queue_position || 1),
        queue_depth: Number(data.queue_depth || 1),
        retry_after_seconds: retryAfter || 1,
      };
    }
  } catch {
    // Non-JSON response body
  }

  return new ApiError(res.status, code, message, retryAfter, waitingRoom);
}

export async function createGuestSession(name = "Aarav"): Promise<AuthSession> {
  const res = await fetchWithTimeout("/api/auth/guest", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ name }),
  });
  if (!res.ok) throw await parseError(res);
  return res.json();
}

export async function fetchStores(limit = 50): Promise<Store[]> {
  const res = await fetchWithTimeout(`/api/stores?limit=${limit}`, { cache: "no-store" });
  if (!res.ok) throw await parseError(res);
  const data = await res.json();
  return Array.isArray(data.stores) ? data.stores : [];
}

export async function fetchStoreCatalog(storeId: string): Promise<StoreCatalogResult> {
  const res = await fetchWithTimeout(
    `/api/stores/${encodeURIComponent(storeId)}/products?limit=100`,
    { cache: "no-store" }
  );
  if (!res.ok) throw await parseError(res);
  const data = await res.json();
  return {
    store_id: typeof data.store_id === "string" ? data.store_id : storeId,
    products: Array.isArray(data.products) ? data.products : [],
    drop_starts_at: typeof data.drop_starts_at === "string" ? data.drop_starts_at : undefined,
  };
}

export async function fetchStoreProducts(storeId: string): Promise<StoreProduct[]> {
  const res = await fetchStoreCatalog(storeId);
  return res.products;
}

export async function fetchNearestAvailableStores(
  storeId: string,
  productId: string,
  qty = 1
): Promise<NearestStoreMatch[]> {
  const params = new URLSearchParams({
    store_id: storeId,
    product_id: productId,
    qty: String(Math.max(1, Math.floor(qty))),
    limit: "5",
  });
  const res = await fetchWithTimeout(`/api/stores/nearest-available?${params.toString()}`, {
    cache: "no-store",
  });
  if (!res.ok) throw await parseError(res);
  const data = await res.json();
  return Array.isArray(data.matches) ? data.matches : [];
}

export async function reserveStock(
  token: string,
  storeId: string,
  productId: string,
  qty = 1,
  idempotencyKey = ""
): Promise<Reservation> {
  return reserveBasket(token, storeId, [{ product_id: productId, qty }], idempotencyKey);
}

export async function reserveBasket(
  token: string,
  storeId: string,
  items: ReservationItem[],
  idempotencyKey = ""
): Promise<Reservation> {
  const headers: Record<string, string> = {
    "Content-Type": "application/json",
    Authorization: `Bearer ${token}`,
  };
  if (idempotencyKey.trim()) {
    headers["Idempotency-Key"] = idempotencyKey.trim();
  }
  const primary = items[0];
  const bodyPayload =
    items.length === 1 && primary
      ? { store_id: storeId, product_id: primary.product_id, qty: primary.qty }
      : { store_id: storeId, items };

  const res = await fetchWithTimeout("/api/cart/reserve", {
    method: "POST",
    headers,
    body: JSON.stringify(bodyPayload),
  });
  if (!res.ok) throw await parseError(res);
  return res.json();
}

export async function fetchReservation(
  token: string,
  reservationId: string
): Promise<Reservation> {
  const res = await fetchWithTimeout(
    `/api/cart/reservations/${encodeURIComponent(reservationId)}`,
    {
      headers: { Authorization: `Bearer ${token}` },
      cache: "no-store",
    }
  );
  if (!res.ok) throw await parseError(res);
  return res.json();
}

export async function releaseReservation(token: string, reservationId: string): Promise<void> {
  const res = await fetchWithTimeout(
    `/api/cart/reservations/${encodeURIComponent(reservationId)}`,
    {
      method: "DELETE",
      headers: { Authorization: `Bearer ${token}` },
    }
  );
  if (!res.ok && res.status !== 409 && res.status !== 404) {
    throw await parseError(res);
  }
}

export async function fetchWaitingRoomStatus(
  token: string,
  storeId: string,
  productId: string
): Promise<WaitingRoomTicket> {
  const params = new URLSearchParams({ store_id: storeId, product_id: productId });
  const res = await fetchWithTimeout(`/api/cart/waiting-room?${params.toString()}`, {
    headers: { Authorization: `Bearer ${token}` },
    cache: "no-store",
  });
  if (!res.ok) throw await parseError(res);
  return res.json();
}

export async function startCheckout(
  token: string,
  reservationId: string,
  idempotencyKey: string,
  mockPaymentMode: "auto_succeed" | "auto_fail"
): Promise<Order> {
  const res = await fetchWithTimeout("/api/checkout", {
    method: "POST",
    headers: {
      "Content-Type": "application/json",
      Authorization: `Bearer ${token}`,
      "Idempotency-Key": idempotencyKey,
    },
    body: JSON.stringify({
      reservation_id: reservationId,
      mock_payment_mode: mockPaymentMode,
    }),
  });
  if (!res.ok) throw await parseError(res);
  return res.json();
}

export async function fetchOrder(token: string, orderId: string): Promise<Order> {
  const res = await fetchWithTimeout(`/api/orders/${encodeURIComponent(orderId)}`, {
    headers: { Authorization: `Bearer ${token}` },
    cache: "no-store",
  });
  if (!res.ok) throw await parseError(res);
  return res.json();
}

export async function fetchOrders(token: string, limit = 20): Promise<Order[]> {
  const params = new URLSearchParams({ limit: String(limit) });
  const res = await fetchWithTimeout(`/api/orders?${params.toString()}`, {
    headers: { Authorization: `Bearer ${token}` },
    cache: "no-store",
  });
  if (!res.ok) throw await parseError(res);
  const data = await res.json();
  return Array.isArray(data.orders) ? data.orders : [];
}

export async function fetchDemoCredentials(): Promise<DemoCredentials> {
  const res = await fetchWithTimeout("/api/auth/demo-credentials", {
    method: "GET",
    cache: "no-store",
  });
  if (!res.ok) throw await parseError(res);
  return res.json();
}

export async function loginAccount(email: string, password: string): Promise<AuthSession> {
  const res = await fetchWithTimeout("/api/auth/login", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ email, password }),
  });
  if (!res.ok) throw await parseError(res);
  return res.json();
}

export async function fetchOpsOverview(token: string): Promise<OpsOverview> {
  const res = await fetchWithTimeout("/api/admin/ops/overview", {
    headers: { Authorization: `Bearer ${token}` },
    cache: "no-store",
  });
  if (!res.ok) throw await parseError(res);
  return res.json();
}

export async function runOpsReconcile(token: string): Promise<ReconciliationReport> {
  const res = await fetchWithTimeout("/api/admin/ops/reconcile", {
    method: "POST",
    headers: { Authorization: `Bearer ${token}` },
  });
  if (!res.ok) throw await parseError(res);
  return res.json();
}

export async function fetchAdminStoreInventory(
  token: string,
  storeId: string
): Promise<InventoryRow[]> {
  const res = await fetchWithTimeout(
    `/api/admin/ops/inventory?store_id=${encodeURIComponent(storeId)}&limit=50`,
    {
      headers: { Authorization: `Bearer ${token}` },
      cache: "no-store",
    }
  );
  if (!res.ok) throw await parseError(res);
  const data = await res.json();
  return Array.isArray(data.items) ? data.items : [];
}

export async function restockInventory(
  token: string,
  storeId: string,
  productId: string,
  qty: number
): Promise<InventoryRow> {
  const res = await fetchWithTimeout("/api/admin/inventory/restock", {
    method: "POST",
    headers: {
      "Content-Type": "application/json",
      Authorization: `Bearer ${token}`,
    },
    body: JSON.stringify({ store_id: storeId, product_id: productId, qty }),
  });
  if (!res.ok) throw await parseError(res);
  return res.json();
}

export async function replayDLQ(
  token: string,
  topic: string,
  options: { eventId?: string; limit?: number; dryRun?: boolean } = {}
): Promise<ReplayResult> {
  const res = await fetchWithTimeout("/api/admin/ops/dlq/replay", {
    method: "POST",
    headers: {
      "Content-Type": "application/json",
      Authorization: `Bearer ${token}`,
    },
    body: JSON.stringify({
      topic,
      event_id: options.eventId || "",
      limit: options.limit ?? 100,
      dry_run: Boolean(options.dryRun),
    }),
  });
  if (!res.ok) throw await parseError(res);
  return res.json();
}

export async function fetchRestockSuggestions(
  token: string,
  storeId = "",
  windowMinutes = 60,
  limit = 20
): Promise<{ window_minutes: number; suggestions: RestockSuggestion[] }> {
  const params = new URLSearchParams({
    window_minutes: String(windowMinutes),
    limit: String(limit),
  });
  if (storeId.trim()) {
    params.set("store_id", storeId.trim());
  }
  const res = await fetchWithTimeout(`/api/admin/ops/restock-suggestions?${params.toString()}`, {
    headers: { Authorization: `Bearer ${token}` },
    cache: "no-store",
  });
  if (!res.ok) throw await parseError(res);
  const data = await res.json();
  return {
    window_minutes: Number(data.window_minutes || windowMinutes),
    suggestions: Array.isArray(data.suggestions) ? data.suggestions : [],
  };
}

export async function analyzeOpsIncident(
  token: string,
  question: string,
  window = "15m"
): Promise<IncidentReport> {
  const res = await fetchWithTimeout("/api/admin/ops/analyze", {
    method: "POST",
    headers: {
      "Content-Type": "application/json",
      Authorization: `Bearer ${token}`,
    },
    body: JSON.stringify({ question, window }),
  });
  if (!res.ok) throw await parseError(res);
  return res.json();
}

export async function fetchOpsNotifications(
  token: string,
  options: { channel?: string; status?: string; limit?: number } = {}
): Promise<NotificationFeed> {
  const params = new URLSearchParams({ limit: String(options.limit ?? 25) });
  if (options.channel) params.set("channel", options.channel);
  if (options.status) params.set("status", options.status);
  const res = await fetchWithTimeout(`/api/admin/ops/notifications?${params.toString()}`, {
    headers: { Authorization: `Bearer ${token}` },
    cache: "no-store",
  });
  if (!res.ok) throw await parseError(res);
  const data = await res.json();
  return {
    summary: data.summary,
    jobs: Array.isArray(data.jobs) ? data.jobs : [],
  };
}

export async function runFlashDropBurst(
  token: string,
  payload: BurstSimulationRequest
): Promise<BurstSimulationResult> {
  const res = await fetchWithTimeout(
    "/api/admin/ops/simulate/burst",
    {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        Authorization: `Bearer ${token}`,
      },
      body: JSON.stringify(payload),
    },
    20000
  );
  if (!res.ok) throw await parseError(res);
  return res.json();
}

export async function injectDLQPoison(
  token: string,
  storeId = "store_sim",
  eventType = "OrderConfirmed"
): Promise<DLQInjectResult> {
  const res = await fetchWithTimeout("/api/admin/ops/simulate/dlq", {
    method: "POST",
    headers: {
      "Content-Type": "application/json",
      Authorization: `Bearer ${token}`,
    },
    body: JSON.stringify({ store_id: storeId, event_type: eventType }),
  });
  if (!res.ok) throw await parseError(res);
  return res.json();
}
