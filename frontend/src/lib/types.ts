export interface Store {
  id: string;
  name: string;
  city: string;
  zone: string;
  lat: number;
  lng: number;
  active: boolean;
}

export interface StoreProduct {
  store_id: string;
  product_id: string;
  name: string;
  category: string;
  unit: string;
  price_paise: number;
  price: number;
  is_hot: boolean;
  image_url?: string;
  available_stock: number;
  availability: "IN_STOCK" | "LOW_STOCK" | "SOLD_OUT";
  stock_version: number;
  updated_at: string;
}

export interface AuthSession {
  user: {
    id: string;
    email: string;
    name: string;
    role: string;
  };
  token: string;
}

export interface ReservationItem {
  product_id: string;
  qty: number;
}

export interface Reservation {
  reservation_id: string;
  status: string;
  expires_at: string;
  store_id?: string;
  product_id?: string;
  qty?: number;
  items?: ReservationItem[];
  order_id?: string;
}

export interface WaitingRoomTicket {
  admitted: boolean;
  lease_id?: string;
  active_inflight: number;
  queue_position?: number;
  queue_depth: number;
  retry_after_seconds?: number;
}

export interface OrderItem {
  product_id: string;
  quantity: number;
  unit_price_paise: number;
}

export interface SagaStep {
  id: string;
  order_id: string;
  step_name: string;
  status: string;
  detail?: string;
  created_at: string;
}

export interface Order {
  id: string;
  user_id: string;
  store_id: string;
  reservation_id: string;
  status: string;
  total_amount_paise: number;
  failure_reason?: string;
  items?: OrderItem[];
  saga_steps?: SagaStep[];
  created_at: string;
  updated_at: string;
}

export function formatINR(paise: number): string {
  const rupees = paise / 100;
  return new Intl.NumberFormat("en-IN", {
    style: "currency",
    currency: "INR",
    minimumFractionDigits: paise % 100 === 0 ? 0 : 2,
    maximumFractionDigits: 2,
  }).format(rupees);
}

export function formatCountdown(remainingMs: number): string {
  const totalSec = Math.max(0, Math.floor(remainingMs / 1000));
  const mins = Math.floor(totalSec / 60);
  const secs = totalSec % 60;
  return `${String(mins).padStart(2, "0")}:${String(secs).padStart(2, "0")}`;
}

export interface DriftFinding {
  store_id: string;
  product_id: string;
  kind: string;
  expected: number;
  actual: number;
}

export interface ReconciliationReport {
  total_inventory_rows: number;
  invariant_violations: number;
  reservation_drifts: number;
  sold_order_drifts: number;
  catalog_lagging_rows: number;
  findings?: DriftFinding[];
}

export interface OutboxBacklog {
  source: string;
  pending_count: number;
  oldest_age_seconds: number;
  max_attempts: number;
}

export interface FailedSaga {
  order_id: string;
  user_id: string;
  store_id: string;
  status: string;
  failure_reason?: string;
  total_amount_paise: number;
  updated_at: string;
}

export interface NotificationSummary {
  pending_count: number;
  retrying_count: number;
  delivered_count: number;
  dead_letter_count: number;
}

export interface NotificationJob {
  id: string;
  order_id: string;
  user_id: string;
  channel: "email" | "push" | "sms" | string;
  dedup_key: string;
  status: "PENDING" | "RETRYING" | "DELIVERED" | "DEAD_LETTERED" | string;
  attempts: number;
  max_attempts: number;
  last_provider?: string;
  subject?: string;
  body?: string;
  last_error?: string;
  updated_at: string;
}

export interface NotificationFeed {
  summary: NotificationSummary;
  jobs: NotificationJob[];
}

export interface DLQEnvelope {
  original_event_id: string;
  original_topic: string;
  partition_key?: string;
  consumer: string;
  attempts: number;
  error_code: string;
  error_message?: string;
  failed_at: string;
  original_payload: unknown;
}

export interface DLQRecord {
  topic: string;
  partition: number;
  offset: number;
  envelope: DLQEnvelope;
}

export interface DLQTopicSummary {
  topic: string;
  pending_count: number;
  total_messages: number;
  records?: DLQRecord[];
}

export interface InventoryRow {
  store_id: string;
  product_id: string;
  total_stock: number;
  available_stock: number;
  reserved_stock: number;
  sold_stock: number;
  version: number;
  updated_at: string;
}

export interface OpsOverview {
  checked_at: string;
  reconciliation: ReconciliationReport;
  outbox: OutboxBacklog[];
  recent_failed_sagas: FailedSaga[];
  notifications: NotificationSummary;
  recent_notifications?: NotificationJob[];
  dlq: DLQTopicSummary[];
}

export interface BurstSimulationRequest {
  store_id: string;
  product_id: string;
  stock: number;
  requests: number;
  concurrency: number;
  qty_per_request: number;
  release_after: boolean;
}

export interface BurstSimulationResult {
  store_id: string;
  product_id: string;
  seeded_stock: number;
  requests_sent: number;
  concurrency: number;
  qty_per_request: number;
  reserved_201: number;
  conflicts_409: number;
  rate_limited_429: number;
  errors_5xx: number;
  other_errors: number;
  reserved_units: number;
  oversell_units: number;
  conservation_ok: boolean;
  released_after: boolean;
  duration_ms: number;
  p50_latency_ms: number;
  p95_latency_ms: number;
  inventory_before?: InventoryRow;
  inventory_after?: InventoryRow;
  sample_reservation_ids?: string[];
  executed_at: string;
}

export interface DLQInjectResult {
  dlq_topic: string;
  original_topic: string;
  event_id: string;
  order_id: string;
  event_type: string;
  injected_at: string;
}

export interface ReplayResult {
  topic: string;
  event_id?: string;
  replayed: number;
  dry_run: boolean;
}

export interface StoreCatalogResult {
  store_id: string;
  products: StoreProduct[];
  drop_starts_at?: string;
}

export interface NearestStoreMatch {
  store: Store;
  product_id: string;
  available_stock: number;
  availability: "IN_STOCK" | "LOW_STOCK" | "SOLD_OUT";
  stock_version: number;
  distance_km: number;
}

export interface RestockSuggestion {
  store_id: string;
  product_id: string;
  available_stock: number;
  reserved_stock: number;
  total_stock: number;
  demand_units_in_window: number;
  window_minutes: number;
  velocity_per_minute: number;
  minutes_to_stockout: number;
  recommended_restock_qty: number;
  reason: string;
}

export interface EvidenceItem {
  source: string;
  detail: string;
}

export interface IncidentReport {
  question: string;
  window: string;
  analyzed_at: string;
  observed: string[];
  likely_causes: string[];
  suggested_actions: string[];
  evidence: EvidenceItem[];
}

export interface DemoSafetyLimits {
  login_rate_per_min: number;
  max_burst_requests: number;
  max_restock_delta: number;
}

export interface DemoCredentials {
  demo_mode: boolean;
  email?: string;
  password?: string;
  role?: string;
  limits?: DemoSafetyLimits;
  note?: string;
}
