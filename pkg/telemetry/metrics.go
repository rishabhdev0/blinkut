package telemetry

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"sort"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

var (
	// RED metrics across all HTTP services.
	httpRequestsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "http_requests_total",
		Help: "Total HTTP requests processed by service, method, route pattern, and status code.",
	}, []string{"service", "method", "route", "status"})

	httpRequestDuration = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "http_request_duration_seconds",
		Help:    "HTTP request latency distribution in seconds.",
		Buckets: []float64{0.002, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0},
	}, []string{"service", "method", "route"})

	httpRequestsInFlight = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "http_requests_in_flight",
		Help: "Current number of in-flight HTTP requests per service.",
	}, []string{"service"})

	// Business metrics (Inventory, Checkout/Payment, Outbox, Consumers, Cache).
	reservationCreatedTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "reservation_created_total",
		Help: "Reservation attempt outcomes (ok, conflict, rate_limited, waiting_room, error).",
	}, []string{"result"})

	reservationExpiredTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "reservation_expired_total",
		Help: "Total expired reservations released by expiry-worker.",
	})

	reservationConflictTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "reservation_conflict_total",
		Help: "Total reservation rejections due to insufficient stock.",
	})

	inventoryOversellTotal = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "inventory_oversell_total",
		Help: "Observed count of inventory rows violating total = available + reserved + sold or negative bounds.",
	})

	checkoutStartedTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "checkout_started_total",
		Help: "Checkout attempts partitioned by outcome.",
	}, []string{"result"})

	checkoutConfirmedTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "checkout_confirmed_total",
		Help: "Total orders confirmed after webhook payment verification and stock commit.",
	})

	checkoutFailedTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "checkout_failed_total",
		Help: "Total orders cancelled or failed during checkout saga.",
	})

	paymentSuccessTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "payment_success_total",
		Help: "Total successful payment webhooks recorded.",
	})

	paymentFailureTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "payment_failure_total",
		Help: "Total failed payment webhooks recorded.",
	})

	paymentRefundTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "payment_refund_total",
		Help: "Total refund compensations triggered for late/unhonored payments.",
	})

	outboxPendingEvents = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "outbox_pending_events",
		Help: "Pending unpublished outbox events per database source.",
	}, []string{"source"})

	outboxOldestEventAgeSeconds = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "outbox_oldest_event_age_seconds",
		Help: "Age in seconds of oldest pending outbox event per database source.",
	}, []string{"source"})

	consumerProcessedTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "consumer_processed_total",
		Help: "Total broker messages processed by consumer, topic, and outcome.",
	}, []string{"consumer", "topic", "result"})

	consumerRetryTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "consumer_retry_total",
		Help: "Total consumer message retry attempts.",
	}, []string{"consumer", "topic"})

	consumerDLQTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "consumer_dlq_total",
		Help: "Total messages routed to dead-letter topics.",
	}, []string{"consumer", "topic"})

	catalogCacheRequestsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "catalog_cache_requests_total",
		Help: "Catalog CQRS cache operations (hit, miss, fallback).",
	}, []string{"operation", "result"})
)

// MetricsHandler returns the Prometheus scrape HTTP handler.
func MetricsHandler() http.Handler {
	return promhttp.Handler()
}

// ServeMetrics starts a lightweight /metrics and /health/live server for background workers.
func ServeMetrics(ctx context.Context, addr string, log *slog.Logger) {
	if addr == "" {
		return
	}
	mux := http.NewServeMux()
	mux.Handle("/metrics", MetricsHandler())
	mux.HandleFunc("/health/live", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	})
	srv := &http.Server{
		Addr:              addr,
		Handler:           mux,
		ReadHeaderTimeout: 3 * time.Second,
	}
	go func() {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) && log != nil {
			log.Warn("worker_metrics_server_error", slog.String("addr", addr), slog.String("error", err.Error()))
		}
	}()
	go func() {
		<-ctx.Done()
		c, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = srv.Shutdown(c)
	}()
}

var (
	poolCollectorOnce sync.Once
	sharedPoolColl    = &pgxPoolCollector{
		pools: make(map[string]*pgxpool.Pool),
		acquired: prometheus.NewDesc(
			"db_pool_acquired_conns",
			"Currently acquired PostgreSQL pool connections.",
			[]string{"service"}, nil,
		),
		idle: prometheus.NewDesc(
			"db_pool_idle_conns",
			"Currently idle PostgreSQL pool connections.",
			[]string{"service"}, nil,
		),
		max: prometheus.NewDesc(
			"db_pool_max_conns",
			"Configured maximum PostgreSQL pool connections.",
			[]string{"service"}, nil,
		),
	}
)

// RegisterPoolCollector registers live pgxpool utilization gauges scraped directly on Prometheus poll.
func RegisterPoolCollector(service string, pool *pgxpool.Pool) {
	if pool == nil || service == "" {
		return
	}
	poolCollectorOnce.Do(func() {
		prometheus.MustRegister(sharedPoolColl)
	})
	sharedPoolColl.mu.Lock()
	sharedPoolColl.pools[service] = pool
	sharedPoolColl.mu.Unlock()
}

type pgxPoolCollector struct {
	mu       sync.RWMutex
	pools    map[string]*pgxpool.Pool
	acquired *prometheus.Desc
	idle     *prometheus.Desc
	max      *prometheus.Desc
}

func (c *pgxPoolCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.acquired
	ch <- c.idle
	ch <- c.max
}

func (c *pgxPoolCollector) Collect(ch chan<- prometheus.Metric) {
	c.mu.RLock()
	names := make([]string, 0, len(c.pools))
	for name := range c.pools {
		names = append(names, name)
	}
	sort.Strings(names)
	snapshot := make([]struct {
		name string
		pool *pgxpool.Pool
	}, len(names))
	for i, name := range names {
		snapshot[i].name = name
		snapshot[i].pool = c.pools[name]
	}
	c.mu.RUnlock()

	for _, entry := range snapshot {
		if entry.pool == nil {
			continue
		}
		st := entry.pool.Stat()
		ch <- prometheus.MustNewConstMetric(c.acquired, prometheus.GaugeValue, float64(st.AcquiredConns()), entry.name)
		ch <- prometheus.MustNewConstMetric(c.idle, prometheus.GaugeValue, float64(st.IdleConns()), entry.name)
		ch <- prometheus.MustNewConstMetric(c.max, prometheus.GaugeValue, float64(st.MaxConns()), entry.name)
	}
}

// Business metric helper recorders.
func RecordReservationAttempt(result string) {
	reservationCreatedTotal.WithLabelValues(result).Inc()
	if result == "conflict" {
		reservationConflictTotal.Inc()
	}
}

func RecordReservationsExpired(count int) {
	if count > 0 {
		reservationExpiredTotal.Add(float64(count))
	}
}

func SetInventoryOversellCount(count float64) {
	inventoryOversellTotal.Set(count)
}

func RecordCheckoutStarted(result string) {
	checkoutStartedTotal.WithLabelValues(result).Inc()
}

func RecordCheckoutConfirmed() {
	checkoutConfirmedTotal.Inc()
}

func RecordCheckoutFailed() {
	checkoutFailedTotal.Inc()
}

func RecordPaymentOutcome(outcome string) {
	switch outcome {
	case "succeeded":
		paymentSuccessTotal.Inc()
	case "failed":
		paymentFailureTotal.Inc()
	case "refunded":
		paymentRefundTotal.Inc()
	}
}

func SetOutboxBacklog(source string, pending int64, oldestAgeSeconds float64) {
	outboxPendingEvents.WithLabelValues(source).Set(float64(pending))
	outboxOldestEventAgeSeconds.WithLabelValues(source).Set(oldestAgeSeconds)
}

func RecordConsumerProcessed(consumer, topic, result string) {
	consumerProcessedTotal.WithLabelValues(consumer, topic, result).Inc()
}

func RecordConsumerRetry(consumer, topic string) {
	consumerRetryTotal.WithLabelValues(consumer, topic).Inc()
}

func RecordConsumerDLQ(consumer, topic string) {
	consumerDLQTotal.WithLabelValues(consumer, topic).Inc()
}

func RecordCatalogCache(operation, result string) {
	catalogCacheRequestsTotal.WithLabelValues(operation, result).Inc()
}
