package http

import (
	"fmt"
	"net/http"

	"github.com/blinkut/blinkut/contracts"
)

const docsHTML = `<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>Blinkut API &amp; Event Contracts (/docs)</title>
  <style>
    :root {
      --paper: oklch(97.5% 0.006 95);
      --paper-2: oklch(94% 0.007 95);
      --ink: oklch(10% 0.006 95);
      --muted: oklch(40% 0.008 95);
      --accent: oklch(90% 0.19 105);
      --font: "Libre Franklin", ui-sans-serif, system-ui, sans-serif;
      --mono: ui-monospace, SFMono-Regular, Menlo, monospace;
    }
    html, body { margin: 0; padding: 0; background: var(--paper); color: var(--ink); font-family: var(--font); overflow-x: clip; }
    .wrap { max-width: 1120px; margin: 0 auto; padding: 32px 24px 64px; }
    header { display: flex; flex-wrap: wrap; justify-content: space-between; align-items: baseline; gap: 16px; border-bottom: 3px solid var(--ink); padding-bottom: 18px; margin-bottom: 28px; }
    h1 { margin: 0; font-size: clamp(1.75rem, 3vw, 2.5rem); font-weight: 900; letter-spacing: -0.03em; }
    .tabs { display: flex; gap: 0; border: 3px solid var(--ink); margin-bottom: 24px; }
    .tab { flex: 1; background: var(--paper); color: var(--ink); border: 0; padding: 12px 16px; font: 700 15px/1.2 var(--font); cursor: pointer; text-align: left; }
    .tab + .tab { border-left: 3px solid var(--ink); }
    .tab[aria-selected="true"] { background: var(--accent); }
    .links { display: flex; gap: 12px; }
    .btn { display: inline-block; border: 3px solid var(--ink); padding: 8px 14px; font: 700 14px/1 var(--font); color: var(--ink); text-decoration: none; background: var(--paper); }
    .btn:hover { background: var(--ink); color: var(--paper); }
    .endpoint { border: 3px solid var(--ink); margin-bottom: -3px; background: var(--paper); }
    .endpoint summary { list-style: none; display: grid; grid-template-columns: 92px 1fr auto; gap: 12px; align-items: center; padding: 14px 16px; cursor: pointer; font-weight: 700; }
    .endpoint summary:hover { background: var(--paper-2); }
    .method { display: inline-block; border: 2px solid var(--ink); padding: 4px 8px; font: 700 13px/1 var(--mono); text-align: center; background: var(--accent); }
    .path { font-family: var(--mono); font-size: 14px; }
    .desc { color: var(--muted); font-size: 14px; font-weight: 400; }
    pre { margin: 0; padding: 16px; background: var(--ink); color: var(--paper); font: 400 13px/1.55 var(--mono); overflow-x: auto; border-top: 3px solid var(--ink); }
  </style>
</head>
<body>
  <div class="wrap">
    <header>
      <div>
        <h1>Blinkut Platform Contracts</h1>
        <p style="margin:6px 0 0;color:var(--muted)">Live OpenAPI 3.1 HTTP endpoints and AsyncAPI 3.0 / Redpanda event contracts</p>
      </div>
      <div class="links">
        <a class="btn" href="/docs/openapi.yaml" target="_blank" rel="noreferrer">Download OpenAPI YAML</a>
        <a class="btn" href="/docs/asyncapi.yaml" target="_blank" rel="noreferrer">Download AsyncAPI YAML</a>
        <a class="btn" href="/">Storefront</a>
      </div>
    </header>

    <div class="tabs" role="tablist">
      <button class="tab" id="tab-rest" role="tab" aria-selected="true" onclick="showTab('rest')">REST API Routes (OpenAPI 3.1)</button>
      <button class="tab" id="tab-events" role="tab" aria-selected="false" onclick="showTab('events')">Event Schemas (AsyncAPI / Redpanda)</button>
    </div>

    <div id="panel-rest">
      <details class="endpoint" open><summary><span class="method">GET</span><span class="path">/api/stores/:storeId/products</span><span class="desc">CQRS Redis-cached product catalog</span></summary><pre>curl -s http://localhost:8080/api/stores/store_001/products | jq</pre></details>
      <details class="endpoint"><summary><span class="method">GET</span><span class="path">/api/stores/nearest-available</span><span class="desc">Nearest active dark-store fallback with available stock</span></summary><pre>curl -s "http://localhost:8080/api/stores/nearest-available?store_id=store_001&product_id=prod_001&qty=1" | jq</pre></details>
      <details class="endpoint"><summary><span class="method">GET</span><span class="path">/api/stores/:storeId/events</span><span class="desc">SSE live stock delta stream</span></summary><pre>curl -N http://localhost:8080/api/stores/store_001/events</pre></details>
      <details class="endpoint"><summary><span class="method">POST</span><span class="path">/api/auth/guest</span><span class="desc">Issue customer session JWT for storefront</span></summary><pre>curl -s -X POST http://localhost:8080/api/auth/guest -H "Content-Type: application/json" -d '{"name":"Aarav"}' | jq</pre></details>
      <details class="endpoint"><summary><span class="method">POST</span><span class="path">/api/eval/setup</span><span class="desc">Deterministic seed + eval JWT mint (ENABLE_EVAL_ENDPOINTS=true)</span></summary><pre>curl -s -X POST http://localhost:8080/api/eval/setup -H "Content-Type: application/json" -d '{"store_id":"store_12","product_id":"product_45","stock":1000,"users":10}' | jq</pre></details>
      <details class="endpoint"><summary><span class="method">POST</span><span class="path">/api/cart/reserve</span><span class="desc">Atomic reservation with 5m TTL (409 sold out / 429 Retry-After)</span></summary><pre>curl -i -X POST http://localhost:8080/api/cart/reserve -H "Authorization: Bearer $TOKEN" -H "Content-Type: application/json" -d '{"store_id":"store_12","product_id":"product_45","qty":1}'</pre></details>
      <details class="endpoint"><summary><span class="method">GET</span><span class="path">/api/cart/waiting-room</span><span class="desc">Live flash drop queue position and inflight slot telemetry</span></summary><pre>curl -s "http://localhost:8080/api/cart/waiting-room?store_id=store_12&product_id=product_45" -H "Authorization: Bearer $TOKEN" | jq</pre></details>
      <details class="endpoint"><summary><span class="method">POST</span><span class="path">/api/checkout</span><span class="desc">Idempotent checkout saga (requires Idempotency-Key)</span></summary><pre>curl -s -X POST http://localhost:8080/api/checkout -H "Authorization: Bearer $TOKEN" -H "Idempotency-Key: chk-1" -H "Content-Type: application/json" -d '{"reservation_id":"$RES_ID"}' | jq</pre></details>
      <details class="endpoint"><summary><span class="method">POST</span><span class="path">/api/payments/webhook</span><span class="desc">HMAC-SHA256 verified payment callback (X-Signature)</span></summary><pre>Header: X-Signature: t=&lt;unix_seconds&gt;,v1=&lt;hex HMAC-SHA256(secret, "&lt;t&gt;.&lt;raw_body&gt;")&gt;</pre></details>
      <details class="endpoint"><summary><span class="method">GET</span><span class="path">/api/orders/:id</span><span class="desc">Order state &amp; recorded saga step timeline</span></summary><pre>curl -s http://localhost:8080/api/orders/$ORDER_ID -H "Authorization: Bearer $TOKEN" | jq</pre></details>
      <details class="endpoint"><summary><span class="method">POST</span><span class="path">/api/admin/inventory/restock</span><span class="desc">Admin atomic dark-store restock</span></summary><pre>curl -s -X POST http://localhost:8080/api/admin/inventory/restock -H "Authorization: Bearer $ADMIN_TOKEN" -H "Content-Type: application/json" -d '{"store_id":"store_001","product_id":"prod_001","qty":20}' | jq</pre></details>
      <details class="endpoint"><summary><span class="method">GET</span><span class="path">/api/admin/ops/overview</span><span class="desc">Admin invariant, outbox, failed sagas, and DLQ overview</span></summary><pre>curl -s http://localhost:8080/api/admin/ops/overview -H "Authorization: Bearer $ADMIN_TOKEN" | jq</pre></details>
      <details class="endpoint"><summary><span class="method">GET</span><span class="path">/api/admin/ops/restock-suggestions</span><span class="desc">Sales-velocity restock ranking &amp; stockout ETA</span></summary><pre>curl -s "http://localhost:8080/api/admin/ops/restock-suggestions?window_minutes=60" -H "Authorization: Bearer $ADMIN_TOKEN" | jq</pre></details>
      <details class="endpoint"><summary><span class="method">POST</span><span class="path">/api/admin/ops/analyze</span><span class="desc">Telemetry-grounded incident analyzer (Prometheus/Loki/Tempo/DB)</span></summary><pre>curl -s -X POST http://localhost:8080/api/admin/ops/analyze -H "Authorization: Bearer $ADMIN_TOKEN" -H "Content-Type: application/json" -d '{"question":"Why did checkout errors spike?","window":"15m"}' | jq</pre></details>
      <details class="endpoint"><summary><span class="method">POST</span><span class="path">/api/admin/ops/dlq/replay</span><span class="desc">Admin DLQ inspect &amp; replay trigger</span></summary><pre>curl -s -X POST http://localhost:8080/api/admin/ops/dlq/replay -H "Authorization: Bearer $ADMIN_TOKEN" -H "Content-Type: application/json" -d '{"topic":"notification.events.v1.dlq","dry_run":true}' | jq</pre></details>
      <h2 style="margin:28px 0 12px;font-size:1.1rem">Raw OpenAPI Specification</h2>
      <pre id="spec-rest">Loading OpenAPI spec...</pre>
    </div>

    <div id="panel-events" hidden>
      <h2 style="margin:0 0 12px;font-size:1.1rem">AsyncAPI 3.0 &amp; Topic Partitioning</h2>
      <pre id="spec-events">Loading AsyncAPI spec...</pre>
    </div>
  </div>
  <script>
    function showTab(name) {
      document.getElementById('panel-rest').hidden = name !== 'rest';
      document.getElementById('panel-events').hidden = name !== 'events';
      document.getElementById('tab-rest').setAttribute('aria-selected', name === 'rest');
      document.getElementById('tab-events').setAttribute('aria-selected', name === 'events');
    }
    fetch('/docs/openapi.yaml').then(r => r.text()).then(t => { document.getElementById('spec-rest').textContent = t; });
    fetch('/docs/asyncapi.yaml').then(r => r.text()).then(t => { document.getElementById('spec-events').textContent = t; });
  </script>
</body>
</html>`

func registerDocsRoutes(r interface {
	Get(pattern string, handlerFn http.HandlerFunc)
}) {
	r.Get("/docs", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		_, _ = fmt.Fprint(w, docsHTML)
	})
	r.Get("/docs/openapi.yaml", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/yaml; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(contracts.OpenAPIV1)
	})
	r.Get("/docs/asyncapi.yaml", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/yaml; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(contracts.AsyncAPIV1)
	})
}
