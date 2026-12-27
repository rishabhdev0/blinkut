# Zero-Budget Public Deployment Guide (`$0/month`)

Blinkut is designed so one Traefik gateway entrypoint (`:8080`) fronts the Next.js storefront (`/`), Operations Control Plane (`/ops`), OpenAPI/AsyncAPI docs (`/docs`), and all Go APIs (`/api/*`). This avoids cross-origin CORS issues cleanly on any zero-budget host.

## Option A: Local Machine + Cloudflare Quick Tunnel (Fastest Demo / Eval)

1. Start the full verified stack:

   ```bash
   docker compose up -d --build --wait
   ```

2. Verify the local gateway, database invariants, and webhook evaluation hooks:

   ```bash
   curl -sf http://localhost:8080/api/stores?limit=5
   go run ./cmd/reconcile
   ```

   *(Ensure `INVENTORY_DB_DSN`, `ORDER_DB_DSN`, and `CATALOG_DB_DSN` point to Postgres `localhost:55432` or PgBouncer `localhost:56432` when running `reconcile` from the host.)*

3. Expose HTTPS publicly without opening router ports:

   ```bash
   cloudflared tunnel --url http://localhost:8080
   ```

   Cloudflare prints an instant `https://<random>.trycloudflare.com` URL that forwards all `/`, `/ops`, `/docs`, SSE `/api/stores/:storeId/events`, and webhook `/api/payments/webhook` calls directly through Traefik.

## Option B: Persistent Custom Domain Tunnel

1. Authenticate `cloudflared` and create a named tunnel using [cloudflared.yml.example](../../deploy/cloudflare/cloudflared.yml.example):

   ```bash
   cloudflared tunnel login
   cloudflared tunnel create blinkut-demo
   cloudflared tunnel route dns blinkut-demo blinkut.yourdomain.com
   cloudflared tunnel run blinkut-demo
   ```

## Option C: Oracle Cloud Always Free ARM VM (`$0/month`, Always-On)

1. Provision an `ARM Ampere A1` (`4 OCPUs`, `24 GB RAM`) instance on Oracle Cloud Always Free tier with Ubuntu 24.04.
2. Install Docker Engine + Compose plugin and clone the repository.
3. Harden environment variables in `.env` before bringing up production traffic:
   - Set a strong random `JWT_SECRET` (`>= 32` chars) and rotate `ADMIN_PASSWORD`.
   - Set `ENABLE_EVAL_ENDPOINTS=false` outside isolated evaluation runs.
   - Keep `PAYMENT_WEBHOOK_SECRET=whsec_aiopen_r2_test` only when running automated grading harnesses; otherwise rotate.
   - Keep Prometheus (`59090`), Loki (`53100`), Tempo (`53200`), PgBouncer (`56432`), and Grafana (`3001`) bound to `127.0.0.1` or firewall-restricted; inspect Grafana remotely via SSH tunnel (`ssh -L 3001:localhost:3001 ubuntu@<vm-ip>`).
4. Start the stack and expose via `cloudflared` systemd service:

   ```bash
   docker compose up -d --build --wait
   sudo cloudflared service install
   ```

## Kubernetes & Helm Deployment

Deploy all stateless microservices, background workers, HPA policies, PDBs, NetworkPolicies, and Ingress routing via the chart in `deploy/helm/blinkut`:

```bash
helm lint deploy/helm/blinkut
helm upgrade --install blinkut deploy/helm/blinkut \
  --namespace blinkut --create-namespace \
  -f deploy/helm/blinkut/values.yaml \
  --set secrets.jwtSecret="$(openssl rand -hex 24)" \
  --set secrets.adminPassword="$(openssl rand -base64 16)"
```

For production clusters with external secret management, apply `deploy/helm/blinkut/values-prod.yaml`. Base raw manifests are also provided in `deploy/kubernetes/blinkut-base.yaml`.
