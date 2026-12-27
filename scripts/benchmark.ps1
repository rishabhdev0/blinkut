param(
    [string]$BaseUrl = "http://traefik:8080",
    [string]$Network = "blinkut_default",
    [string]$PostgresPort = "55432"
)

$ErrorActionPreference = "Stop"

New-Item -ItemType Directory -Force "docs/benchmarks" | Out-Null

$env:INVENTORY_DB_DSN = "postgres://blinkut:blinkut_dev_password@localhost:${PostgresPort}/inventory_db?sslmode=disable"
$env:ORDER_DB_DSN = "postgres://blinkut:blinkut_dev_password@localhost:${PostgresPort}/order_db?sslmode=disable"
$env:CATALOG_DB_DSN = "postgres://blinkut:blinkut_dev_password@localhost:${PostgresPort}/catalog_db?sslmode=disable"

$loadDir = (Resolve-Path "tests/load").Path
$outDir = (Resolve-Path "docs/benchmarks").Path

$scenarios = @(
    @{ Name = "catalog"; Script = "catalog.js" },
    @{ Name = "reservation"; Script = "reservation.js" },
    @{ Name = "checkout"; Script = "checkout.js" },
    @{ Name = "flash-sale"; Script = "flash-sale.js" }
)

foreach ($s in $scenarios) {
    Write-Host "`n=== Running k6 scenario: $($s.Name) ==="
    docker run --rm --network $Network `
        -e "BASE_URL=$BaseUrl" `
        -v "${loadDir}:/scripts:ro" `
        -v "${outDir}:/out" `
        grafana/k6:latest run --summary-export="/out/$($s.Name)-summary.json" "/scripts/$($s.Script)"
    if ($LASTEXITCODE -ne 0) {
        throw "k6 scenario $($s.Name) failed with exit code $LASTEXITCODE"
    }
}

Write-Host "`n=== Waiting 3s for projection-worker & running reconciliation audit ==="
Start-Sleep -Seconds 3
go run ./cmd/reconcile
if ($LASTEXITCODE -ne 0) {
    throw "reconcile detected drift or invariant violations ($LASTEXITCODE)"
}
Write-Host "`n=== All k6 benchmarks passed with 0 oversell and 0 reconciliation drift ==="
