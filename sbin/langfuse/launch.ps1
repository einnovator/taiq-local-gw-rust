# Langfuse's official Compose includes the required Postgres, ClickHouse, Redis and S3 services.
$target = Join-Path $PSScriptRoot 'upstream'
if (-not (Test-Path $target)) { git clone --depth 1 https://github.com/langfuse/langfuse.git $target }
Push-Location $target
try { docker compose up -d } finally { Pop-Location }
