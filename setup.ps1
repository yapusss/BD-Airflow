$ErrorActionPreference = 'Stop'
Set-Location $PSScriptRoot
if (-not (Test-Path -LiteralPath '.env')) { throw 'Missing .env. Copy .env.example to .env and configure it first.' }

Write-Host 'Validating data database Compose configuration...'
docker compose --env-file .env -f db/docker-compose.yaml config --quiet
Write-Host 'Starting Bronze/Silver/Gold databases without deleting existing volumes...'
docker compose --env-file .env -f db/docker-compose.yaml up -d

$targets = @(
    @{ Container='bronze'; User=$env:BRONZE_DB_USER; Database=$env:BRONZE_DB_NAME; File='/docker-entrypoint-initdb.d/10-bronze.sql' },
    @{ Container='silver'; User=$env:SILVER_DB_USER; Database=$env:SILVER_DB_NAME; File='/docker-entrypoint-initdb.d/10-silver.sql' },
    @{ Container='gold'; User=$env:GOLD_DB_USER; Database=$env:GOLD_DB_NAME; File='/docker-entrypoint-initdb.d/10-gold.sql' }
)
# Compose interpolates .env but PowerShell does not load it. Read only non-secret target fields.
$envLines = Get-Content -LiteralPath '.env'
foreach ($target in $targets) {
    $key = $target.Container.ToUpperInvariant()
    foreach ($field in @('USER','NAME')) {
        $match = $envLines | Where-Object { $_ -match "^${key}_DB_${field}=" } | Select-Object -First 1
        if ($match) { $target[$(if ($field -eq 'USER') {'User'} else {'Database'})] = $match.Substring($match.IndexOf('=') + 1) }
    }
}
foreach ($target in $targets) {
    $ready = $false
    for ($i=0; $i -lt 30; $i++) {
        docker exec $target.Container pg_isready -U $target.User -d $target.Database *> $null
        if ($LASTEXITCODE -eq 0) { $ready = $true; break }
        Start-Sleep -Seconds 2
    }
    if (-not $ready) { throw "Database $($target.Container) did not become ready." }
    docker exec $target.Container psql -v ON_ERROR_STOP=1 -U $target.User -d $target.Database -f $target.File
    if ($LASTEXITCODE -ne 0) { throw "Safe schema initialization failed for $($target.Container)." }
}
$bronzeUser = ($envLines | Where-Object { $_ -match '^BRONZE_DB_USER=' } | Select-Object -First 1).Substring('BRONZE_DB_USER='.Length)
$bronzeDb = ($envLines | Where-Object { $_ -match '^BRONZE_DB_NAME=' } | Select-Object -First 1).Substring('BRONZE_DB_NAME='.Length)
docker cp db/migrations/001_import_legacy_articles.sql bronze:/tmp/001_import_legacy_articles.sql
docker exec bronze psql -v ON_ERROR_STOP=1 -U $bronzeUser -d $bronzeDb -f /tmp/001_import_legacy_articles.sql
if ($LASTEXITCODE -ne 0) { throw 'Legacy Bronze copy failed. The old table remains intact.' }

Write-Host 'Validating Airflow Compose configuration and building the project image...'
docker compose --env-file .env config --quiet
docker compose --env-file .env build
if ($LASTEXITCODE -ne 0) { throw 'Airflow image build failed.' }
Write-Host 'Starting Airflow services...'
docker compose --env-file .env up -d
if ($LASTEXITCODE -ne 0) { throw 'Airflow did not start successfully.' }
docker compose --env-file .env exec -T airflow-scheduler airflow dags unpause cnbc_indonesia_pipeline
if ($LASTEXITCODE -ne 0) { throw 'Could not enable the manual pipeline DAG.' }
Write-Host 'Setup complete. Open http://localhost:8080 and trigger cnbc_indonesia_pipeline manually.'
