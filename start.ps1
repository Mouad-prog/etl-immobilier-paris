# ============================================================
#  start.ps1 — Démarrage de l'infrastructure SID
# ============================================================

$ErrorActionPreference = "Stop"

# ── Vérifier Docker ─────────────────────────────────────────
if (-not (Get-Command docker -ErrorAction SilentlyContinue)) {
    Write-Host "ERREUR : Docker n'est pas installé ou absent du PATH." -ForegroundColor Red
    exit 1
}

# ── Créer les répertoires requis ────────────────────────────
@(".\dags", ".\logs", ".\pgdata", ".\pgadmin") | ForEach-Object {
    if (-not (Test-Path $_)) {
        New-Item -ItemType Directory -Path $_ | Out-Null
        Write-Host "Répertoire créé : $_" -ForegroundColor DarkGray
    }
}

# ── Lancer les services ─────────────────────────────────────
Write-Host ""
Write-Host "============================================" -ForegroundColor Cyan
Write-Host "  Démarrage de l'infrastructure SID..." -ForegroundColor Cyan
Write-Host "============================================" -ForegroundColor Cyan

docker compose up -d

# ── Attendre PostgreSQL ─────────────────────────────────────
Write-Host ""
Write-Host "En attente de PostgreSQL (healthcheck)..." -ForegroundColor Yellow

$timeout = 90
$elapsed = 0
$pgStatus = ""

do {
    Start-Sleep -Seconds 5
    $elapsed += 5
    $pgStatus = docker inspect --format "{{.State.Health.Status}}" sid_postgres 2>$null
    Write-Host "  [${elapsed}s] PostgreSQL : $pgStatus"
} while ($pgStatus -ne "healthy" -and $elapsed -lt $timeout)

if ($pgStatus -ne "healthy") {
    Write-Host "ERREUR : PostgreSQL n'est pas healthy après $timeout secondes." -ForegroundColor Red
    Write-Host "Vérifiez les logs : docker logs sid_postgres" -ForegroundColor Red
    exit 1
}

Write-Host "PostgreSQL est healthy !" -ForegroundColor Green

# ── Attendre Airflow ─────────────────────────────────────────
Write-Host ""
Write-Host "En attente d'Airflow (initialisation + healthcheck)..." -ForegroundColor Yellow
Write-Host "(Airflow peut prendre 2-3 minutes au premier démarrage)" -ForegroundColor DarkGray

$timeout = 240
$elapsed = 0
$afStatus = ""

do {
    Start-Sleep -Seconds 15
    $elapsed += 15
    $afStatus = docker inspect --format "{{.State.Health.Status}}" sid_airflow 2>$null
    Write-Host "  [${elapsed}s] Airflow : $afStatus"
} while ($afStatus -ne "healthy" -and $elapsed -lt $timeout)

if ($afStatus -ne "healthy") {
    Write-Host "ATTENTION : Airflow n'est pas encore healthy (statut : $afStatus)." -ForegroundColor Yellow
    Write-Host "Il est peut-être encore en cours d'initialisation." -ForegroundColor Yellow
    Write-Host "Consultez les logs : docker logs sid_airflow" -ForegroundColor Yellow
} else {
    Write-Host "Airflow est healthy !" -ForegroundColor Green
}

# ── Afficher les URLs ────────────────────────────────────────
Write-Host ""
Write-Host "============================================" -ForegroundColor Cyan
Write-Host "  SID — Services disponibles" -ForegroundColor Cyan
Write-Host "============================================" -ForegroundColor Cyan
Write-Host "  Airflow  : http://localhost:8080  (admin / admin)" -ForegroundColor Green
Write-Host "  pgAdmin  : http://localhost:5050  (admin@sid.fr / admin)" -ForegroundColor Green
Write-Host "  Postgres : localhost:5432          (sid_user / sid_password)" -ForegroundColor Green
Write-Host "============================================" -ForegroundColor Cyan

# ── Statut des containers ────────────────────────────────────
Write-Host ""
Write-Host "Statut des containers :" -ForegroundColor Cyan
docker compose ps
Write-Host ""
