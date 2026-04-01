# ============================================================
#  stop.ps1 — Arrêt propre de l'infrastructure SID
# ============================================================

Write-Host ""
Write-Host "============================================" -ForegroundColor Yellow
Write-Host "  Arrêt des services SID..." -ForegroundColor Yellow
Write-Host "============================================" -ForegroundColor Yellow

docker compose down

Write-Host ""
Write-Host "Tous les services ont été arrêtés proprement." -ForegroundColor Green
Write-Host "(Les données PostgreSQL sont conservées dans ./pgdata)" -ForegroundColor DarkGray
Write-Host ""
