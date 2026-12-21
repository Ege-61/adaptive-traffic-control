# 18 deney kosusu: 3 senaryo x 2 kontrol (fixed / adaptive) x 3 seed
# Calistirmadan once: docker compose up -d   (Kafka, Spark, karar servisi, ClickHouse, Grafana)
# Calistirma (simulation klasorunde):  powershell -ExecutionPolicy Bypass -File .\run_experiments.ps1
# Sadece bazi seed'ler:                powershell -ExecutionPolicy Bypass -File .\run_experiments.ps1 -Seeds 1

param(
    [int[]]$Seeds = @(1, 2, 3),
    [string[]]$Scenarios = @("normal", "surge", "side"),
    [string[]]$Controls = @("fixed", "adaptive")
)

$ErrorActionPreference = "Stop"
Set-Location $PSScriptRoot
$total = $Seeds.Count * $Scenarios.Count * $Controls.Count
$i = 0

foreach ($seed in $Seeds) {
    foreach ($scenario in $Scenarios) {
        foreach ($control in $Controls) {
            $i++
            Write-Host "===== [$i/$total] $scenario / $control / seed $seed =====" -ForegroundColor Cyan
            python run_sim.py --scenario $scenario --control $control --seed $seed
            if ($LASTEXITCODE -ne 0) { throw "Kosu basarisiz: ${scenario}_${control}_s${seed}" }
            # Spark'in son penceresini kapatmasi ve karar servisinin durumu sifirlamasi icin kisa ara
            Start-Sleep -Seconds 15
        }
    }
}

python summarize_results.py
Write-Host "Tum kosular bitti. Ozet: results\ozet.csv" -ForegroundColor Green
