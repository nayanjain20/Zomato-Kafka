<#
.SYNOPSIS
    Resets (optional) and starts the local Kafka broker for the Zomato demo.

.DESCRIPTION
    Works around the Kafka-on-Windows segment-rename bug (KAFKA-1194) by giving
    you a clean, repeatable way to wipe stale log data and (re)start the broker.

      .\reset-and-start-kafka.ps1            # start broker (format only if needed)
      .\reset-and-start-kafka.ps1 -Reset     # WIPE data dir, reformat, then start

    After "Kafka Server started" appears, start the 4 services in other terminals:
      order-service:        uvicorn main:app --reload --port 8000
      notification/restaurant/delivery: python main.py
#>

param(
    [switch]$Reset
)

$ErrorActionPreference = "Stop"

# --- Config -----------------------------------------------------------------
$KafkaHome = "C:\kafka_2.13-4.2.0"
$DataDir   = "C:\tmp\kraft-combined-logs"
$Config    = Join-Path $KafkaHome "config\server.properties"
$Bin       = Join-Path $KafkaHome "bin\windows"
# ----------------------------------------------------------------------------

function Write-Step($msg) { Write-Host "`n==> $msg" -ForegroundColor Cyan }

if (-not (Test-Path $KafkaHome)) {
    throw "Kafka not found at $KafkaHome. Edit `$KafkaHome at the top of this script."
}

# Warn if a broker is already listening on 9092
$inUse = Get-NetTCPConnection -LocalPort 9092 -State Listen -ErrorAction SilentlyContinue
if ($inUse) {
    Write-Host "WARNING: Port 9092 is already in use - a broker may already be running." -ForegroundColor Yellow
    Write-Host "         Stop it (Ctrl+C in its terminal) before continuing." -ForegroundColor Yellow
}

if ($Reset) {
    Write-Step "Resetting Kafka storage (this deletes all local Kafka data)"
    if (Test-Path $DataDir) {
        Remove-Item -Recurse -Force $DataDir
        Write-Host "Deleted $DataDir"
    } else {
        Write-Host "Nothing to delete ($DataDir does not exist)"
    }
}

# Format storage if it has not been formatted yet (or was just wiped)
if (-not (Test-Path (Join-Path $DataDir "meta.properties"))) {
    Write-Step "Formatting fresh KRaft storage"
    $uuid = & "$Bin\kafka-storage.bat" random-uuid
    $uuid = ($uuid | Select-Object -Last 1).Trim()
    Write-Host "Cluster id: $uuid"
    & "$Bin\kafka-storage.bat" format -t $uuid -c $Config --standalone
} else {
    Write-Step "Storage already formatted - skipping format"
}

Write-Step "Starting Kafka broker (Ctrl+C to stop)"
& "$Bin\kafka-server-start.bat" $Config
