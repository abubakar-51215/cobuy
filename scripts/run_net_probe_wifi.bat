@echo off
cd /d "%~dp0.."
echo === CoBuy Wi-Fi Hotspot Network Probe (alpha latency & beta bandwidth) ===
set MODE=%~1
if "%MODE%"=="" set /p MODE=Enter mode (server on Master laptop, or client on Worker laptop): 
if /i "%MODE%"=="server" (
    csharp\dist\cluster\CoBuy.Cluster.exe net-probe --server --port 5190
) else (
    set MASTER_IP=%~2
    if "%MASTER_IP%"=="" set /p MASTER_IP=Enter Master Hotspot IP (e.g. 192.168.137.1): 
    csharp\dist\cluster\CoBuy.Cluster.exe net-probe --client %MASTER_IP% --port 5190
)
pause
