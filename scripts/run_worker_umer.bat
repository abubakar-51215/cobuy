@echo off
cd /d "%~dp0.."
set MASTER_IP=%~1
if "%MASTER_IP%"=="" set /p MASTER_IP=Enter Master IP (e.g. 192.168.137.1): 
echo Connecting C# Worker 3 (Umer, 4 OpenMP threads) to %MASTER_IP%:5000 ...
echo Tip: Press Ctrl+C mid-run to demonstrate live crash recovery.
csharp\dist\cluster\CoBuy.Cluster.exe worker --master-host %MASTER_IP% --master-port 5000 --worker-id W3_Umer --threads 4
pause
