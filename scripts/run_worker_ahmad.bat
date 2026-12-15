@echo off
cd /d "%~dp0.."
set MASTER_IP=%~1
if "%MASTER_IP%"=="" set /p MASTER_IP=Enter Master IP (e.g. 192.168.137.1): 
echo Connecting C# Worker 2 (Ahmad, 12 OpenMP threads) to %MASTER_IP%:5000 ...
csharp\dist\cluster\CoBuy.Cluster.exe worker --master-host %MASTER_IP% --master-port 5000 --worker-id W2_Ahmad --threads 12
pause
