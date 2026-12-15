@echo off
cd /d "%~dp0.."
echo Starting CoBuy C# Master (0.0.0.0:5000) and local Worker 1 (Abubakar, 8 OpenMP threads)...
start "CoBuy C# Master (Port 5000)" cmd /k csharp\dist\cluster\CoBuy.Cluster.exe master --host 0.0.0.0 --port 5000 --out results\distributed_full --checkpoint checkpoints\master_state.json --checkpoint-mode pass
timeout /t 2 /nobreak >nul
csharp\dist\cluster\CoBuy.Cluster.exe worker --master-host 127.0.0.1 --master-port 5000 --worker-id W1_Abubakar --threads 8
pause
