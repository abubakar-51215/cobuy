@echo off
cd /d "%~dp0.."
echo Starting CoBuy Master on 0.0.0.0:5000 and local Worker 1 (Abubakar, 4 threads)...
start "CoBuy Master (Port 5000)" cmd /k python -m src.cluster.master --host 0.0.0.0 --port 5000 --out results\distributed_full
timeout /t 2 /nobreak >nul
python -m src.cluster.worker --master-host 127.0.0.1 --master-port 5000 --worker-id W1_Abubakar --threads 4
pause
