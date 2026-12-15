@echo off
cd /d "%~dp0.."
set LABEL=%~1
if "%LABEL%"=="" set LABEL=3laptops
set REPEATS=%~2
if "%REPEATS%"=="" set REPEATS=5
set SHARDS=%~3
if "%SHARDS%"=="" set SHARDS=24
echo Starting CoBuy C# Master (0.0.0.0:5000, label=%LABEL%, repeats=%REPEATS%, shards=%SHARDS%) and local Worker 1 (Abubakar, 8 OpenMP threads)...
start "CoBuy C# Master (%LABEL% x %REPEATS%)" cmd /k csharp\dist\cluster\CoBuy.Cluster.exe master --host 0.0.0.0 --port 5000 --label %LABEL% --repeats %REPEATS% --num-partitions %SHARDS% --out results\distributed_full --checkpoint checkpoints\master_state.json --checkpoint-mode pass
timeout /t 2 /nobreak >nul
csharp\dist\cluster\CoBuy.Cluster.exe worker --master-host 127.0.0.1 --master-port 5000 --worker-id W1_Abubakar --threads 8
pause
