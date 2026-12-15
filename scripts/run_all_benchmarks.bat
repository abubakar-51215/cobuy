@echo off
cd /d "%~dp0.."
echo === CoBuy Pure C++17 + C# .NET Verification and Benchmark Suite ===
cpp\bin\openmp_runner.exe --test-tiny
cpp\bin\sequential.exe --out results\baseline_full
cpp\bin\openmp_runner.exe --threads 8 --schedule dynamic --chunk 1024 --out results\threaded_full
cpp\bin\openmp_runner.exe --test-equal --ref results\baseline_full --cand results\threaded_full --repeat-races 20 --threads 8
cpp\bin\openmp_runner.exe --bench-threads --repeats 5 --phys-cores 4
cpp\bin\openmp_runner.exe --bench-sched --threads 8 --repeats 5
cpp\bin\openmp_runner.exe --bench-race-fs --repeats 5
cpp\bin\openmp_runner.exe --bench-extensions
csharp\dist\cluster\CoBuy.Cluster.exe env-check
csharp\dist\cluster\CoBuy.Cluster.exe net-probe
csharp\dist\cluster\CoBuy.Cluster.exe test-fault
csharp\dist\cluster\CoBuy.Cluster.exe bench-scaling --repeats 5 --threads 2
echo === All C++17 and C# benchmarks completed! ===
pause
