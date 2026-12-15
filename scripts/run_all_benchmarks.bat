@echo off
cd /d "%~dp0.."
echo === CoBuy Full Verification and Benchmark Suite ===
python -m tests.test_tiny
python -m tests.test_equal --ref results\baseline_full --cand results\threaded_full
python -m bench.run_sched --threads 8 --repeats 5
python -m bench.run_race_and_false_sharing --repeats 5
python -m bench.run_threads --repeats 5 --schedule dynamic --chunk-size 1024
python -m tests.test_fault
python -m bench.net_probe --self-test
python -m bench.run_scaling --local-cluster --repeats 3 --threads-per-worker 2
python -m bench.run_extensions
python -m bench.make_part3_figures
echo === All benchmarks finished! ===
pause
