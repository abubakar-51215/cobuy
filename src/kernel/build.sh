#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
echo "Building libcount_pairs.so with g++ (-O3 -fopenmp -fPIC)..."
g++ -O3 -fopenmp -shared -fPIC -std=c++17 count_pairs.cpp -o libcount_pairs.so
echo "[OK] Built $(pwd)/libcount_pairs.so"
