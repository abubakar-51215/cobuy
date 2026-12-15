#!/usr/bin/env bash
set -euo pipefail
mkdir -p cpp/bin

echo "[1/5] Compiling C++17 OpenMP Shared Library (libcount_pairs.so)..."
g++ -O3 -std=c++17 -fPIC -fopenmp -shared -Icpp/include cpp/src/count_pairs.cpp -o cpp/bin/libcount_pairs.so

echo "[2/5] Compiling C++17 Preprocessor..."
g++ -O3 -std=c++17 -Icpp/include cpp/src/preprocess.cpp -o cpp/bin/preprocess

echo "[3/5] Compiling C++17 Sequential Baseline..."
g++ -O3 -std=c++17 -Icpp/include cpp/src/sequential.cpp -o cpp/bin/sequential

echo "[4/5] Compiling C++17 OpenMP Runner..."
g++ -O3 -std=c++17 -fopenmp -Icpp/include cpp/src/openmp_runner.cpp -Lcpp/bin -lcount_pairs -Wl,-rpath,'$ORIGIN' -o cpp/bin/openmp_runner

echo "[5/5] Building C# .NET Solution..."
dotnet build csharp/CoBuy.sln -c Release
echo "Build succeeded."
