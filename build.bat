@echo off
cd /d "%~dp0"
if not exist cpp\bin mkdir cpp\bin

echo [1/5] Compiling C++17 OpenMP Shared Library (count_pairs.dll)...
g++ -O3 -std=c++17 -fopenmp -shared -Icpp\include cpp\src\count_pairs.cpp -o cpp\bin\count_pairs.dll -Wl,--out-implib,cpp\bin\libcount_pairs.dll.a -ladvapi32
if errorlevel 1 exit /b 1

echo [2/5] Compiling C++17 Preprocessor (preprocess.exe)...
g++ -O3 -std=c++17 -Icpp\include cpp\src\preprocess.cpp -o cpp\bin\preprocess.exe
if errorlevel 1 exit /b 1

echo [3/5] Compiling C++17 Sequential Baseline (sequential.exe)...
g++ -O3 -std=c++17 -Icpp\include cpp\src\sequential.cpp -o cpp\bin\sequential.exe -ladvapi32
if errorlevel 1 exit /b 1

echo [4/5] Compiling C++17 OpenMP Runner & Benchmarks (openmp_runner.exe)...
g++ -O3 -std=c++17 -fopenmp -Icpp\include cpp\src\openmp_runner.cpp -Lcpp\bin -lcount_pairs -o cpp\bin\openmp_runner.exe -ladvapi32
if errorlevel 1 exit /b 1

echo [5/5] Building C# .NET Projects (CoBuy.Cluster + CoBuy.Web)...
dotnet build csharp\CoBuy.Cluster\CoBuy.Cluster.csproj -c Release -o csharp\dist\cluster
if errorlevel 1 exit /b 1
dotnet build csharp\CoBuy.Web\CoBuy.Web.csproj -c Release -o csharp\dist\web
if errorlevel 1 exit /b 1

echo.
echo Build succeeded: C++17 OpenMP binaries in cpp\bin\ and C# .NET binaries in csharp\dist\.
