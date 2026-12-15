@echo off
setlocal
cd /d "%~dp0"

where g++ >nul 2>nul
if %ERRORLEVEL%==0 (
    echo Building count_pairs.dll with MinGW-w64 g++ -O3 -fopenmp...
    g++ -O3 -fopenmp -shared -std=c++17 count_pairs.cpp -o count_pairs.dll -static-libgcc -static-libstdc++
    if %ERRORLEVEL% NEQ 0 (
        echo [ERROR] g++ build failed.
        exit /b 1
    )
    echo [OK] Built count_pairs.dll
    exit /b 0
)

where cl >nul 2>nul
if %ERRORLEVEL%==0 (
    echo Building count_pairs.dll with MSVC cl.exe /O2 /openmp...
    cl /O2 /openmp /std:c++17 /LD count_pairs.cpp /Fe:count_pairs.dll
    if %ERRORLEVEL% NEQ 0 (
        echo [ERROR] MSVC build failed.
        exit /b 1
    )
    echo [OK] Built count_pairs.dll
    exit /b 0
)

echo [ERROR] Neither g++ nor cl.exe was found on PATH.
exit /b 1
