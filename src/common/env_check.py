"""
Runtime environment and hardware detection script.
Detects CPU model, physical cores, logical threads, RAM, OS, Python version,
installed libraries, and available C++ OpenMP compiler without hard-coding values.
"""

import json
import os
import platform
import shutil
import subprocess
import sys
from pathlib import Path

from config import DEFAULT_CSV_PATH, PARTITIONS_DIR, RESULTS_DIR


def _run_cmd(cmd):
    try:
        out = subprocess.check_output(cmd, stderr=subprocess.STDOUT, text=True, timeout=10)
        return out.strip()
    except Exception:
        return None


def detect_hardware():
    info = {
        "hostname": platform.node(),
        "os": f"{platform.system()} {platform.release()} ({platform.version()})",
        "machine": platform.machine(),
        "python_version": sys.version.split()[0],
        "cpu_model": platform.processor() or "Unknown",
        "physical_cores": None,
        "logical_threads": os.cpu_count() or 1,
        "ram_gb": None,
    }

    system = platform.system()
    if system == "Windows":
        ps = (
            "$c = Get-CimInstance Win32_Processor | Select-Object -First 1; "
            "$m = (Get-CimInstance Win32_ComputerSystem).TotalPhysicalMemory; "
            "$o = (Get-CimInstance Win32_OperatingSystem).Caption; "
            "@{cpu=$c.Name; cores=$c.NumberOfCores; logical=$c.NumberOfLogicalProcessors; "
            "ram_gb=[math]::Round($m/1GB,2); os=$o} | ConvertTo-Json -Compress"
        )
        raw = _run_cmd(["powershell", "-NoProfile", "-Command", ps])
        if raw:
            try:
                parsed = json.loads(raw)
                info["cpu_model"] = parsed.get("cpu", info["cpu_model"]).strip()
                info["physical_cores"] = int(parsed["cores"])
                info["logical_threads"] = int(parsed["logical"])
                info["ram_gb"] = float(parsed["ram_gb"])
                info["os"] = parsed.get("os", info["os"]).strip()
            except Exception:
                pass
    elif system == "Linux":
        lscpu = _run_cmd(["lscpu"])
        if lscpu:
            cores_per_socket = None
            sockets = 1
            for line in lscpu.splitlines():
                if line.startswith("Model name:"):
                    info["cpu_model"] = line.split(":", 1)[1].strip()
                elif line.startswith("Core(s) per socket:"):
                    cores_per_socket = int(line.split(":", 1)[1].strip())
                elif line.startswith("Socket(s):"):
                    sockets = int(line.split(":", 1)[1].strip())
            if cores_per_socket:
                info["physical_cores"] = cores_per_socket * sockets
        if Path("/proc/meminfo").exists():
            for line in Path("/proc/meminfo").read_text().splitlines():
                if line.startswith("MemTotal:"):
                    kb = int(line.split()[1])
                    info["ram_gb"] = round(kb / (1024 * 1024), 2)
                    break

    if info["physical_cores"] is None:
        info["physical_cores"] = max(1, info["logical_threads"] // 2)

    return info


def detect_toolchain():
    packages = {}
    for pkg in ("numpy", "pandas", "matplotlib"):
        try:
            mod = __import__(pkg)
            packages[pkg] = getattr(mod, "__version__", "installed")
        except ImportError:
            packages[pkg] = "MISSING"

    compilers = {}
    for name in ("g++", "gcc", "clang++", "cl"):
        exe = shutil.which(name)
        if exe:
            ver = _run_cmd([exe, "--version"]) if name != "cl" else "MSVC cl.exe"
            compilers[name] = {
                "path": exe,
                "version": ver.splitlines()[0] if ver else "found",
            }

    return {"packages": packages, "compilers": compilers}


def check_dataset(csv_path):
    p = Path(csv_path)
    if p.exists() and p.is_file():
        size_bytes = p.stat().st_size
        return {
            "exists": True,
            "path": str(p),
            "size_bytes": size_bytes,
            "size_gb": round(size_bytes / (1024 ** 3), 3),
        }
    return {"exists": False, "path": str(p), "size_bytes": 0, "size_gb": 0.0}


def main():
    import argparse

    ap = argparse.ArgumentParser(description="Check hardware, toolchain, and dataset readiness.")
    ap.add_argument("--csv", default=str(DEFAULT_CSV_PATH), help="Path to 2019-Oct.csv")
    ap.add_argument("--save", default="", help="Optional JSON path to save hardware snapshot")
    args = ap.parse_args()

    hw = detect_hardware()
    tc = detect_toolchain()
    ds = check_dataset(args.csv)
    parts = sorted(PARTITIONS_DIR.glob("part_*.npz")) if PARTITIONS_DIR.exists() else []

    report = {
        "hardware": hw,
        "toolchain": tc,
        "dataset": ds,
        "partitions_found": len(parts),
    }

    print("=== COBUY ENVIRONMENT CHECK ===")
    print(f"Hostname        : {hw['hostname']}")
    print(f"OS              : {hw['os']}")
    print(f"CPU             : {hw['cpu_model']}")
    print(f"Physical cores  : {hw['physical_cores']}  (Logical threads: {hw['logical_threads']})")
    print(f"RAM             : {hw['ram_gb']} GB")
    print(f"Python          : {hw['python_version']}")
    print("Packages        :", ", ".join(f"{k}={v}" for k, v in tc["packages"].items()))
    if tc["compilers"]:
        for cname, cinfo in tc["compilers"].items():
            print(f"Compiler ({cname:7s}): {cinfo['version']}")
    else:
        print("Compilers       : NONE FOUND (install MinGW-w64 g++ or MSVC)")
    print(f"Dataset CSV     : {'FOUND' if ds['exists'] else 'NOT FOUND'} ({ds['size_gb']} GB) -> {ds['path']}")
    print(f"Partitions      : {len(parts)} binary partition files in {PARTITIONS_DIR}")

    save_path = Path(args.save) if args.save else RESULTS_DIR / f"env_{hw['hostname']}.json"
    save_path.parent.mkdir(parents=True, exist_ok=True)
    save_path.write_text(json.dumps(report, indent=2), encoding="utf-8")
    print(f"Saved snapshot  : {save_path}")


if __name__ == "__main__":
    main()
