# CoBuy — Three-Laptop Windows 11 Hotspot / LAN Setup Guide (C++17 + C# .NET)

## Cluster Topology (14 Physical Cores / 28 Logical Threads Total)

| Laptop | Owner | Role | CPU & RAM | OS | OpenMP Threads |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **Laptop 1 (Master)** | Abubakar (233534) | Master + Worker 1 | Intel Core i5-1145G7 (4C/8T), 16 GB | Windows 11 Pro | 8 |
| **Laptop 2 (Worker 2)** | Muhammad Ahmad Ijaz (233566) | Worker 2 | AMD Ryzen 5 7430U (6C/12T), 16 GB | Windows 11 (64-bit) | 12 |
| **Laptop 3 (Worker 3)** | Muhammad Umer (233538) | Worker 3 | Intel Core i7 8th Gen (4C/8T), 16 GB | Windows 11 Pro | 8 |

> **Power & Thermal Tip:** Plug all three laptops into AC power and set Windows Power Mode to **Best performance** before running benchmarks.

---

## Step 1 — Prerequisites & Build (All 3 Laptops)
1. Install **MinGW-w64 `g++`** (with OpenMP) and **`.NET SDK 10`** on each laptop.
2. Clone the repository and build both C++17 OpenMP binaries and C# .NET executables:
   ```bat
   git clone https://github.com/abubakar-51215/cobuy.git
   cd cobuy
   build.bat
   ```
3. Copy the 24 pre-built binary shards (`data\partitions_bin\part_00.bin .. part_23.bin`, 176.5 MB total) onto Laptop 2 and Laptop 3 using a USB drive so raw 5.28 GB data never crosses Wi-Fi.

## Step 2 — Connect Over Windows 11 Mobile Hotspot
1. On **Abubakar's laptop (Master):** Open *Settings -> Network & Internet -> Mobile hotspot* and turn it **On**.
2. Connect **Ahmad's** and **Umer's** laptops to Abubakar's hotspot.
3. On **Abubakar's laptop**, find the hotspot gateway IP (`ipconfig` -> typically `192.168.137.1`).
4. Run **`scripts\setup_firewall.bat`** as Administrator on Abubakar's laptop to open inbound TCP ports `5000` and `5190`.
5. Test reachability from Ahmad and Umer: `ping 192.168.137.1`.

## Step 3 — Exact Physical Experiment Procedure (Zero Manual Restarts Between Repeats)

Every `run_master.bat <label> <repeats> [shards]` command executes `<repeats>` full SON jobs back-to-back while workers **stay connected** (`NEXT_JOB` -> `SHUTDOWN`), appends every single run to **`results\physical_runs.csv`**, and saves per-run task logs in **`results\physical_runs\<label>_run<k>.json`**.

### 3A. Wi-Fi Network Probe ($\alpha$ latency & $\beta$ bandwidth)
- **Abubakar:** `scripts\run_net_probe_wifi.bat server`
- **Ahmad (or Umer):** `scripts\run_net_probe_wifi.bat client 192.168.137.1`
  *(Saves `results\net_probe_wifi.json` and `results\net_probe_wifi.csv`.)*

### 3B. Strong Scaling (24 Shards Fixed, 5 Repeats Each)
1. **1 Laptop (Abubakar only):**
   - Abubakar: `scripts\run_master.bat 1laptop 5 24`
2. **2 Laptops (Abubakar + Ahmad):**
   - Abubakar: `scripts\run_master.bat 2laptops 5 24`
   - Ahmad: `scripts\run_worker_ahmad.bat 192.168.137.1`
3. **3 Laptops (Abubakar + Ahmad + Umer):**
   - Abubakar: `scripts\run_master.bat 3laptops 5 24`
   - Ahmad: `scripts\run_worker_ahmad.bat 192.168.137.1`
   - Umer: `scripts\run_worker_umer.bat 192.168.137.1`

### 3C. Weak Scaling (8 / 16 / 24 Shards, 5 Repeats Each)
1. **1 Laptop (8 shards):** Abubakar runs `scripts\run_master.bat weak_1laptop 5 8`
2. **2 Laptops (16 shards):** Abubakar runs `scripts\run_master.bat weak_2laptops 5 16` + Ahmad connects
3. **3 Laptops (24 shards):** Already measured by `3laptops` above (or run `scripts\run_master.bat weak_3laptops 5 24`)

### 3D. Live Physical Fault-Tolerance Tests (3 Laptops)
1. **Mid-Compute Crash (`Ctrl+C`):** Start `scripts\run_master.bat fault_ctrlc 1 24` + Ahmad + Umer. Press `Ctrl+C` on Umer's laptop at ~50% progress. Verify Master detects disconnect, reassigns tasks, and outputs `Exact=True`.
2. **Silent Wi-Fi Disconnect (Heartbeat Timeout Test):** Start `scripts\run_master.bat fault_wifi_off 1 24` + Ahmad + Umer. Turn **Wi-Fi OFF** on Umer's laptop mid-run. Verify heartbeat watchdog detects timeout (`<= 6 s`), reassigns tasks, and outputs `Exact=True`.

### 3E. Generate Physical Summary CSV (for Table 5)
```bat
csharp\dist\cluster\CoBuy.Cluster.exe summarize-physical
```
This reads `results\physical_runs.csv` and writes `results\physical_runs_summary.csv` with min/median wall time, communication %, speedup vs. sequential `T1`, speedup/efficiency/Karp-Flatt vs. `1laptop`, and exact-match verification.
