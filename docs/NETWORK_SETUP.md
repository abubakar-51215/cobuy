# CoBuy — Three-Laptop Windows 11 Hotspot / LAN Setup Guide (C++17 + C# .NET)

## Cluster Topology (14 Physical Cores Total)

| Laptop | Owner | Role | CPU & RAM | OS | Threads |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **Laptop 1 (Master)** | Abubakar (233534) | Master + Worker 1 | Intel Core i5-1145G7 (4C/8T), 16 GB | Windows 11 Pro | 4 |
| **Laptop 2 (Worker 2)** | Muhammad Ahmad Ijaz (233566) | Worker 2 | AMD Ryzen 5 7430U (6C/12T), 16 GB | Windows 11 (64-bit) | 6 |
| **Laptop 3 (Worker 3)** | Muhammad Umer (233538) | Worker 3 | Intel Core i7 8th Gen (4C/8T), 16 GB | Windows 11 Pro | 4 |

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
4. Run **`scripts\setup_firewall.bat`** as Administrator on Abubakar's laptop to open inbound TCP port `5000`.
5. Test reachability from Ahmad and Umer: `ping 192.168.137.1`.

## Step 3 — Run the 3-Laptop Cluster
- **Laptop 1 (Abubakar):** Double-click `scripts\run_master.bat` (starts C# Master on `0.0.0.0:5000` + local `W1_Abubakar`).
- **Laptop 2 (Ahmad):** Run `scripts\run_worker_ahmad.bat 192.168.137.1` (`W2_Ahmad`, 6 OpenMP threads).
- **Laptop 3 (Umer):** Run `scripts\run_worker_umer.bat 192.168.137.1` (`W3_Umer`, 4 OpenMP threads).
- **Live Fault-Tolerance Demo:** Press `Ctrl+C` on Umer's terminal mid-run. Master detects disconnect / 6 s heartbeat timeout, reassigns Umer's tasks to Abubakar and Ahmad, and verifies `0.00` exact match against `results\baseline_full\`.
