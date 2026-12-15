# Three-Laptop Hotspot & Windows 11 Network Setup Guide

This guide connects **Abubakar (Master + Worker)**, **Muhammad Ahmad Ijaz (Worker 2)**, and **Muhammad Umer (Worker 3)** over a shared Mobile Hotspot or local Wi-Fi router (all running Windows 11).

---

## 1. Connect All Three Laptops to One LAN / Mobile Hotspot
- Turn on a **Mobile Hotspot** (phone) or local Wi-Fi router (university Wi-Fi often blocks laptop-to-laptop traffic with client isolation).
- Connect all 3 laptops to the same SSID.
- On **Abubakar's laptop (Master)**, open PowerShell and find the Master IPv4 address:
  ```powershell
  ipconfig
  ```
  Look for `Wireless LAN adapter Wi-Fi` -> `IPv4 Address` (for example, `192.168.43.10`). Let this be `<MASTER_IP>`.

## 2. Allow TCP Port 5000 on Master Windows Firewall (Run PowerShell as Administrator)
Run this once on **Abubakar's laptop (Master)**:
```powershell
New-NetFirewallRule -DisplayName "CoBuy Master Port 5000" -Direction Inbound -Protocol TCP -LocalPort 5000 -Action Allow
New-NetFirewallRule -DisplayName "CoBuy NetProbe Port 5005" -Direction Inbound -Protocol TCP -LocalPort 5005 -Action Allow
```

## 3. Verify Connectivity from Ahmad & Umer's Laptops
On **Ahmad** and **Umer** laptops:
```powershell
ping <MASTER_IP>
```
Confirm replies arrive (`TTL=...`, `0% loss`).

## 4. Prepare Code, OpenMP DLL, and Partitions on All 3 Laptops
On **Ahmad** and **Umer** laptops (one-time setup):
```powershell
git clone https://github.com/abubakar-51215/cobuy.git
cd cobuy
pip install -r requirements.txt
src\kernel\build.bat
```
Copy the 179 MB `data\partitions\` folder from Abubakar's laptop via USB into `cobuy\data\partitions\`.
Verify hardware and partitions on each laptop:
```powershell
python -m src.common.env_check
```

## 5. Measure Real Wi-Fi Latency ($\alpha$) and Bandwidth ($\beta$)
1. On **Abubakar (Master)**:
   ```powershell
   python -m bench.net_probe --server --port 5005
   ```
2. On **Ahmad** (and optionally **Umer**):
   ```powershell
   python -m bench.net_probe --client <MASTER_IP> --port 5005 --label hotspot_ahmad
   ```

## 6. Run the Live 3-Laptop Distributed SON Cluster
1. **Abubakar (Master terminal 1):**
   ```powershell
   python -m src.cluster.master --host 0.0.0.0 --port 5000 --out results/cluster_3laptops
   ```
   *(Or launch the GUI: `python -m src.gui.app` and select **Hotspot Master Only (0.0.0.0:5000)**.)*
2. **Abubakar (Worker terminal 2):**
   ```powershell
   python -m src.cluster.worker --master-host 127.0.0.1 --master-port 5000 --worker-id W1_Abubakar --threads 8
   ```
3. **Ahmad (MECHREVO — 6C/12T Ryzen):**
   ```powershell
   python -m src.cluster.worker --master-host <MASTER_IP> --master-port 5000 --worker-id W2_Ahmad --threads 8
   ```
4. **Umer (Dell Latitude 7400 — 4C/8T i7):**
   ```powershell
   python -m src.cluster.worker --master-host <MASTER_IP> --master-port 5000 --worker-id W3_Umer --threads 8
   ```

## 7. Verify 100% Exact Match Against Sequential Baseline
On **Abubakar (Master)** after completion:
```powershell
python -m tests.test_equal --ref results/baseline_full --cand results/cluster_3laptops
```
For strong scaling on 1, 2, and 3 laptops, run the same command with only W1 (1 laptop), W1+W2 (2 laptops), and W1+W2+W3 (3 laptops) — 5 repeats each — and use `--num-partitions 8` (1 laptop), `--num-partitions 16` (2 laptops), `--num-partitions 24` (3 laptops) for weak scaling.
