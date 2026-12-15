"""
Phase 3B — Network Latency (alpha) and Bandwidth (beta) Probe (bench/net_probe.py).

Measures real TCP round-trip latency alpha (using 200 tiny PING/PONG messages)
and sustained throughput / inverse bandwidth beta (using 10 x 1 MB BULK_TEST
messages) against a running CoBuy Master or a standalone probe server.

Usage:
  1. Standalone local test (1 laptop loopback):
     python -m bench.net_probe --self-test
  2. Live 2-laptop hotspot test:
     On Master (Abubakar): python -m bench.net_probe --server --port 5005
     On Worker (Ahmad/Umer): python -m bench.net_probe --client <MASTER_IP> --port 5005
"""

import argparse
import csv
import json
import socket
import threading
import time
from pathlib import Path

from config import RESULTS_DIR
from src.common.metrics import median_time
from src.common.protocol import recv_msg, send_msg


def run_probe_server(host: str, port: int, stop_event: threading.Event) -> None:
    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind((host, port))
    srv.listen(4)
    srv.settimeout(0.5)
    try:
        while not stop_event.is_set():
            try:
                conn, _ = srv.accept()
            except socket.timeout:
                continue
            conn.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            try:
                while not stop_event.is_set():
                    try:
                        msg, _, _ = recv_msg(conn)
                    except (ConnectionError, OSError):
                        break
                    mtype = msg.get("type")
                    if mtype == "PING":
                        send_msg(conn, {"type": "PONG"})
                    elif mtype == "BULK_TEST":
                        send_msg(conn, {"type": "BULK_ACK", "bytes": len(msg.get("data", ""))})
                    elif mtype == "STOP_PROBE":
                        stop_event.set()
                        break
            finally:
                conn.close()
    finally:
        srv.close()


def run_probe_client(host: str, port: int, pings: int = 200, bulk_mb: int = 1, bulk_iters: int = 10, label: str = "loopback") -> dict:
    sock = socket.create_connection((host, port), timeout=10.0)
    sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    try:
        # Warm-up
        for _ in range(5):
            send_msg(sock, {"type": "PING"})
            recv_msg(sock)

        # 1. Ping-pong latency alpha (one-way = RTT / 2)
        rtts = []
        for _ in range(pings):
            t0 = time.perf_counter()
            send_msg(sock, {"type": "PING"})
            recv_msg(sock)
            rtts.append(time.perf_counter() - t0)
        rtt_med_s = median_time(rtts)
        alpha_ms = (rtt_med_s / 2.0) * 1000.0

        # 2. Bulk transfer bandwidth (MB/s) and beta (s/MB)
        payload = "x" * (bulk_mb * 1024 * 1024)
        bulk_times = []
        bytes_sent = 0
        for _ in range(bulk_iters):
            t0 = time.perf_counter()
            n_s, _ = send_msg(sock, {"type": "BULK_TEST", "data": payload})
            recv_msg(sock)
            bulk_times.append(time.perf_counter() - t0)
            bytes_sent = n_s
        bulk_med_s = median_time(bulk_times)
        mb_transferred = bytes_sent / (1024 * 1024)
        bw_mbs = mb_transferred / bulk_med_s if bulk_med_s > 0 else 0.0
        beta_s_per_mb = 1.0 / bw_mbs if bw_mbs > 0 else 0.0

        # Predict T_comm for 24-partition SON (147 msgs, actual ~3 MB sparse or 27 MB upper bound)
        t_comm_27mb = 147 * (alpha_ms / 1000.0) + beta_s_per_mb * 27.0
        result = {
            "label": label,
            "target_host": host,
            "pings": pings,
            "rtt_median_ms": round(rtt_med_s * 1000.0, 4),
            "alpha_oneway_ms": round(alpha_ms, 4),
            "bulk_mb": round(mb_transferred, 3),
            "bulk_median_s": round(bulk_med_s, 5),
            "bandwidth_mb_per_s": round(bw_mbs, 2),
            "beta_s_per_mb": round(beta_s_per_mb, 6),
            "predicted_t_comm_27mb_s": round(t_comm_27mb, 4),
        }
    finally:
        sock.close()

    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    csv_path = RESULTS_DIR / f"net_probe_{label}.csv"
    with csv_path.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(result.keys()))
        w.writeheader()
        w.writerow(result)
    (RESULTS_DIR / f"net_probe_{label}.json").write_text(json.dumps(result, indent=2), encoding="utf-8")
    print(
        f"[NetProbe:{label}] alpha={result['alpha_oneway_ms']:.3f} ms | "
        f"bandwidth={result['bandwidth_mb_per_s']:.1f} MB/s | "
        f"beta={result['beta_s_per_mb']:.5f} s/MB | saved -> {csv_path}"
    )
    return result


def main():
    ap = argparse.ArgumentParser(description="Measure real TCP latency (alpha) and bandwidth (beta)")
    ap.add_argument("--self-test", action="store_true", help="Run loopback probe on 127.0.0.1")
    ap.add_argument("--server", action="store_true", help="Run probe server on 0.0.0.0")
    ap.add_argument("--client", default="", help="Master IP to probe")
    ap.add_argument("--port", type=int, default=5005)
    ap.add_argument("--label", default="hotspot", help="Output filename label")
    args = ap.parse_args()

    if args.self_test:
        stop = threading.Event()
        th = threading.Thread(target=run_probe_server, args=("127.0.0.1", args.port, stop), daemon=True)
        th.start()
        time.sleep(0.3)
        run_probe_client("127.0.0.1", args.port, label="loopback")
        stop.set()
        th.join(timeout=2.0)
    elif args.server:
        print(f"Probe server listening on 0.0.0.0:{args.port} (Ctrl+C to stop)...")
        stop = threading.Event()
        try:
            run_probe_server("0.0.0.0", args.port, stop)
        except KeyboardInterrupt:
            stop.set()
    elif args.client:
        run_probe_client(args.client, args.port, label=args.label)
    else:
        ap.print_help()


if __name__ == "__main__":
    main()
