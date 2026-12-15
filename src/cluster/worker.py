"""
CoBuy Distributed Worker Node (src/cluster/worker.py).

Connects to the Master over TCP sockets (port 5000), sends periodic HEARTBEAT
messages from a dedicated background thread (every 2 s), dynamically pulls
Pass-1 and Pass-2 partition tasks, executes the native C++ OpenMP kernel
inside each laptop (default 8 threads, dynamic(1024)), and returns compact
JSON results.

Includes optional fault-injection flags (--fail-after-tasks, --delay-task-sec)
for repeatable automated fault-tolerance and duplicate-result testing.
"""

import argparse
import os
import platform
import socket
import threading
import time
from pathlib import Path
from typing import Dict, List, Optional, Tuple

import numpy as np

from config import (
    DEFAULT_MASTER_PORT,
    HEARTBEAT_INTERVAL_SEC,
    PARTITIONS_DIR,
)
from src.common.env_check import detect_hardware
from src.common.io import load_partition
from src.common.protocol import recv_msg, send_msg
from src.kernel.wrapper import (
    count_candidates_native,
    count_pairs_native,
    decode_frequent_pairs_from_tri,
)


def _heartbeat_thread_fn(
    master_host: str,
    master_port: int,
    worker_id: str,
    interval_s: float,
    stop_event: threading.Event,
    pause_event: threading.Event,
) -> None:
    """Dedicated heartbeat connection so long OpenMP kernels never block heartbeats."""
    sock: Optional[socket.socket] = None
    while not stop_event.is_set():
        if pause_event.is_set():
            if sock is not None:
                try:
                    sock.close()
                except Exception:
                    pass
                sock = None
            stop_event.wait(0.2)
            continue
        try:
            if sock is None:
                sock = socket.create_connection((master_host, master_port), timeout=3.0)
                sock.settimeout(3.0)
            send_msg(sock, {"type": "HEARTBEAT", "worker_id": worker_id})
            recv_msg(sock)
        except Exception:
            if sock is not None:
                try:
                    sock.close()
                except Exception:
                    pass
                sock = None
        stop_event.wait(interval_s)

    if sock is not None:
        try:
            sock.close()
        except Exception:
            pass


def run_worker(
    master_host: str,
    master_port: int = DEFAULT_MASTER_PORT,
    worker_id: str = "",
    partitions_dir: Path = PARTITIONS_DIR,
    num_threads: int = 8,
    schedule: str = "dynamic",
    chunk_size: int = 1024,
    heartbeat_interval: float = HEARTBEAT_INTERVAL_SEC,
    fail_after_tasks: int = 0,
    delay_on_task_num: int = 0,
    delay_sec: float = 0.0,
    demo_delay: float = 0.0,
    verbose: bool = True,
) -> Dict:
    hw = detect_hardware()
    if not worker_id:
        worker_id = f"{hw['hostname']}-{os.getpid()}"

    def log(msg: str) -> None:
        if verbose:
            print(f"[Worker {worker_id}] {msg}", flush=True)

    # Connect with retry so workers can start concurrently with the master
    sock = None
    for attempt in range(30):
        try:
            sock = socket.create_connection((master_host, master_port), timeout=10.0)
            sock.settimeout(30.0)
            break
        except OSError:
            time.sleep(0.25)
    if sock is None:
        raise ConnectionError(f"Could not connect to master at {master_host}:{master_port}")

    stop_hb = threading.Event()
    pause_hb = threading.Event()
    hb_thread = threading.Thread(
        target=_heartbeat_thread_fn,
        args=(master_host, master_port, worker_id, heartbeat_interval, stop_hb, pause_hb),
        daemon=True,
    )

    # Cache loaded partitions in RAM across Pass 1 -> Pass 2
    part_cache: Dict[int, Tuple[np.ndarray, np.ndarray]] = {}
    cand_singles: Optional[np.ndarray] = None
    cand_pairs: Optional[List[Tuple[int, int]]] = None
    tasks_done = 0
    total_compute_s = 0.0
    total_comm_s = 0.0
    total_bytes = 0

    try:
        # 1. REGISTER
        n_s, t_s = send_msg(
            sock,
            {
                "type": "REGISTER",
                "worker_id": worker_id,
                "hostname": hw["hostname"],
                "threads": num_threads,
                "physical_cores": hw["physical_cores"],
            },
        )
        reg_resp, n_r, t_r = recv_msg(sock)
        total_comm_s += t_s + t_r
        total_bytes += n_s + n_r
        log(f"Registered with master {master_host}:{master_port} (threads={num_threads})")

        hb_thread.start()

        # 2. Dynamic pull loop
        while True:
            n_s, t_s = send_msg(sock, {"type": "GET_TASK", "worker_id": worker_id})
            msg, n_r, t_r = recv_msg(sock)
            total_comm_s += t_s + t_r
            total_bytes += n_s + n_r

            mtype = msg.get("type")
            if mtype == "DONE":
                log(f"Received DONE. Finished {tasks_done} tasks (compute={total_compute_s:.3f}s).")
                break

            if mtype == "WAIT":
                time.sleep(float(msg.get("sleep_s", 0.15)))
                continue

            if mtype == "CANDIDATES":
                cand_singles = np.ascontiguousarray(msg["cand_singles"], dtype=np.int32)
                cand_pairs = [(int(a), int(b)) for a, b in msg["cand_pairs"]]
                log(f"Cached CANDIDATES: {len(cand_singles):,} items, {len(cand_pairs):,} pairs")
                continue

            if mtype == "TASK":
                task_id = str(msg["task_id"])
                pass_num = int(msg["pass_num"])
                part_id = int(msg["partition_id"])
                local_min = int(msg["local_min_count"])
                basket_cap = int(msg.get("basket_cap", 0))

                # Optional simulated crash mid-task (for automated fault testing)
                if fail_after_tasks > 0 and tasks_done >= fail_after_tasks:
                    log(f"SIMULATED CRASH before finishing {task_id} (after {tasks_done} tasks)!")
                    stop_hb.set()
                    sock.close()
                    return {"worker_id": worker_id, "crashed": True, "tasks_done": tasks_done}

                # Load partition (cached in RAM after Pass 1)
                t_l0 = time.perf_counter()
                if part_id not in part_cache:
                    part_path = Path(partitions_dir) / f"part_{part_id:02d}.npz"
                    part_cache[part_id] = load_partition(part_path, basket_cap=basket_cap)
                items, offsets = part_cache[part_id]
                t_load = time.perf_counter() - t_l0

                # Optional simulated pause past heartbeat timeout (for duplicate-result test)
                if delay_on_task_num > 0 and (tasks_done + 1) == delay_on_task_num and delay_sec > 0:
                    log(f"SIMULATED PAUSE on {task_id} for {delay_sec:.1f}s (pausing heartbeats)...")
                    pause_hb.set()
                    time.sleep(delay_sec)
                    pause_hb.clear()
                    log(f"Resumed after pause on {task_id}; sending late result...")

                if demo_delay > 0:
                    time.sleep(demo_delay)

                t_c0 = time.perf_counter()
                if pass_num == 1:
                    uniq_ids, counts = np.unique(items, return_counts=True)
                    freq_mask = counts >= local_min
                    local_freq_ids = np.ascontiguousarray(uniq_ids[freq_mask], dtype=np.int32)

                    if len(local_freq_ids) >= 2:
                        tri, _, _, _ = count_pairs_native(
                            items, offsets, local_freq_ids, num_threads, schedule, chunk_size
                        )
                        local_pairs = decode_frequent_pairs_from_tri(tri, local_freq_ids, local_min)
                    else:
                        local_pairs = {}
                    t_comp = time.perf_counter() - t_c0

                    result_payload = {
                        "type": "RESULT",
                        "worker_id": worker_id,
                        "task_id": task_id,
                        "pass_num": 1,
                        "partition_id": part_id,
                        "local_freq_items": local_freq_ids.tolist(),
                        "local_freq_pairs": [[a, b] for a, b in local_pairs.keys()],
                        "load_s": round(t_load, 5),
                        "compute_s": round(t_comp, 5),
                    }
                else:
                    assert cand_singles is not None and cand_pairs is not None
                    # Exact single counts for candidate items in this partition
                    if len(cand_singles) > 0 and len(items) > 0:
                        pos = np.searchsorted(cand_singles, items)
                        in_bounds = pos < len(cand_singles)
                        matched = in_bounds & (cand_singles[np.minimum(pos, len(cand_singles) - 1)] == items)
                        s_counts = np.bincount(pos[matched], minlength=len(cand_singles)).astype(np.int32)
                    else:
                        s_counts = np.zeros(len(cand_singles), dtype=np.int32)

                    p_counts, _ = count_candidates_native(items, offsets, cand_pairs, num_threads=num_threads)
                    t_comp = time.perf_counter() - t_c0

                    result_payload = {
                        "type": "RESULT",
                        "worker_id": worker_id,
                        "task_id": task_id,
                        "pass_num": 2,
                        "partition_id": part_id,
                        "single_counts": s_counts.tolist(),
                        "pair_counts": p_counts.tolist(),
                        "load_s": round(t_load, 5),
                        "compute_s": round(t_comp, 5),
                    }

                total_compute_s += t_comp
                n_s, t_s = send_msg(sock, result_payload)
                ack, n_r, t_r = recv_msg(sock)
                total_comm_s += t_s + t_r
                total_bytes += n_s + n_r
                tasks_done += 1

    except (ConnectionError, OSError) as exc:
        log(f"Connection ended: {exc}")
    finally:
        stop_hb.set()
        try:
            sock.close()
        except Exception:
            pass

    return {
        "worker_id": worker_id,
        "crashed": False,
        "tasks_done": tasks_done,
        "compute_s": round(total_compute_s, 4),
        "comm_s": round(total_comm_s, 4),
        "bytes_total": total_bytes,
    }


def main():
    ap = argparse.ArgumentParser(description="CoBuy Distributed Worker Node")
    ap.add_argument("--master-host", default="127.0.0.1")
    ap.add_argument("--master-port", type=int, default=DEFAULT_MASTER_PORT)
    ap.add_argument("--worker-id", default="")
    ap.add_argument("--partitions-dir", default=str(PARTITIONS_DIR))
    ap.add_argument("--threads", type=int, default=8)
    ap.add_argument("--schedule", choices=["static", "dynamic", "guided"], default="dynamic")
    ap.add_argument("--chunk-size", type=int, default=1024)
    ap.add_argument("--heartbeat-interval", type=float, default=HEARTBEAT_INTERVAL_SEC)
    ap.add_argument("--fail-after-tasks", type=int, default=0, help="Simulate worker crash after N tasks")
    ap.add_argument("--delay-on-task", type=int, default=0, help="Simulate pause on task N (duplicate test)")
    ap.add_argument("--delay-sec", type=float, default=0.0, help="Seconds to pause for duplicate test")
    ap.add_argument("--demo-delay", type=float, default=0.0, help="Optional pacing per task for live UI demo")
    args = ap.parse_args()

    run_worker(
        master_host=args.master_host,
        master_port=args.master_port,
        worker_id=args.worker_id,
        partitions_dir=Path(args.partitions_dir),
        num_threads=args.threads,
        schedule=args.schedule,
        chunk_size=args.chunk_size,
        heartbeat_interval=args.heartbeat_interval,
        fail_after_tasks=args.fail_after_tasks,
        delay_on_task_num=args.delay_on_task,
        delay_sec=args.delay_sec,
        demo_delay=args.demo_delay,
    )


if __name__ == "__main__":
    main()
