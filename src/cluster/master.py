"""
CoBuy Distributed Master Node (src/cluster/master.py).

Coordinates the exact two-pass SON algorithm over plain TCP sockets (port 5000):
  - Accepts worker connections (REGISTER, GET_TASK, RESULT, HEARTBEAT).
  - Dispatches 24 Pass-1 tasks largest-partition-first, unions local candidates.
  - Synchronizes at the Pass-1 -> Pass-2 barrier, sends CANDIDATES once per worker.
  - Dispatches 24 Pass-2 tasks, sums exact global counts (first-result-wins).
  - Monitors worker heartbeats every 1 s; marks dead after timeout_sec (default 6 s)
    and reassigns RUNNING tasks back to PENDING.
  - Writes an atomic checkpoint after every finished task and supports --resume.
  - Logs separate computation time, communication time, network bytes, task
    distribution across workers, failures, and recovery overhead to run_log.json.
"""

import argparse
import json
import math
import socket
import threading
import time
from pathlib import Path
from typing import Dict, List, Optional, Set, Tuple

from config import (
    CHECKPOINT_DIR,
    DEFAULT_BASKET_CAP,
    DEFAULT_MASTER_HOST,
    DEFAULT_MASTER_PORT,
    DEFAULT_SUPPORT_RATIO,
    PARTITIONS_DIR,
    RESULTS_DIR,
    WORKER_TIMEOUT_SEC,
)
from src.cluster.checkpoint import load_checkpoint, save_checkpoint
from src.cluster.tasks import TaskManager
from src.common.env_check import detect_hardware
from src.common.io import (
    build_rules,
    list_partition_paths,
    load_metadata,
    write_frequent_items_csv,
    write_frequent_pairs_csv,
    write_rules_csv,
)
from src.common.protocol import recv_msg, send_msg


class CoBuyMaster:
    def __init__(
        self,
        host: str = DEFAULT_MASTER_HOST,
        port: int = DEFAULT_MASTER_PORT,
        partitions_dir: Path = PARTITIONS_DIR,
        out_dir: Path = RESULTS_DIR / "distributed_full",
        support_ratio: float = DEFAULT_SUPPORT_RATIO,
        num_partitions: int = 0,
        basket_cap: int = DEFAULT_BASKET_CAP,
        timeout_sec: float = WORKER_TIMEOUT_SEC,
        checkpoint_path: Optional[Path] = None,
        resume: bool = False,
        status_file: Optional[Path] = None,
        verbose: bool = True,
    ):
        self.host = host
        self.port = port
        self.partitions_dir = Path(partitions_dir)
        self.out_dir = Path(out_dir)
        self.support_ratio = support_ratio
        self.basket_cap = basket_cap
        self.timeout_sec = timeout_sec
        self.checkpoint_path = checkpoint_path or (CHECKPOINT_DIR / "master_checkpoint.json")
        self.resume = resume
        self.status_file = status_file
        self.verbose = verbose

        meta = load_metadata(self.partitions_dir)
        paths = list_partition_paths(self.partitions_dir, limit=num_partitions)
        if not paths:
            raise FileNotFoundError(f"No partitions found in {self.partitions_dir}")

        self.partition_ids = [int(p.stem.split("_")[1]) for p in paths]
        part_meta_map = {int(p["partition_id"]): p for p in meta["partitions"]}
        self.partition_weights = {pid: int(part_meta_map[pid]["total_pair_work"]) for pid in self.partition_ids}
        self.partition_baskets = {pid: int(part_meta_map[pid]["num_baskets"]) for pid in self.partition_ids}
        self.total_baskets = sum(self.partition_baskets.values())
        self.global_min_count = max(2, int(math.ceil(self.support_ratio * self.total_baskets)))

        self.tm = TaskManager(self.partition_ids, self.partition_weights, timeout_sec=self.timeout_sec)

        # SON aggregated state
        self.agg_lock = threading.Lock()
        self.ckpt_lock = threading.Lock()
        self.pass1_item_candidates: Set[int] = set()
        self.pass1_pair_candidates: Set[Tuple[int, int]] = set()
        self.cand_singles: List[int] = []
        self.cand_pairs: List[List[int]] = []
        self.global_single_counts: List[int] = []
        self.global_pair_counts: List[int] = []

        # Telemetry
        self.task_logs: List[Dict] = []
        self.bytes_sent_total = 0
        self.bytes_recv_total = 0
        self.comm_time_master_s = 0.0
        self.messages_count = 0
        self.run_start = 0.0
        self.pass1_end_rel_s = 0.0
        self.resumed_from_done = 0
        self._stop_event = threading.Event()
        self._server_sock: Optional[socket.socket] = None

        if self.resume:
            self._restore_from_checkpoint()

    def _log(self, msg: str) -> None:
        if self.verbose:
            rel = time.perf_counter() - self.run_start if self.run_start else 0.0
            print(f"[Master +{rel:6.2f}s] {msg}", flush=True)

    def _write_live_status(self) -> None:
        if not self.status_file:
            return
        snap = self.tm.progress_snapshot()
        snap["elapsed_s"] = round(time.perf_counter() - self.run_start, 2) if self.run_start else 0.0
        snap["bytes_total"] = self.bytes_sent_total + self.bytes_recv_total
        snap["done"] = self.tm.is_all_done()
        try:
            self.status_file.parent.mkdir(parents=True, exist_ok=True)
            tmp = self.status_file.with_suffix(".tmp")
            tmp.write_text(json.dumps(snap), encoding="utf-8")
            tmp.replace(self.status_file)
        except Exception:
            pass

    def _save_checkpoint(self) -> None:
        with self.ckpt_lock:
            with self.agg_lock:
                state = {
                    "support_ratio": self.support_ratio,
                    "total_baskets": self.total_baskets,
                    "global_min_count": self.global_min_count,
                    "partition_ids": self.partition_ids,
                    "task_state": self.tm.export_checkpoint_tasks(),
                    "pass1_item_candidates": sorted(self.pass1_item_candidates),
                    "pass1_pair_candidates": [[a, b] for a, b in sorted(self.pass1_pair_candidates)],
                    "cand_singles": self.cand_singles,
                    "cand_pairs": self.cand_pairs,
                    "global_single_counts": self.global_single_counts,
                    "global_pair_counts": self.global_pair_counts,
                    "task_logs": self.task_logs,
                }
            save_checkpoint(self.checkpoint_path, state)

    def _restore_from_checkpoint(self) -> None:
        data = load_checkpoint(self.checkpoint_path)
        if not data:
            self._log(f"No checkpoint found at {self.checkpoint_path}; starting fresh.")
            return
        self.tm.restore_checkpoint_tasks(data["task_state"])
        self.pass1_item_candidates = set(int(x) for x in data.get("pass1_item_candidates", []))
        self.pass1_pair_candidates = set((int(a), int(b)) for a, b in data.get("pass1_pair_candidates", []))
        self.cand_singles = [int(x) for x in data.get("cand_singles", [])]
        self.cand_pairs = [[int(a), int(b)] for a, b in data.get("cand_pairs", [])]
        self.global_single_counts = [int(x) for x in data.get("global_single_counts", [])]
        self.global_pair_counts = [int(x) for x in data.get("global_pair_counts", [])]
        self.task_logs = list(data.get("task_logs", []))
        snap = self.tm.progress_snapshot()
        self.resumed_from_done = snap["pass1_done"] + snap["pass2_done"]
        self._log(
            f"RESUMED from checkpoint: Pass 1 {snap['pass1_done']}/{snap['pass1_total']}, "
            f"Pass 2 {snap['pass2_done']}/{snap['pass2_total']} already DONE."
        )

    def _finalize_pass1_if_ready(self) -> None:
        if self.tm.current_pass == 1 and self.tm.pass_complete(1):
            with self.agg_lock:
                if self.tm.current_pass == 1:
                    self.cand_singles = sorted(self.pass1_item_candidates)
                    self.cand_pairs = [[a, b] for a, b in sorted(self.pass1_pair_candidates)]
                    self.global_single_counts = [0] * len(self.cand_singles)
                    self.global_pair_counts = [0] * len(self.cand_pairs)
                    self.pass1_end_rel_s = time.perf_counter() - self.run_start
                    self.tm.advance_to_pass2()
                    self._log(
                        f"PASS 1 BARRIER COMPLETE: {len(self.cand_singles):,} candidate items, "
                        f"{len(self.cand_pairs):,} candidate pairs -> starting Pass 2."
                    )

    def _record_comm(self, sent_b: int = 0, recv_b: int = 0, comm_s: float = 0.0) -> None:
        with self.agg_lock:
            self.bytes_sent_total += sent_b
            self.bytes_recv_total += recv_b
            self.comm_time_master_s += comm_s
            self.messages_count += 1

    def _heartbeat_monitor_loop(self) -> None:
        while not self._stop_event.is_set():
            time.sleep(0.5)
            events = self.tm.check_timeouts(self.run_start)
            for wid, requeued in events:
                self._log(f"FAILURE DETECTED: worker '{wid}' timed out! Re-queued tasks: {requeued}")
                self._write_live_status()
            if self.tm.is_all_done():
                self._stop_event.set()
                break

    def _handle_client(self, conn: socket.socket, addr) -> None:
        worker_id: Optional[str] = None
        sent_done = False
        conn.settimeout(self.timeout_sec + 2.0)
        try:
            while not self._stop_event.is_set():
                try:
                    msg, n_recv, t_recv = recv_msg(conn)
                except socket.timeout:
                    if self.tm.is_all_done():
                        break
                    continue
                except (ConnectionError, OSError):
                    break

                self._record_comm(recv_b=n_recv, comm_s=t_recv)
                mtype = msg.get("type")

                if mtype == "PING":
                    n_s, t_s = send_msg(conn, {"type": "PONG", "ts": time.perf_counter()})
                    self._record_comm(sent_b=n_s, comm_s=t_s)
                    continue

                if mtype == "BULK_TEST":
                    payload_len = len(msg.get("data", ""))
                    n_s, t_s = send_msg(conn, {"type": "BULK_ACK", "bytes": payload_len})
                    self._record_comm(sent_b=n_s, comm_s=t_s)
                    continue

                if mtype == "REGISTER":
                    worker_id = str(msg["worker_id"])
                    self.tm.register_worker(
                        worker_id=worker_id,
                        hostname=str(msg.get("hostname", addr[0])),
                        threads=int(msg.get("threads", 4)),
                        physical_cores=int(msg.get("physical_cores", 4)),
                    )
                    self._log(
                        f"Worker registered: {worker_id} ({msg.get('hostname')}, "
                        f"{msg.get('physical_cores')}C / {msg.get('threads')}T)"
                    )
                    n_s, t_s = send_msg(
                        conn,
                        {
                            "type": "REGISTERED",
                            "global_min_count": self.global_min_count,
                            "total_baskets": self.total_baskets,
                            "basket_cap": self.basket_cap,
                        },
                    )
                    self._record_comm(sent_b=n_s, comm_s=t_s)
                    self._write_live_status()

                elif mtype == "HEARTBEAT":
                    hb_wid = str(msg.get("worker_id", worker_id or ""))
                    if hb_wid:
                        self.tm.record_heartbeat(hb_wid)
                    n_s, t_s = send_msg(conn, {"type": "HB_ACK"})
                    self._record_comm(sent_b=n_s, comm_s=t_s)

                elif mtype == "GET_TASK":
                    req_wid = str(msg.get("worker_id", worker_id or ""))
                    if not req_wid:
                        break
                    # If Pass 2 has started and this worker does not have CANDIDATES yet, send once
                    if self.tm.needs_candidates(req_wid):
                        with self.agg_lock:
                            cand_payload = {
                                "type": "CANDIDATES",
                                "cand_singles": self.cand_singles,
                                "cand_pairs": self.cand_pairs,
                            }
                        n_s, t_s = send_msg(conn, cand_payload)
                        self._record_comm(sent_b=n_s, comm_s=t_s)
                        self.tm.mark_candidates_sent(req_wid)
                        self._log(
                            f"Sent CANDIDATES to {req_wid} ({n_s / 1024:.1f} KB: "
                            f"{len(self.cand_singles):,} items, {len(self.cand_pairs):,} pairs)"
                        )
                        continue

                    action, task = self.tm.get_next_task(req_wid)
                    if action == "TASK" and task is not None:
                        n_i = self.partition_baskets[task.partition_id]
                        local_min = max(1, int(math.floor(self.global_min_count * (n_i / self.total_baskets))))
                        n_s, t_s = send_msg(
                            conn,
                            {
                                "type": "TASK",
                                "task_id": task.task_id,
                                "pass_num": task.pass_num,
                                "partition_id": task.partition_id,
                                "local_min_count": local_min,
                                "basket_cap": self.basket_cap,
                            },
                        )
                        self._record_comm(sent_b=n_s, comm_s=t_s)
                    elif action == "WAIT":
                        n_s, t_s = send_msg(conn, {"type": "WAIT", "sleep_s": 0.15})
                        self._record_comm(sent_b=n_s, comm_s=t_s)
                    else:
                        sent_done = True
                        n_s, t_s = send_msg(conn, {"type": "DONE"})
                        self._record_comm(sent_b=n_s, comm_s=t_s)
                        break

                elif mtype == "RESULT":
                    res_wid = str(msg.get("worker_id", worker_id or ""))
                    task_id = str(msg["task_id"])
                    pass_num = int(msg["pass_num"])
                    part_id = int(msg["partition_id"])

                    accepted = self.tm.mark_task_done(task_id, res_wid)
                    if not accepted:
                        self._log(f"DUPLICATE RESULT IGNORED for {task_id} from {res_wid} (already DONE)")
                        n_s, t_s = send_msg(conn, {"type": "RESULT_ACK", "accepted": False})
                        self._record_comm(sent_b=n_s, comm_s=t_s)
                        continue

                    t_merge0 = time.perf_counter()
                    with self.agg_lock:
                        if pass_num == 1:
                            for pid in msg["local_freq_items"]:
                                self.pass1_item_candidates.add(int(pid))
                            for a, b in msg["local_freq_pairs"]:
                                self.pass1_pair_candidates.add((int(a), int(b)))
                        else:
                            sc = msg["single_counts"]
                            pc = msg["pair_counts"]
                            for i, val in enumerate(sc):
                                self.global_single_counts[i] += int(val)
                            for i, val in enumerate(pc):
                                self.global_pair_counts[i] += int(val)

                        t_merge = time.perf_counter() - t_merge0
                        self.task_logs.append(
                            {
                                "task_id": task_id,
                                "pass_num": pass_num,
                                "partition_id": part_id,
                                "worker_id": res_wid,
                                "load_s": float(msg.get("load_s", 0.0)),
                                "compute_s": float(msg.get("compute_s", 0.0)),
                                "merge_s": round(t_merge, 5),
                                "result_bytes": n_recv,
                            }
                        )

                    self._finalize_pass1_if_ready()
                    self._save_checkpoint()
                    self._write_live_status()

                    snap = self.tm.progress_snapshot()
                    if pass_num == 1:
                        self._log(
                            f"Pass 1 {task_id} DONE by {res_wid} "
                            f"({snap['pass1_done']}/{snap['pass1_total']}, comp={msg.get('compute_s', 0):.3f}s)"
                        )
                    else:
                        self._log(
                            f"Pass 2 {task_id} DONE by {res_wid} "
                            f"({snap['pass2_done']}/{snap['pass2_total']}, comp={msg.get('compute_s', 0):.3f}s)"
                        )

                    n_s, t_s = send_msg(conn, {"type": "RESULT_ACK", "accepted": True})
                    self._record_comm(sent_b=n_s, comm_s=t_s)

                    if self.tm.is_all_done():
                        sent_done = True
                        self._stop_event.set()
                        break

        finally:
            try:
                conn.close()
            except Exception:
                pass
            if worker_id and not sent_done and not self.tm.is_all_done():
                requeued = self.tm.mark_worker_dead(worker_id, "socket_closed", self.run_start)
                if requeued:
                    self._log(f"FAILURE DETECTED: worker '{worker_id}' disconnected! Re-queued: {requeued}")
                    self._write_live_status()

    def run(self) -> Dict:
        self.run_start = time.perf_counter()
        self._write_live_status()

        # If checkpoint already had everything done, finalize directly
        if not self.tm.is_all_done():
            srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            srv.bind((self.host, self.port))
            srv.listen(32)
            srv.settimeout(0.5)
            self._server_sock = srv

            self._log(
                f"Listening on {self.host}:{self.port} | Partitions={len(self.partition_ids)} "
                f"| Baskets={self.total_baskets:,} | Global min_count={self.global_min_count:,}"
            )

            mon_thread = threading.Thread(target=self._heartbeat_monitor_loop, daemon=True)
            mon_thread.start()

            client_threads: List[threading.Thread] = []
            try:
                while not self._stop_event.is_set():
                    try:
                        conn, addr = srv.accept()
                    except socket.timeout:
                        continue
                    except OSError:
                        break
                    th = threading.Thread(target=self._handle_client, args=(conn, addr), daemon=True)
                    th.start()
                    client_threads.append(th)
            finally:
                self._stop_event.set()
                try:
                    srv.close()
                except Exception:
                    pass
                for th in client_threads:
                    th.join(timeout=2.0)

        # Final global aggregation, rule generation, and canonical output writing
        t_final0 = time.perf_counter()
        frequent_items = {
            pid: cnt
            for pid, cnt in zip(self.cand_singles, self.global_single_counts)
            if cnt >= self.global_min_count
        }
        frequent_pairs = {
            (pair[0], pair[1]): cnt
            for pair, cnt in zip(self.cand_pairs, self.global_pair_counts)
            if cnt >= self.global_min_count
        }
        rules = build_rules(frequent_items, frequent_pairs, self.total_baskets)

        self.out_dir.mkdir(parents=True, exist_ok=True)
        write_frequent_items_csv(self.out_dir / "frequent_items.csv", frequent_items)
        write_frequent_pairs_csv(self.out_dir / "frequent_pairs.csv", frequent_pairs)
        write_rules_csv(self.out_dir / "rules.csv", rules)
        t_final = time.perf_counter() - t_final0

        total_wall = time.perf_counter() - self.run_start
        sum_worker_compute = sum(x["compute_s"] for x in self.task_logs)
        sum_worker_load = sum(x["load_s"] for x in self.task_logs)
        sum_master_merge = sum(x["merge_s"] for x in self.task_logs)
        snap = self.tm.progress_snapshot()

        summary = {
            "mode": "distributed_son_tcp",
            "host": self.host,
            "port": self.port,
            "partitions_used": len(self.partition_ids),
            "basket_cap": self.basket_cap,
            "total_baskets": self.total_baskets,
            "support_ratio": self.support_ratio,
            "global_min_count": self.global_min_count,
            "candidate_items_pass1": len(self.cand_singles),
            "candidate_pairs_pass1": len(self.cand_pairs),
            "frequent_items_count": len(frequent_items),
            "frequent_pairs_count": len(frequent_pairs),
            "rules_count": len(rules),
            "resumed_from_done_tasks": self.resumed_from_done,
            "timings_sec": {
                "total_wall": round(total_wall, 4),
                "pass1_wall": round(self.pass1_end_rel_s, 4),
                "pass2_wall": round(max(0.0, total_wall - self.pass1_end_rel_s - t_final), 4),
                "final_rules_write": round(t_final, 4),
                "sum_worker_load": round(sum_worker_load, 4),
                "sum_worker_compute": round(sum_worker_compute, 4),
                "sum_master_merge": round(sum_master_merge, 4),
                "master_comm_io": round(self.comm_time_master_s, 4),
            },
            "communication": {
                "messages_total": self.messages_count,
                "bytes_sent": self.bytes_sent_total,
                "bytes_recv": self.bytes_recv_total,
                "bytes_total": self.bytes_sent_total + self.bytes_recv_total,
                "mb_total": round((self.bytes_sent_total + self.bytes_recv_total) / (1024 * 1024), 3),
                "comm_share_pct": round((self.comm_time_master_s / total_wall * 100.0) if total_wall > 0 else 0.0, 2),
            },
            "workers": snap["workers"],
            "failures": snap["failures"],
            "duplicates_ignored": snap["duplicates_ignored"],
            "task_logs": self.task_logs,
            "hardware": detect_hardware(),
        }
        (self.out_dir / "run_log.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
        self._write_live_status()
        self._log(
            f"JOB COMPLETE in {total_wall:.3f} s | Items={len(frequent_items):,} | "
            f"Pairs={len(frequent_pairs):,} | Rules={len(rules):,} | "
            f"Traffic={summary['communication']['mb_total']:.2f} MB | Failures={len(snap['failures'])}"
        )
        return summary


def main():
    ap = argparse.ArgumentParser(description="CoBuy Distributed Master Node")
    ap.add_argument("--host", default=DEFAULT_MASTER_HOST)
    ap.add_argument("--port", type=int, default=DEFAULT_MASTER_PORT)
    ap.add_argument("--partitions-dir", default=str(PARTITIONS_DIR))
    ap.add_argument("--out", default=str(RESULTS_DIR / "distributed_full"))
    ap.add_argument("--support", type=float, default=DEFAULT_SUPPORT_RATIO)
    ap.add_argument("--num-partitions", type=int, default=0)
    ap.add_argument("--basket-cap", type=int, default=DEFAULT_BASKET_CAP)
    ap.add_argument("--timeout", type=float, default=WORKER_TIMEOUT_SEC)
    ap.add_argument("--checkpoint", default=str(CHECKPOINT_DIR / "master_checkpoint.json"))
    ap.add_argument("--resume", action="store_true", help="Resume unfinished tasks from checkpoint")
    ap.add_argument("--status-file", default="", help="Optional JSON path for live GUI progress")
    args = ap.parse_args()

    master = CoBuyMaster(
        host=args.host,
        port=args.port,
        partitions_dir=Path(args.partitions_dir),
        out_dir=Path(args.out),
        support_ratio=args.support,
        num_partitions=args.num_partitions,
        basket_cap=args.basket_cap,
        timeout_sec=args.timeout,
        checkpoint_path=Path(args.checkpoint),
        resume=args.resume,
        status_file=Path(args.status_file) if args.status_file else None,
    )
    master.run()


if __name__ == "__main__":
    main()
