"""CoBuy Interactive Web Dashboard Server.

Zero external web dependencies (Python stdlib ThreadingHTTPServer).
Exposes live REST endpoints for:
  - Full 9-column REES46 2019-Oct.csv dataset profiling & raw event browser
  - 24-partition map & live per-partition cluster assignment grid
  - Interactive Execution Lab: Sequential (1T) vs C++ OpenMP Parallel (1/2/4/8T, static/dynamic/guided)
  - Live 3-node Distributed SON Cluster & Fault-Tolerance demo (with live Kill Worker 3)
  - Brand/Category/Price-enriched Market Basket Rules Explorer (6,712 product + 54 category rules)
  - Part 2 & Part 3 benchmark tables, figures, 3-laptop hotspot setup, and 45 viva flashcards

Usage:
    python -m src.web.server
    python -m src.web.server --port 8080 --no-browser
"""
from __future__ import annotations

import argparse
import csv
import json
import math
import re
import socket
import subprocess
import sys
import threading
import time
import urllib.parse
import webbrowser
from collections import Counter
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Dict, List, Optional

import numpy as np

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

import config
from src.baseline.sequential import mine_sequential_from_arrays
from src.common.io import build_rules, list_partition_paths, load_partition
from src.kernel.wrapper import concat_partitions, count_pairs_native, decode_frequent_pairs_from_tri
from tests.test_equal import compare_outputs

STATIC_DIR = Path(__file__).resolve().parent / "static"
RESULTS_DIR = PROJECT_ROOT / "results"
DOCS_DIR = PROJECT_ROOT / "docs"
FIGURES_DIR = DOCS_DIR / "figures"
PY = sys.executable

_CATALOG_CACHE: Optional[Dict[str, Dict[str, Any]]] = None
_SAMPLES_CACHE: Optional[List[Dict[str, Any]]] = None


def _read_json(path: Path) -> Any:
    if not path.exists():
        return {}
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return {}


def _read_csv_dicts(path: Path) -> List[Dict[str, str]]:
    if not path.exists():
        return []
    with path.open("r", encoding="utf-8", newline="") as f:
        return list(csv.DictReader(f))


def _get_catalog() -> Dict[str, Dict[str, Any]]:
    global _CATALOG_CACHE
    if _CATALOG_CACHE is None:
        data = _read_json(RESULTS_DIR / "product_catalog.json")
        _CATALOG_CACHE = data if isinstance(data, dict) else {}
    return _CATALOG_CACHE


def _get_samples() -> List[Dict[str, Any]]:
    global _SAMPLES_CACHE
    if _SAMPLES_CACHE is None:
        data = _read_json(RESULTS_DIR / "sample_events.json")
        _SAMPLES_CACHE = data if isinstance(data, list) else []
    return _SAMPLES_CACHE


def _get_local_ip() -> str:
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.connect(("8.8.8.8", 80))
        ip = s.getsockname()[0]
        s.close()
        return ip
    except Exception:
        return "127.0.0.1"


def _parse_viva_md() -> List[Dict[str, str]]:
    path = DOCS_DIR / "VIVA.md"
    if not path.exists():
        return []
    text = path.read_text(encoding="utf-8")
    sections = re.split(r"^##\s+", text, flags=re.MULTILINE)
    cards: List[Dict[str, str]] = []
    for sec in sections[1:]:
        lines = sec.splitlines()
        heading = lines[0].strip()
        if "Abubakar" in heading:
            owner = "Abubakar (233534)"
        elif "Ahmad" in heading:
            owner = "Ahmad (233566)"
        elif "Umer" in heading:
            owner = "Umer (233538)"
        else:
            continue
        body = "\n".join(lines[1:])
        matches = re.finditer(
            r"\*\*Q(\d+)\.\s*(.+?)\*\*\s*\n(.+?)(?=\n\*\*Q\d+\.|\Z)",
            body,
            flags=re.DOTALL,
        )
        for m in matches:
            ans = re.sub(r"\s+", " ", m.group(3)).strip()
            cards.append(
                {
                    "owner": owner,
                    "num": f"Q{m.group(1)}",
                    "question": m.group(2).strip(),
                    "answer": ans,
                }
            )
    return cards


def _enrich_product(pid: str) -> Dict[str, Any]:
    cat = _get_catalog()
    meta = cat.get(str(pid), {})
    brand = meta.get("brand") or "Unbranded"
    ccode = meta.get("category_code") or f"cat#{meta.get('category_id', '?')}"
    price = meta.get("price")
    label = f"{brand.title()} · {ccode.split('.')[-1]}"
    return {
        "brand": brand,
        "category_code": ccode,
        "category_id": meta.get("category_id", ""),
        "price": price,
        "label": label,
    }


class ExecutionLabController:
    """Runs live Sequential (1-core Python) or Shared-Memory OpenMP (C++ DLL) jobs
    on user-selected dataset partitions so users can directly compare execution
    strategies and inspect per-thread workload balance in real time.
    """

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.running = False
        self.current: Dict[str, Any] = {}
        self.history: List[Dict[str, Any]] = []

    def start(self, mode: str, num_partitions: int, threads: int, schedule: str) -> Dict[str, Any]:
        with self.lock:
            if self.running:
                return {"ok": False, "error": "An Execution Lab run is already in progress."}
            self.running = True
            self.current = {
                "mode": mode,
                "num_partitions": num_partitions,
                "threads": 1 if mode == "sequential" else threads,
                "schedule": "single-thread" if mode == "sequential" else schedule,
                "stage": "Loading binary partitions...",
                "progress_pct": 5,
                "started_at": time.perf_counter(),
                "error": None,
            }

        t = threading.Thread(
            target=self._run_worker,
            args=(mode, num_partitions, threads, schedule),
            daemon=True,
        )
        t.start()
        return {"ok": True}

    def _run_worker(self, mode: str, num_partitions: int, threads: int, schedule: str) -> None:
        t_start = time.perf_counter()
        try:
            all_paths = list_partition_paths(config.PARTITIONS_DIR)
            chosen_paths = all_paths[: max(1, min(num_partitions, len(all_paths)))]
            partitions = []
            total_baskets = 0
            total_items = 0
            t_load0 = time.perf_counter()
            for idx, p in enumerate(chosen_paths):
                items, offsets = load_partition(p)
                partitions.append((items, offsets))
                total_baskets += max(0, len(offsets) - 1)
                total_items += len(items)
                with self.lock:
                    self.current["stage"] = f"Loaded partition P{idx:02d} ({idx+1}/{len(chosen_paths)})"
                    self.current["progress_pct"] = int(5 + 20 * (idx + 1) / len(chosen_paths))
            load_s = time.perf_counter() - t_load0

            if mode == "sequential":
                with self.lock:
                    self.current["stage"] = f"Running 1-thread Sequential Python Apriori on {total_baskets:,} baskets..."
                    self.current["progress_pct"] = 40
                res = mine_sequential_from_arrays(partitions, support_ratio=config.DEFAULT_SUPPORT_RATIO)
                singles_s = float(res["timings"]["count_singles"])
                pairs_s = float(res["timings"]["count_pairs"])
                reduce_s = 0.0
                rules_s = float(res["timings"]["make_rules"])
                freq_items = res["frequent_items"]
                freq_pairs = res["frequent_pairs"]
                rules = res["rules"]
                pair_checks = int(res["pair_checks"])
                thread_work = [pair_checks]
            else:
                with self.lock:
                    self.current["stage"] = f"Counting frequent single products ({len(chosen_paths)} partitions)..."
                    self.current["progress_pct"] = 35
                t0 = time.perf_counter()
                single_counts: Counter = Counter()
                for items, _ in partitions:
                    if len(items):
                        u, c = np.unique(items, return_counts=True)
                        for pid, cnt in zip(u.tolist(), c.tolist()):
                            single_counts[pid] += cnt
                min_count = max(2, int(math.ceil(config.DEFAULT_SUPPORT_RATIO * total_baskets)))
                freq_items = {pid: cnt for pid, cnt in single_counts.items() if cnt >= min_count}
                singles_s = time.perf_counter() - t0

                with self.lock:
                    self.current["stage"] = f"Running C++ OpenMP ({threads}T, schedule={schedule}) on {total_baskets:,} baskets..."
                    self.current["progress_pct"] = 60
                all_items, all_offsets = concat_partitions(partitions)
                freq_ids = np.array(sorted(freq_items.keys()), dtype=np.int32)
                tri, twork, comp_s, red_s = count_pairs_native(
                    all_items,
                    all_offsets,
                    freq_ids,
                    num_threads=threads,
                    schedule=schedule,
                    chunk_size=1024,
                )
                pairs_s = float(comp_s)
                reduce_s = float(red_s)
                thread_work = [int(x) for x in twork.tolist()]
                pair_checks = sum(thread_work)

                with self.lock:
                    self.current["stage"] = "Extracting exact pairs & building rules..."
                    self.current["progress_pct"] = 90
                t_r0 = time.perf_counter()
                freq_pairs = decode_frequent_pairs_from_tri(tri, freq_ids, min_count)
                rules = build_rules(freq_items, freq_pairs, total_baskets)
                rules_s = time.perf_counter() - t_r0

            total_s = time.perf_counter() - t_start
            # Format top 8 mined rules with real Brand + Category + Price
            top_rules = []
            for ant, cons, sup, conf, lift in sorted(rules, key=lambda r: (-r[4], -r[2]))[:8]:
                ea = _enrich_product(str(ant))
                ec = _enrich_product(str(cons))
                top_rules.append(
                    {
                        "ant_id": int(ant),
                        "cons_id": int(cons),
                        "ant_label": ea["label"],
                        "ant_price": ea["price"],
                        "cons_label": ec["label"],
                        "cons_price": ec["price"],
                        "support": int(sup),
                        "confidence": round(float(conf), 4),
                        "lift": round(float(lift), 2),
                    }
                )

            # Check exactness against any previous run with same num_partitions
            exact_note = "Baseline recorded for this partition count"
            with self.lock:
                for prev in self.history:
                    if prev["num_partitions"] == len(chosen_paths):
                        same = (
                            prev["freq_items"] == len(freq_items)
                            and prev["freq_pairs"] == len(freq_pairs)
                            and prev["rules_count"] == len(rules)
                        )
                        exact_note = (
                            f"EXACT MATCH with {prev['label']} ({len(freq_items):,} items, {len(freq_pairs):,} pairs, {len(rules):,} rules)"
                            if same
                            else "Mismatch detected!"
                        )
                        break

                label = (
                    f"Sequential (1T)"
                    if mode == "sequential"
                    else f"OpenMP C++ ({threads}T, {schedule})"
                )
                entry = {
                    "id": len(self.history) + 1,
                    "mode": mode,
                    "label": label,
                    "num_partitions": len(chosen_paths),
                    "total_baskets": total_baskets,
                    "total_items": total_items,
                    "threads": 1 if mode == "sequential" else threads,
                    "schedule": "single-thread" if mode == "sequential" else schedule,
                    "load_s": round(load_s, 3),
                    "singles_s": round(singles_s, 3),
                    "pairs_s": round(pairs_s, 3),
                    "reduce_s": round(reduce_s, 3),
                    "rules_s": round(rules_s, 3),
                    "total_s": round(total_s, 3),
                    "compute_only_s": round(singles_s + pairs_s + reduce_s, 3),
                    "pair_checks": pair_checks,
                    "freq_items": len(freq_items),
                    "freq_pairs": len(freq_pairs),
                    "rules_count": len(rules),
                    "thread_work": thread_work,
                    "exact_note": exact_note,
                    "top_rules": top_rules,
                }
                self.history.insert(0, entry)
                self.history = self.history[:12]
                self.current = {**entry, "stage": "Completed!", "progress_pct": 100, "error": None}
                self.running = False
        except Exception as exc:
            with self.lock:
                self.current["stage"] = f"Error: {exc}"
                self.current["error"] = str(exc)
                self.running = False

    def status(self) -> Dict[str, Any]:
        with self.lock:
            cur = dict(self.current)
            if self.running and "started_at" in cur:
                cur["elapsed_s"] = round(time.perf_counter() - cur["started_at"], 2)
            cur.pop("started_at", None)
            return {
                "running": self.running,
                "current": cur,
                "history": list(self.history),
            }


class ClusterController:
    """Manages a live CoBuy SON cluster subprocess (Master + Workers) for the web UI."""

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.running = False
        self.mode = "local"
        self.master_proc: Optional[subprocess.Popen] = None
        self.worker_procs: Dict[str, subprocess.Popen] = {}
        self.status_file = RESULTS_DIR / "web_live_status.json"
        self.out_dir = RESULTS_DIR / "web_live_run"
        self.logs: List[str] = []
        self.started_at: float = 0.0
        self.verified_ok: Optional[bool] = None
        self.verified_msg: str = ""
        self.worker3_killed: bool = False

    def _append_log(self, line: str) -> None:
        with self.lock:
            self.logs.append(line)
            if len(self.logs) > 250:
                self.logs = self.logs[-250:]

    def start(self, mode: str, threads: int) -> Dict[str, Any]:
        with self.lock:
            if self.running:
                return {"ok": False, "error": "A cluster run is already in progress."}
            self.running = True
            self.mode = mode
            self.logs = []
            self.worker_procs = {}
            self.verified_ok = None
            self.verified_msg = ""
            self.worker3_killed = False
            self.started_at = time.perf_counter()

        if self.status_file.exists():
            try:
                self.status_file.unlink()
            except OSError:
                pass
        ckpt = PROJECT_ROOT / "checkpoints" / "web_live.json"
        if ckpt.exists():
            try:
                ckpt.unlink()
            except OSError:
                pass

        host = "127.0.0.1" if mode == "local" else "0.0.0.0"
        port = 5065 if mode == "local" else 5000

        m_cmd = [
            PY, "-m", "src.cluster.master",
            "--host", host,
            "--port", str(port),
            "--out", str(self.out_dir),
            "--checkpoint", str(ckpt),
            "--status-file", str(self.status_file),
        ]
        self._append_log(f"[WebUI] Launching Master on {host}:{port} (mode={mode}, threads/worker={threads})...")
        m_proc = subprocess.Popen(
            m_cmd, cwd=str(PROJECT_ROOT), stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True
        )
        with self.lock:
            self.master_proc = m_proc

        threading.Thread(target=self._watch_master, args=(m_proc,), daemon=True).start()
        threading.Thread(target=self._launch_workers, args=(mode, port, threads), daemon=True).start()
        return {"ok": True, "host": host, "port": port, "mode": mode}

    def _launch_workers(self, mode: str, port: int, threads: int) -> None:
        time.sleep(0.7)
        if not self.running:
            return
        worker_ids = ["W1_Abubakar", "W2_Ahmad", "W3_Umer"] if mode == "local" else ["W1_Abubakar_Master"]
        for wid in worker_ids:
            cmd = [
                PY, "-m", "src.cluster.worker",
                "--master-host", "127.0.0.1",
                "--master-port", str(port),
                "--worker-id", wid,
                "--threads", str(threads),
            ]
            p = subprocess.Popen(cmd, cwd=str(PROJECT_ROOT), stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            with self.lock:
                self.worker_procs[wid] = p
            self._append_log(f"[WebUI] Started {wid} (PID {p.pid}, {threads} OpenMP threads)")

    def _watch_master(self, m_proc: subprocess.Popen) -> None:
        if m_proc.stdout:
            for line in m_proc.stdout:
                self._append_log(line.rstrip())
        rc = m_proc.wait()

        with self.lock:
            workers = list(self.worker_procs.values())
        for p in workers:
            if p.poll() is None:
                try:
                    p.wait(timeout=3)
                except Exception:
                    p.kill()

        ok = False
        msg = f"Master exited with code {rc}"
        if rc == 0 and (RESULTS_DIR / "baseline_full" / "rules.csv").exists() and (self.out_dir / "rules.csv").exists():
            ok, msg = compare_outputs(RESULTS_DIR / "baseline_full", self.out_dir)
            self._append_log(f"[VERIFY] {'PASS' if ok else 'FAIL'}: {msg}")

        with self.lock:
            self.running = False
            self.verified_ok = ok
            self.verified_msg = msg

    def kill_worker3(self) -> Dict[str, Any]:
        with self.lock:
            p = self.worker_procs.get("W3_Umer")
            if not p or p.poll() is not None:
                return {"ok": False, "error": "Worker 3 is not currently running."}
            p.kill()
            self.worker3_killed = True
        self._append_log("!!! [FAULT INJECTED] KILLED W3_Umer LIVE — Watch Master detect & reassign tasks !!!")
        return {"ok": True}

    def stop(self) -> Dict[str, Any]:
        with self.lock:
            self.running = False
            mp = self.master_proc
            wps = list(self.worker_procs.values())
        if mp and mp.poll() is None:
            mp.terminate()
        for p in wps:
            if p.poll() is None:
                p.kill()
        self._append_log("[WebUI] Cluster stopped by user.")
        return {"ok": True}

    def status(self) -> Dict[str, Any]:
        snap = _read_json(self.status_file) if self.status_file.exists() else {}
        with self.lock:
            elapsed = round(time.perf_counter() - self.started_at, 2) if self.running else snap.get("elapsed_s", 0.0)
            return {
                "running": self.running,
                "mode": self.mode,
                "elapsed_s": elapsed,
                "current_pass": snap.get("current_pass", 1),
                "pass1_done": snap.get("pass1_done", 0),
                "pass1_total": snap.get("pass1_total", 24),
                "pass2_done": snap.get("pass2_done", 0),
                "pass2_total": snap.get("pass2_total", 24),
                "partitions": snap.get("partitions", []),
                "workers": snap.get("workers", {}),
                "failures": snap.get("failures", []),
                "duplicates_ignored": snap.get("duplicates_ignored", 0),
                "bytes_total": snap.get("bytes_total", 0),
                "worker3_killed": self.worker3_killed,
                "verified_ok": self.verified_ok,
                "verified_msg": self.verified_msg,
                "logs": list(self.logs[-80:]),
            }


CONTROLLER = ClusterController()
LAB = ExecutionLabController()


def build_dataset_payload() -> Dict[str, Any]:
    profile = _read_json(RESULTS_DIR / "dataset_rich_profile.json")
    partitions = _read_csv_dicts(RESULTS_DIR / "preprocessing_stats.csv")
    return {
        "profile": profile,
        "partitions": partitions,
    }


def query_events(
    event_type: str, brand: str, category: str, partition: str, q: str, limit: int
) -> Dict[str, Any]:
    samples = _get_samples()
    et = event_type.strip().lower()
    br = brand.strip().lower()
    cat = category.strip().lower()
    ql = q.strip().lower()
    pid_filter = int(partition) if partition.strip().isdigit() else None

    matched = []
    for row in samples:
        if et and et != "all" and row.get("event_type") != et:
            continue
        if br and br not in str(row.get("brand", "")).lower():
            continue
        if cat and cat not in str(row.get("category_code", "")).lower():
            continue
        if pid_filter is not None and int(row.get("partition_id", -1)) != pid_filter:
            continue
        if ql:
            hay = f"{row.get('product_id')} {row.get('brand')} {row.get('category_code')} {row.get('user_id')} {row.get('user_session')} {row.get('event_time')}".lower()
            if ql not in hay:
                continue
        matched.append(row)

    return {
        "total_samples": len(samples),
        "matched": len(matched),
        "rows": matched[:limit],
    }


def build_overview_payload() -> Dict[str, Any]:
    return {
        "local_ip": _get_local_ip(),
        "baseline": _read_json(RESULTS_DIR / "baseline_full" / "run_log.json"),
        "env_master": _read_json(RESULTS_DIR / "env_Abubakar.json"),
        "threads": _read_csv_dicts(RESULTS_DIR / "bench_threads_summary.csv"),
        "scheduling": _read_csv_dicts(RESULTS_DIR / "bench_scheduling_summary.csv"),
        "race": _read_csv_dicts(RESULTS_DIR / "bench_race_condition.csv"),
        "false_sharing": _read_csv_dicts(RESULTS_DIR / "bench_false_sharing_summary.csv"),
        "fault_tolerance": _read_csv_dicts(RESULTS_DIR / "bench_fault_tolerance.csv"),
        "scaling_strong": _read_csv_dicts(RESULTS_DIR / "bench_scaling_local_strong.csv"),
        "scaling_weak": _read_csv_dicts(RESULTS_DIR / "bench_scaling_local_weak.csv"),
        "pcy": _read_csv_dicts(RESULTS_DIR / "ext_pcy_comparison.csv"),
        "basket_cap": _read_csv_dicts(RESULTS_DIR / "ext_basket_cap.csv"),
        "category_summary": _read_json(RESULTS_DIR / "ext_category_summary.json"),
        "net_loopback": _read_json(RESULTS_DIR / "net_probe_loopback.json"),
        "viva": _parse_viva_md(),
        "figures": sorted(p.name for p in FIGURES_DIR.glob("*.png")) if FIGURES_DIR.exists() else [],
    }


def query_rules(rule_type: str, q: str, min_lift: float, limit: int) -> Dict[str, Any]:
    is_cat = rule_type == "category"
    path = (RESULTS_DIR / "ext_category_rules.csv") if is_cat else (RESULTS_DIR / "baseline_full" / "rules.csv")
    if not path.exists():
        return {"rows": [], "total": 0, "matched": 0}
    q_low = q.strip().lower()
    rows = []
    total = 0
    matched = 0
    with path.open("r", encoding="utf-8") as f:
        reader = csv.reader(f)
        next(reader, None)
        for r in reader:
            if len(r) < 5:
                continue
            total += 1
            ant, cons, sup, conf, lift = r[0], r[1], int(r[2]), float(r[3]), float(r[4])
            if lift < min_lift:
                continue
            if is_cat:
                if q_low and q_low not in ant.lower() and q_low not in cons.lower():
                    continue
                matched += 1
                if len(rows) < limit:
                    rows.append(
                        {
                            "antecedent": ant,
                            "consequent": cons,
                            "support": sup,
                            "confidence": round(conf, 4),
                            "lift": round(lift, 3),
                        }
                    )
            else:
                ea = _enrich_product(ant)
                ec = _enrich_product(cons)
                if q_low:
                    hay = f"{ant} {cons} {ea['brand']} {ea['category_code']} {ec['brand']} {ec['category_code']}".lower()
                    if q_low not in hay:
                        continue
                matched += 1
                if len(rows) < limit:
                    rows.append(
                        {
                            "antecedent": ant,
                            "consequent": cons,
                            "ant_brand": ea["brand"],
                            "ant_category": ea["category_code"],
                            "ant_price": ea["price"],
                            "cons_brand": ec["brand"],
                            "cons_category": ec["category_code"],
                            "cons_price": ec["price"],
                            "support": sup,
                            "confidence": round(conf, 4),
                            "lift": round(lift, 3),
                        }
                    )
    return {"rows": rows, "total": total, "matched": matched}


class CoBuyHandler(BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):
        return

    def _send_json(self, obj: Any, status: int = 200) -> None:
        raw = json.dumps(obj).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(raw)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(raw)

    def _send_file(self, path: Path, content_type: str) -> None:
        if not path.exists() or not path.is_file():
            self.send_error(HTTPStatus.NOT_FOUND, "File not found")
            return
        data = path.read_bytes()
        self.send_response(200)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def _read_json_body(self) -> Dict[str, Any]:
        length = int(self.headers.get("Content-Length", "0"))
        raw = self.rfile.read(length) if length > 0 else b"{}"
        try:
            return json.loads(raw.decode("utf-8"))
        except Exception:
            return {}

    def do_GET(self) -> None:
        parsed = urllib.parse.urlparse(self.path)
        path = parsed.path
        qs = urllib.parse.parse_qs(parsed.query)

        if path in ("/", "/index.html"):
            self._send_file(STATIC_DIR / "index.html", "text/html; charset=utf-8")
            return

        if path == "/api/overview":
            self._send_json(build_overview_payload())
            return

        if path == "/api/dataset":
            self._send_json(build_dataset_payload())
            return

        if path == "/api/events":
            et = qs.get("type", ["all"])[0]
            br = qs.get("brand", [""])[0]
            cat = qs.get("cat", [""])[0]
            part = qs.get("partition", [""])[0]
            q = qs.get("q", [""])[0]
            limit = int(qs.get("limit", ["60"])[0])
            self._send_json(query_events(et, br, cat, part, q, min(limit, 300)))
            return

        if path == "/api/rules":
            rtype = qs.get("type", ["product"])[0]
            q = qs.get("q", [""])[0]
            min_lift = float(qs.get("min_lift", ["0"])[0] or 0)
            limit = int(qs.get("limit", ["120"])[0])
            self._send_json(query_rules(rtype, q, min_lift, min(limit, 500)))
            return

        if path == "/api/lab/status":
            self._send_json(LAB.status())
            return

        if path == "/api/cluster/status":
            self._send_json(CONTROLLER.status())
            return

        if path.startswith("/figures/"):
            fname = Path(path).name
            self._send_file(FIGURES_DIR / fname, "image/png")
            return

        self.send_error(HTTPStatus.NOT_FOUND, "Not found")

    def do_POST(self) -> None:
        parsed = urllib.parse.urlparse(self.path)
        path = parsed.path
        body = self._read_json_body()

        if path == "/api/lab/run":
            mode = str(body.get("mode", "openmp"))
            num_parts = int(body.get("num_partitions", 4))
            threads = int(body.get("threads", 8))
            schedule = str(body.get("schedule", "dynamic"))
            self._send_json(LAB.start(mode, num_parts, threads, schedule))
            return

        if path == "/api/cluster/start":
            mode = str(body.get("mode", "local"))
            threads = int(body.get("threads", 2))
            self._send_json(CONTROLLER.start(mode, threads))
            return

        if path == "/api/cluster/kill":
            self._send_json(CONTROLLER.kill_worker3())
            return

        if path == "/api/cluster/stop":
            self._send_json(CONTROLLER.stop())
            return

        self.send_error(HTTPStatus.NOT_FOUND, "Not found")


def main() -> None:
    parser = argparse.ArgumentParser(description="CoBuy Interactive Web Dashboard")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8080)
    parser.add_argument("--no-browser", action="store_true")
    args = parser.parse_args()

    server = ThreadingHTTPServer((args.host, args.port), CoBuyHandler)
    url = f"http://{args.host}:{args.port}"
    print("=" * 68)
    print("  CoBuy Interactive Web Dashboard is LIVE!")
    print(f"  Open in browser: {url}")
    print("  Press Ctrl+C in this terminal to stop the server.")
    print("=" * 68, flush=True)

    if not args.no_browser:
        threading.Timer(0.6, lambda: webbrowser.open(url)).start()

    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nStopping CoBuy Web Dashboard...")
        CONTROLLER.stop()
        server.shutdown()


if __name__ == "__main__":
    main()
