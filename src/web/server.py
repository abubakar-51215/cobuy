"""CoBuy Interactive Web Dashboard Server.

Zero external web dependencies (Python stdlib ThreadingHTTPServer).
Exposes live REST endpoints for:
  - Full 9-column REES46 2019-Oct.csv dataset profiling & raw event browser
  - 24-partition map & live per-partition cluster assignment grid
  - Killable Execution Lab: Sequential (1T) vs C++ OpenMP Parallel (1/2/4/8T, static/dynamic/guided)
  - Live 3-node Distributed SON Cluster & Fault-Tolerance demo (kill ANY worker live, or Stop All)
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
import re
import socket
import subprocess
import sys
import threading
import time
import urllib.parse
import webbrowser
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Dict, List, Optional

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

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
            r"(?m)^(\d+)\.\s+\*\*(.+?)\*\*\s*\n(.+?)(?=\n\d+\.\s+\*\*|\n---|\Z)",
            body,
            flags=re.DOTALL,
        )
        for m in matches:
            q_txt = m.group(2).strip()
            ans = re.sub(r"\s+", " ", m.group(3)).strip()
            for old, new in [
                (r"\ge", ">="), (r"\le", "<="), (r"\alpha", "alpha"), (r"\beta", "beta"),
                (r"\lfloor", "floor("), (r"\rfloor", ")"), (r"\times", "x"), (r"\approx", "~"),
                (r"\text{", ""), (r"$", ""), ("`", ""),
            ]:
                q_txt = q_txt.replace(old, new)
                ans = ans.replace(old, new)
            ans = re.sub(r"([A-Za-z0-9_]+)\}", r"\1", ans)
            cards.append(
                {
                    "owner": owner,
                    "num": f"Q{m.group(1)}",
                    "question": q_txt,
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
    short_cat = ccode.split(".")[-1] if "." in ccode else ccode
    label = f"{brand.title()} · {short_cat}"
    return {
        "brand": brand,
        "category_code": ccode,
        "category_id": meta.get("category_id", ""),
        "price": price,
        "label": label,
    }


class ExecutionLabController:
    """Runs live Sequential or OpenMP C++ jobs in a killable OS subprocess."""

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.running = False
        self.cancelled = False
        self.proc: Optional[subprocess.Popen] = None
        self.status_file = RESULTS_DIR / "web_lab_status.json"
        self.result_file = RESULTS_DIR / "web_lab_result.json"
        self.started_at: float = 0.0
        self.current: Dict[str, Any] = {}
        self.history: List[Dict[str, Any]] = []

    def start(self, mode: str, num_partitions: int, threads: int, schedule: str) -> Dict[str, Any]:
        with self.lock:
            if self.running:
                return {"ok": False, "error": "An Execution Lab run is already active. Click Stop / Kill first."}
            self.running = True
            self.cancelled = False
            self.started_at = time.perf_counter()
            for p in (self.status_file, self.result_file):
                if p.exists():
                    try:
                        p.unlink()
                    except OSError:
                        pass
            self.current = {
                "mode": mode,
                "num_partitions": num_partitions,
                "threads": 1 if mode == "sequential" else threads,
                "schedule": "single-thread" if mode == "sequential" else schedule,
                "stage": "Launching process...",
                "progress_pct": 4,
                "error": None,
                "cancelled": False,
            }

        cmd = [
            PY, "-m", "src.web.lab_worker",
            "--mode", mode,
            "--num-partitions", str(num_partitions),
            "--threads", str(threads),
            "--schedule", schedule,
            "--status-file", str(self.status_file),
            "--result-file", str(self.result_file),
        ]
        proc = subprocess.Popen(cmd, cwd=str(PROJECT_ROOT), stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        with self.lock:
            self.proc = proc

        threading.Thread(target=self._watch, args=(proc,), daemon=True).start()
        return {"ok": True, "pid": proc.pid}

    def stop(self) -> Dict[str, Any]:
        with self.lock:
            proc = self.proc
            if not self.running or proc is None:
                return {"ok": False, "error": "No Execution Lab process is running."}
            self.cancelled = True
            self.running = False
            self.current["stage"] = "Stopped / killed by user."
            self.current["cancelled"] = True
            self.current["progress_pct"] = 0
        try:
            proc.kill()
        except Exception:
            pass
        return {"ok": True}

    def _watch(self, proc: subprocess.Popen) -> None:
        out_lines = []
        if proc.stdout:
            for line in proc.stdout:
                out_lines.append(line.rstrip())
        rc = proc.wait()

        with self.lock:
            was_cancelled = self.cancelled
        if was_cancelled:
            return

        if rc != 0 or not self.result_file.exists():
            err_msg = out_lines[-1] if out_lines else f"Process exited with code {rc}"
            with self.lock:
                self.current["stage"] = f"Error: {err_msg}"
                self.current["error"] = err_msg
                self.running = False
            return

        data = _read_json(self.result_file)
        # Enrich top_rules with brand, category, and price
        enriched_rules = []
        for r in data.get("top_rules", []):
            ea = _enrich_product(str(r["ant_id"]))
            ec = _enrich_product(str(r["cons_id"]))
            enriched_rules.append(
                {
                    **r,
                    "ant_label": ea["label"],
                    "ant_price": ea["price"],
                    "cons_label": ec["label"],
                    "cons_price": ec["price"],
                }
            )
        data["top_rules"] = enriched_rules

        mode = data["mode"]
        label = (
            "Sequential (1 Thread)"
            if mode == "sequential"
            else f"OpenMP C++ ({data['threads']}T · {data['schedule']})"
        )
        data["label"] = label

        with self.lock:
            exact_note = "Baseline recorded for this partition slice"
            for prev in self.history:
                if prev["num_partitions"] == data["num_partitions"]:
                    same = (
                        prev["freq_items"] == data["freq_items"]
                        and prev["freq_pairs"] == data["freq_pairs"]
                        and prev["rules_count"] == data["rules_count"]
                    )
                    if same:
                        ratio = prev["total_s"] / max(data["total_s"], 0.001)
                        spd_txt = (
                            f" · {ratio:.2f}x faster than {prev['label']}"
                            if ratio > 1.05
                            else f" · {(1/ratio):.2f}x slower than {prev['label']}"
                            if ratio < 0.95
                            else ""
                        )
                        exact_note = f"EXACT MATCH with {prev['label']}{spd_txt}"
                    else:
                        exact_note = "Mismatch detected!"
                    break
            data["exact_note"] = exact_note
            data["id"] = len(self.history) + 1
            self.history.insert(0, data)
            self.history = self.history[:12]
            self.current = {**data, "stage": "Completed!", "progress_pct": 100, "error": None, "cancelled": False}
            self.running = False

    def status(self) -> Dict[str, Any]:
        snap = _read_json(self.status_file) if self.status_file.exists() else {}
        with self.lock:
            cur = dict(self.current)
            if self.running:
                if snap.get("stage"):
                    cur["stage"] = snap["stage"]
                if "progress_pct" in snap:
                    cur["progress_pct"] = snap["progress_pct"]
                cur["elapsed_s"] = round(time.perf_counter() - self.started_at, 1)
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
        self.demo_pace = True
        self.master_proc: Optional[subprocess.Popen] = None
        self.worker_procs: Dict[str, subprocess.Popen] = {}
        self.killed_workers: List[str] = []
        self.status_file = RESULTS_DIR / "web_live_status.json"
        self.out_dir = RESULTS_DIR / "web_live_run"
        self.logs: List[str] = []
        self.started_at: float = 0.0
        self.verified_ok: Optional[bool] = None
        self.verified_msg: str = ""

    def _append_log(self, line: str) -> None:
        with self.lock:
            self.logs.append(line)
            if len(self.logs) > 250:
                self.logs = self.logs[-250:]

    def start(self, mode: str, threads: int, demo_pace: bool = True) -> Dict[str, Any]:
        with self.lock:
            if self.running:
                return {"ok": False, "error": "Cluster is already running. Click Stop All first."}
            self.running = True
            self.mode = mode
            self.demo_pace = demo_pace
            self.logs = []
            self.worker_procs = {}
            self.killed_workers = []
            self.verified_ok = None
            self.verified_msg = ""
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
        demo_delay = 0.45 if demo_pace else 0.0

        m_cmd = [
            PY, "-m", "src.cluster.master",
            "--host", host,
            "--port", str(port),
            "--out", str(self.out_dir),
            "--checkpoint", str(ckpt),
            "--status-file", str(self.status_file),
        ]
        pace_lbl = "Visual Demo Pace (easy to click Kill!)" if demo_pace else "Full Speed"
        self._append_log(f"[WebUI] Starting Master on {host}:{port} | {pace_lbl} | {threads} OpenMP threads/worker")
        m_proc = subprocess.Popen(
            m_cmd, cwd=str(PROJECT_ROOT), stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True
        )
        with self.lock:
            self.master_proc = m_proc

        threading.Thread(target=self._watch_master, args=(m_proc,), daemon=True).start()
        threading.Thread(target=self._launch_workers, args=(mode, port, threads, demo_delay), daemon=True).start()
        return {"ok": True, "host": host, "port": port, "mode": mode}

    def _launch_workers(self, mode: str, port: int, threads: int, demo_delay: float) -> None:
        time.sleep(0.55)
        with self.lock:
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
            if demo_delay > 0:
                cmd += ["--demo-delay", str(demo_delay)]
            p = subprocess.Popen(cmd, cwd=str(PROJECT_ROOT), stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            with self.lock:
                if not self.running:
                    p.kill()
                    return
                self.worker_procs[wid] = p
            self._append_log(f"[WebUI] Connected {wid} (PID {p.pid}, {threads} OpenMP threads)")

    def _watch_master(self, m_proc: subprocess.Popen) -> None:
        if m_proc.stdout:
            for line in m_proc.stdout:
                self._append_log(line.rstrip())
        rc = m_proc.wait()

        with self.lock:
            was_running = self.running
            workers = list(self.worker_procs.values())
        for p in workers:
            if p.poll() is None:
                try:
                    p.wait(timeout=2)
                except Exception:
                    p.kill()

        if not was_running:
            return

        ok = False
        msg = f"Master exited with code {rc}"
        if rc == 0 and (RESULTS_DIR / "baseline_full" / "rules.csv").exists() and (self.out_dir / "rules.csv").exists():
            ok, msg = compare_outputs(RESULTS_DIR / "baseline_full", self.out_dir)
            self._append_log(f"[VERIFY] {'PASS' if ok else 'FAIL'}: {msg}")

        with self.lock:
            self.running = False
            self.verified_ok = ok
            self.verified_msg = msg

    def kill_worker(self, worker_id: str = "W3_Umer") -> Dict[str, Any]:
        with self.lock:
            if not self.running:
                return {"ok": False, "error": "Cluster is not running."}
            alive_local = [wid for wid, p in self.worker_procs.items() if p.poll() is None]
            if len(alive_local) <= 1 and self.mode == "local":
                return {"ok": False, "error": "At least 1 worker must stay alive so tasks can finish! Use Stop All to abort the entire cluster."}
            p = self.worker_procs.get(worker_id)
            if not p or p.poll() is not None:
                return {"ok": False, "error": f"{worker_id} is not running locally (or already killed)."}
            try:
                p.kill()
            except Exception:
                pass
            if worker_id not in self.killed_workers:
                self.killed_workers.append(worker_id)
        self._append_log(f"!!! [FAULT INJECTED] KILLED {worker_id} LIVE — Master will detect failure & reassign its partitions !!!")
        return {"ok": True, "worker_id": worker_id}

    def stop(self) -> Dict[str, Any]:
        with self.lock:
            self.running = False
            mp = self.master_proc
            wps = list(self.worker_procs.values())
            self.verified_ok = None
            self.verified_msg = "Cluster stopped by user."
        if mp and mp.poll() is None:
            try:
                mp.kill()
            except Exception:
                pass
        for p in wps:
            if p.poll() is None:
                try:
                    p.kill()
                except Exception:
                    pass
        self._append_log("[WebUI] STOPPED ALL processes (Master + Workers killed cleanly).")
        return {"ok": True}

    def status(self) -> Dict[str, Any]:
        snap = _read_json(self.status_file) if self.status_file.exists() else {}
        with self.lock:
            elapsed = round(time.perf_counter() - self.started_at, 1) if self.running else snap.get("elapsed_s", 0.0)
            killable = [wid for wid, p in self.worker_procs.items() if p.poll() is None]
            return {
                "running": self.running,
                "mode": self.mode,
                "demo_pace": self.demo_pace,
                "elapsed_s": elapsed,
                "current_pass": snap.get("current_pass", 1),
                "pass1_done": snap.get("pass1_done", 0),
                "pass1_total": snap.get("pass1_total", 24),
                "pass2_done": snap.get("pass2_done", 0),
                "pass2_total": snap.get("pass2_total", 24),
                "partitions": snap.get("partitions", []),
                "workers": snap.get("workers", {}),
                "killable_workers": killable,
                "killed_workers": list(self.killed_workers),
                "failures": snap.get("failures", []),
                "duplicates_ignored": snap.get("duplicates_ignored", 0),
                "bytes_total": snap.get("bytes_total", 0),
                "verified_ok": self.verified_ok,
                "verified_msg": self.verified_msg,
                "logs": list(self.logs[-80:]),
            }


CONTROLLER = ClusterController()
LAB = ExecutionLabController()


def build_dataset_payload() -> Dict[str, Any]:
    return {
        "profile": _read_json(RESULTS_DIR / "dataset_rich_profile.json"),
        "partitions": _read_csv_dicts(RESULTS_DIR / "preprocessing_stats.csv"),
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
            self._send_json(
                query_events(
                    qs.get("type", ["all"])[0],
                    qs.get("brand", [""])[0],
                    qs.get("cat", [""])[0],
                    qs.get("partition", [""])[0],
                    qs.get("q", [""])[0],
                    min(int(qs.get("limit", ["40"])[0]), 300),
                )
            )
            return
        if path == "/api/rules":
            self._send_json(
                query_rules(
                    qs.get("type", ["product"])[0],
                    qs.get("q", [""])[0],
                    float(qs.get("min_lift", ["0"])[0] or 0),
                    min(int(qs.get("limit", ["100"])[0]), 500),
                )
            )
            return
        if path == "/api/lab/status":
            self._send_json(LAB.status())
            return
        if path == "/api/cluster/status":
            self._send_json(CONTROLLER.status())
            return
        if path.startswith("/figures/"):
            self._send_file(FIGURES_DIR / Path(path).name, "image/png")
            return

        self.send_error(HTTPStatus.NOT_FOUND, "Not found")

    def do_POST(self) -> None:
        parsed = urllib.parse.urlparse(self.path)
        path = parsed.path
        body = self._read_json_body()

        if path == "/api/lab/run":
            self._send_json(
                LAB.start(
                    str(body.get("mode", "openmp")),
                    int(body.get("num_partitions", 4)),
                    int(body.get("threads", 8)),
                    str(body.get("schedule", "dynamic")),
                )
            )
            return
        if path == "/api/lab/stop":
            self._send_json(LAB.stop())
            return
        if path == "/api/cluster/start":
            self._send_json(
                CONTROLLER.start(
                    str(body.get("mode", "local")),
                    int(body.get("threads", 2)),
                    bool(body.get("demo_pace", True)),
                )
            )
            return
        if path == "/api/cluster/kill":
            wid = str(body.get("worker_id", "W3_Umer"))
            self._send_json(CONTROLLER.kill_worker(wid))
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
        LAB.stop()
        CONTROLLER.stop()
        server.shutdown()


if __name__ == "__main__":
    main()
