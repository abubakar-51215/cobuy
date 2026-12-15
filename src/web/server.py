"""
CoBuy Web Dashboard Server (src/web/server.py).

Starts a local HTTP server (default http://127.0.0.1:8080) and opens the
interactive multi-page CoBuy Web Application in your browser. Connects
directly to the real C++ OpenMP + TCP SON Master/Worker cluster, measured
CSV results, matplotlib figures, and viva flashcards.

Usage:
  python -m src.web.server
  python -m src.web.server --port 8080 --no-browser
"""

import argparse
import csv
import json
import mimetypes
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
from typing import Any, Dict, List

from config import CHECKPOINT_DIR, DEFAULT_MASTER_PORT, PROJECT_ROOT, RESULTS_DIR
from tests.test_equal import compare_outputs

PY = sys.executable
STATIC_DIR = Path(__file__).resolve().parent / "static"
FIGURES_DIR = PROJECT_ROOT / "docs" / "figures"


def _read_csv_dicts(path: Path) -> List[Dict[str, str]]:
    if not path.exists():
        return []
    with path.open("r", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def _read_json(path: Path) -> Any:
    if not path.exists():
        return {}
    return json.loads(path.read_text(encoding="utf-8"))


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
    viva_path = PROJECT_ROOT / "docs" / "VIVA.md"
    if not viva_path.exists():
        return []
    text = viva_path.read_text(encoding="utf-8")
    items: List[Dict[str, str]] = []
    current_owner = "General"
    lines = text.splitlines()
    i = 0
    while i < len(lines):
        line = lines[i].strip()
        if line.startswith("## Part A"):
            current_owner = "Ahmad (Data & Scaling)"
        elif line.startswith("## Part B"):
            current_owner = "Abubakar (OpenMP & Kernel)"
        elif line.startswith("## Part C"):
            current_owner = "Umer (Cluster & Faults)"
        m = re.match(r"^\d+\.\s+\*\*(.+?)\*\*\s*$", line)
        if m:
            q = m.group(1).strip()
            ans_lines = []
            i += 1
            while i < len(lines) and lines[i].strip() and not re.match(r"^\d+\.\s+\*\*", lines[i].strip()) and not lines[i].startswith("## "):
                ans_lines.append(lines[i].strip())
                i += 1
            items.append({"owner": current_owner, "question": q, "answer": " ".join(ans_lines)})
            continue
        i += 1
    return items


class ClusterController:
    """Thread-safe controller managing live Master + Worker subprocesses for the web UI."""

    def __init__(self):
        self.lock = threading.Lock()
        self.master_proc = None
        self.worker_procs: Dict[str, subprocess.Popen] = {}
        self.logs: List[str] = []
        self.running = False
        self.mode = "idle"
        self.started_at = 0.0
        self.verified_ok = None
        self.verified_msg = ""
        self.worker3_killed = False
        self.status_file = RESULTS_DIR / "web_live_status.json"
        self.out_dir = RESULTS_DIR / "web_live_run"

    def _append_log(self, line: str) -> None:
        with self.lock:
            self.logs.append(line)
            if len(self.logs) > 200:
                self.logs = self.logs[-200:]

    def start(self, mode: str = "local", threads: int = 2) -> Dict[str, Any]:
        with self.lock:
            if self.running:
                return {"ok": False, "error": "Cluster is already running."}
            self.running = True
            self.mode = mode
            self.logs = []
            self.verified_ok = None
            self.verified_msg = ""
            self.worker3_killed = False
            self.started_at = time.perf_counter()
            self.worker_procs = {}

        port = 5065 if mode == "local" else DEFAULT_MASTER_PORT
        host = "127.0.0.1" if mode == "local" else "0.0.0.0"

        ckpt = CHECKPOINT_DIR / "web_live_ckpt.json"
        if ckpt.exists():
            ckpt.unlink()
        if self.status_file.exists():
            self.status_file.unlink()
        self.out_dir.mkdir(parents=True, exist_ok=True)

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
                "pass1_done": snap.get("pass1_done", 0),
                "pass1_total": snap.get("pass1_total", 24),
                "pass2_done": snap.get("pass2_done", 0),
                "pass2_total": snap.get("pass2_total", 24),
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
    return {"rows": rows, "total": total, "matched": matched}


class CoBuyHandler(BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):
        return  # Keep terminal output clean

    def _send_json(self, data: Any, status: int = HTTPStatus.OK) -> None:
        body = json.dumps(data).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def _send_file(self, path: Path) -> None:
        if not path.exists() or not path.is_file():
            self.send_error(HTTPStatus.NOT_FOUND, "File not found")
            return
        mime, _ = mimetypes.guess_type(str(path))
        data = path.read_bytes()
        self.send_response(HTTPStatus.OK)
        self.send_header("Content-Type", mime or "application/octet-stream")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        parsed = urllib.parse.urlparse(self.path)
        path = parsed.path
        qs = urllib.parse.parse_qs(parsed.query)

        if path in ("/", "/index.html"):
            return self._send_file(STATIC_DIR / "index.html")
        if path.startswith("/figures/"):
            fname = Path(path.replace("/figures/", "")).name
            return self._send_file(FIGURES_DIR / fname)
        if path == "/api/overview":
            return self._send_json(build_overview_payload())
        if path == "/api/cluster/status":
            return self._send_json(CONTROLLER.status())
        if path == "/api/rules":
            rtype = qs.get("type", ["category"])[0]
            q = qs.get("q", [""])[0]
            min_lift = float(qs.get("min_lift", ["0"])[0] or 0)
            limit = min(300, int(qs.get("limit", ["120"])[0] or 120))
            return self._send_json(query_rules(rtype, q, min_lift, limit))

        self.send_error(HTTPStatus.NOT_FOUND, "Not found")

    def do_POST(self):
        parsed = urllib.parse.urlparse(self.path)
        length = int(self.headers.get("Content-Length", "0") or 0)
        raw = self.rfile.read(length) if length > 0 else b"{}"
        try:
            body = json.loads(raw.decode("utf-8")) if raw else {}
        except Exception:
            body = {}

        if parsed.path == "/api/cluster/start":
            mode = str(body.get("mode", "local"))
            threads = int(body.get("threads", 2))
            return self._send_json(CONTROLLER.start(mode=mode, threads=threads))
        if parsed.path == "/api/cluster/kill":
            return self._send_json(CONTROLLER.kill_worker3())
        if parsed.path == "/api/cluster/stop":
            return self._send_json(CONTROLLER.stop())

        self.send_error(HTTPStatus.NOT_FOUND, "Unknown endpoint")


def main():
    ap = argparse.ArgumentParser(description="CoBuy Interactive Web Dashboard")
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=8080)
    ap.add_argument("--no-browser", action="store_true")
    args = ap.parse_args()

    url = f"http://{args.host}:{args.port}"
    server = ThreadingHTTPServer((args.host, args.port), CoBuyHandler)
    print(f"=== CoBuy Web Dashboard running at {url} ===")
    print("Press Ctrl+C to stop.")
    if not args.no_browser:
        threading.Timer(0.6, lambda: webbrowser.open(url)).start()
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nShutting down CoBuy Web Dashboard...")
    finally:
        CONTROLLER.stop()
        server.server_close()


if __name__ == "__main__":
    main()
