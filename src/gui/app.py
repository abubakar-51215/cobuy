"""
CoBuy Live Cluster Control Center & Market Basket Explorer GUI (src/gui/app.py).

A self-contained Tkinter desktop interface for demonstrating CoBuy live:
  Tab 1 — Live Cluster & Fault-Tolerance Demo:
          Start Master + 3 Workers (Local Demo or 3-Laptop Hotspot Master),
          watch live Pass-1 / Pass-2 progress bars, worker heartbeat status,
          click "Kill Worker Live" to trigger real fault recovery, and verify
          100% exact match against the sequential baseline.
  Tab 2 — Rules Explorer:
          Browse, search, and filter both Product-Level Rules (6,712 rules)
          and Category-Level Rules (readable category_code associations).
  Tab 3 — Benchmarks & Charts:
          View all measured Part 2 & Part 3 matplotlib figures and summary stats.

Usage:
  python -m src.gui.app
"""

import csv
import json
import subprocess
import sys
import threading
import time
import tkinter as tk
from pathlib import Path
from tkinter import messagebox, ttk

from PIL import Image, ImageTk

from config import CHECKPOINT_DIR, DEFAULT_MASTER_PORT, PROJECT_ROOT, RESULTS_DIR
from tests.test_equal import compare_outputs

PY = sys.executable


class CoBuyGUI(tk.Tk):
    def __init__(self):
        super().__init__()
        self.title("CoBuy — Parallel & Distributed Market Basket Analysis (CS-426)")
        self.geometry("1120x740")
        self.minsize(980, 660)
        self.configure(bg="#0f172a")

        self.master_proc = None
        self.worker_procs = {}
        self.status_file = RESULTS_DIR / "gui_live_status.json"
        self.out_dir = RESULTS_DIR / "gui_live_run"
        self.running = False
        self.current_photo = None

        self._configure_styles()
        self._build_header()
        self._build_tabs()
        self.protocol("WM_DELETE_WINDOW", self._on_close)

    def _configure_styles(self):
        style = ttk.Style(self)
        try:
            style.theme_use("clam")
        except Exception:
            pass
        style.configure("TNotebook", background="#0f172a", borderwidth=0)
        style.configure("TNotebook.Tab", background="#1e293b", foreground="#e2e8f0", padding=[14, 7], font=("Segoe UI", 10, "bold"))
        style.map("TNotebook.Tab", background=[("selected", "#2563eb")], foreground=[("selected", "#ffffff")])
        style.configure("Card.TFrame", background="#1e293b")
        style.configure("Dark.TFrame", background="#0f172a")
        style.configure("Title.TLabel", background="#0f172a", foreground="#f8fafc", font=("Segoe UI", 16, "bold"))
        style.configure("Sub.TLabel", background="#0f172a", foreground="#94a3b8", font=("Segoe UI", 9))
        style.configure("CardTitle.TLabel", background="#1e293b", foreground="#f8fafc", font=("Segoe UI", 11, "bold"))
        style.configure("CardText.TLabel", background="#1e293b", foreground="#cbd5e1", font=("Segoe UI", 9.5))
        style.configure("Treeview", background="#0f172a", foreground="#e2e8f0", fieldbackground="#0f172a", rowheight=24, font=("Consolas", 9.5))
        style.configure("Treeview.Heading", background="#1e293b", foreground="#f8fafc", font=("Segoe UI", 9.5, "bold"))
        style.map("Treeview", background=[("selected", "#2563eb")])

    def _build_header(self):
        hdr = tk.Frame(self, bg="#0f172a", padx=16, pady=10)
        hdr.pack(fill="x")
        tk.Label(
            hdr,
            text="CoBuy — Scalable & Fault-Tolerant Market Basket Cluster",
            bg="#0f172a",
            fg="#f8fafc",
            font=("Segoe UI", 16, "bold"),
        ).pack(anchor="w")
        tk.Label(
            hdr,
            text="CS-426 PDC | REES46 42.4M Events (9.24M Baskets) | C++ OpenMP + TCP SON Master-Worker | Master: Abubakar (233534) | Workers: Ahmad (233566), Umer (233538)",
            bg="#0f172a",
            fg="#94a3b8",
            font=("Segoe UI", 9),
        ).pack(anchor="w", pady=(2, 0))

    def _build_tabs(self):
        nb = ttk.Notebook(self)
        nb.pack(fill="both", expand=True, padx=12, pady=(0, 12))

        self.tab_cluster = ttk.Frame(nb, style="Dark.TFrame")
        self.tab_rules = ttk.Frame(nb, style="Dark.TFrame")
        self.tab_charts = ttk.Frame(nb, style="Dark.TFrame")

        nb.add(self.tab_cluster, text="  1. Live Cluster & Fault Demo  ")
        nb.add(self.tab_rules, text="  2. Market Basket Rules Explorer  ")
        nb.add(self.tab_charts, text="  3. Benchmarks & Charts  ")

        self._build_cluster_tab()
        self._build_rules_tab()
        self._build_charts_tab()

    # ------------------------------------------------------------------
    # TAB 1: LIVE CLUSTER & FAULT-TOLERANCE DEMO
    # ------------------------------------------------------------------
    def _build_cluster_tab(self):
        ctrl = tk.Frame(self.tab_cluster, bg="#1e293b", padx=12, pady=10)
        ctrl.pack(fill="x", padx=6, pady=8)

        tk.Label(ctrl, text="Cluster Mode:", bg="#1e293b", fg="#e2e8f0", font=("Segoe UI", 9.5, "bold")).grid(row=0, column=0, sticky="w", padx=(0, 6))
        self.mode_var = tk.StringVar(value="Local 3-Worker Demo (127.0.0.1)")
        mode_cb = ttk.Combobox(
            ctrl,
            textvariable=self.mode_var,
            state="readonly",
            width=33,
            values=[
                "Local 3-Worker Demo (127.0.0.1)",
                "Hotspot Master Only (0.0.0.0:5000)",
            ],
        )
        mode_cb.grid(row=0, column=1, padx=(0, 14))

        tk.Label(ctrl, text="Threads/Worker:", bg="#1e293b", fg="#e2e8f0", font=("Segoe UI", 9.5, "bold")).grid(row=0, column=2, padx=(0, 6))
        self.threads_var = tk.StringVar(value="2")
        ttk.Combobox(ctrl, textvariable=self.threads_var, state="readonly", width=5, values=["1", "2", "4", "8"]).grid(row=0, column=3, padx=(0, 14))

        self.btn_start = tk.Button(
            ctrl, text="Start SON Cluster", bg="#16a34a", fg="#ffffff", font=("Segoe UI", 9.5, "bold"),
            relief="flat", padx=12, pady=5, cursor="hand2", command=self._start_cluster
        )
        self.btn_start.grid(row=0, column=4, padx=4)

        self.btn_kill = tk.Button(
            ctrl, text="Kill Worker 3 Live (Fault Demo)", bg="#dc2626", fg="#ffffff", font=("Segoe UI", 9.5, "bold"),
            relief="flat", padx=12, pady=5, cursor="hand2", state="disabled", command=self._kill_worker3
        )
        self.btn_kill.grid(row=0, column=5, padx=4)

        self.btn_stop = tk.Button(
            ctrl, text="Stop All", bg="#475569", fg="#ffffff", font=("Segoe UI", 9.5, "bold"),
            relief="flat", padx=10, pady=5, cursor="hand2", state="disabled", command=self._stop_all
        )
        self.btn_stop.grid(row=0, column=6, padx=4)

        # Progress bars card
        prog = tk.Frame(self.tab_cluster, bg="#1e293b", padx=12, pady=10)
        prog.pack(fill="x", padx=6, pady=(0, 8))

        self.lbl_p1 = tk.Label(prog, text="SON Pass 1 (Local Apriori): 0 / 24", bg="#1e293b", fg="#e2e8f0", font=("Segoe UI", 9.5, "bold"))
        self.lbl_p1.grid(row=0, column=0, sticky="w")
        self.pb_p1 = ttk.Progressbar(prog, length=380, maximum=24)
        self.pb_p1.grid(row=0, column=1, padx=12, sticky="ew")

        self.lbl_p2 = tk.Label(prog, text="SON Pass 2 (Exact Global Count): 0 / 24", bg="#1e293b", fg="#e2e8f0", font=("Segoe UI", 9.5, "bold"))
        self.lbl_p2.grid(row=1, column=0, sticky="w", pady=(6, 0))
        self.pb_p2 = ttk.Progressbar(prog, length=380, maximum=24)
        self.pb_p2.grid(row=1, column=1, padx=12, pady=(6, 0), sticky="ew")

        self.lbl_status_badge = tk.Label(
            prog, text="IDLE — Ready to run", bg="#334155", fg="#f8fafc",
            font=("Segoe UI", 10, "bold"), padx=12, pady=6
        )
        self.lbl_status_badge.grid(row=0, column=2, rowspan=2, padx=(12, 0), sticky="e")
        prog.columnconfigure(1, weight=1)

        # Split middle: Worker Table + Live Log
        mid = tk.Frame(self.tab_cluster, bg="#0f172a")
        mid.pack(fill="both", expand=True, padx=6, pady=(0, 6))

        left = tk.Frame(mid, bg="#1e293b", padx=10, pady=8)
        left.pack(side="left", fill="both", expand=True, padx=(0, 6))
        tk.Label(left, text="Connected Workers (Heartbeat Monitor)", bg="#1e293b", fg="#f8fafc", font=("Segoe UI", 10, "bold")).pack(anchor="w", pady=(0, 6))
        self.worker_tree = ttk.Treeview(left, columns=("worker", "host", "cores", "tasks", "status"), show="headings", height=8)
        for col, title, w in (
            ("worker", "Worker ID", 130),
            ("host", "Hostname", 100),
            ("cores", "Cores / Thr", 85),
            ("tasks", "Tasks Done", 85),
            ("status", "State", 80),
        ):
            self.worker_tree.heading(col, text=title)
            self.worker_tree.column(col, width=w, anchor="center")
        self.worker_tree.pack(fill="both", expand=True)

        right = tk.Frame(mid, bg="#1e293b", padx=10, pady=8)
        right.pack(side="right", fill="both", expand=True)
        tk.Label(right, text="Live Master & Cluster Event Log", bg="#1e293b", fg="#f8fafc", font=("Segoe UI", 10, "bold")).pack(anchor="w", pady=(0, 6))
        self.log_box = tk.Text(right, bg="#020617", fg="#a7f3d0", font=("Consolas", 9), wrap="word", relief="flat")
        self.log_box.pack(fill="both", expand=True)

    def _append_log(self, line: str):
        self.log_box.insert("end", line + "\n")
        self.log_box.see("end")

    def _start_cluster(self):
        if self.running:
            return
        self.running = True
        self.log_box.delete("1.0", "end")
        self.pb_p1["value"] = 0
        self.pb_p2["value"] = 0
        self.lbl_p1.config(text="SON Pass 1 (Local Apriori): 0 / 24")
        self.lbl_p2.config(text="SON Pass 2 (Exact Global Count): 0 / 24")
        self.lbl_status_badge.config(text="RUNNING...", bg="#2563eb", fg="#ffffff")
        self.btn_start.config(state="disabled")
        self.btn_stop.config(state="normal")

        local_demo = self.mode_var.get().startswith("Local")
        port = 5055 if local_demo else DEFAULT_MASTER_PORT
        host = "127.0.0.1" if local_demo else "0.0.0.0"
        threads = self.threads_var.get()

        ckpt = CHECKPOINT_DIR / "gui_live_ckpt.json"
        if ckpt.exists():
            ckpt.unlink()
        if self.status_file.exists():
            self.status_file.unlink()

        m_cmd = [
            PY, "-m", "src.cluster.master",
            "--host", host,
            "--port", str(port),
            "--out", str(self.out_dir),
            "--checkpoint", str(ckpt),
            "--status-file", str(self.status_file),
        ]
        self._append_log(f"[GUI] Starting Master on {host}:{port}...")
        self.master_proc = subprocess.Popen(
            m_cmd, cwd=str(PROJECT_ROOT), stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True
        )
        threading.Thread(target=self._stream_master_output, daemon=True).start()

        self.worker_procs = {}
        if local_demo:
            self.btn_kill.config(state="normal")
            self.after(700, lambda: self._spawn_local_workers(port, threads))
        else:
            self._append_log(f"[GUI] Waiting for remote workers (Ahmad & Umer) + local worker to connect to port {port}...")
            self.after(700, lambda: self._spawn_single_worker("127.0.0.1", port, "W1_Abubakar_Master", threads))

        self.after(400, self._poll_status)

    def _spawn_single_worker(self, host: str, port: int, wid: str, threads: str):
        cmd = [
            PY, "-m", "src.cluster.worker",
            "--master-host", host,
            "--master-port", str(port),
            "--worker-id", wid,
            "--threads", threads,
        ]
        p = subprocess.Popen(cmd, cwd=str(PROJECT_ROOT), stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        self.worker_procs[wid] = p
        self._append_log(f"[GUI] Launched worker {wid} (PID {p.pid}, threads={threads})")

    def _spawn_local_workers(self, port: int, threads: str):
        if not self.running:
            return
        for wid in ("W1_Abubakar", "W2_Ahmad", "W3_Umer"):
            self._spawn_single_worker("127.0.0.1", port, wid, threads)

    def _kill_worker3(self):
        p = self.worker_procs.get("W3_Umer")
        if p and p.poll() is None:
            p.kill()
            self._append_log("!!! [GUI FAULT INJECTION] KILLED W3_Umer LIVE! Watch Master reassign its task... !!!")
            self.btn_kill.config(state="disabled")
        else:
            self._append_log("[GUI] W3_Umer is already stopped.")

    def _stream_master_output(self):
        proc = self.master_proc
        if not proc or not proc.stdout:
            return
        for line in proc.stdout:
            self.after(0, self._append_log, line.rstrip())
        proc.wait()
        self.after(0, self._on_master_finished, proc.returncode)

    def _poll_status(self):
        if not self.running:
            return
        if self.status_file.exists():
            try:
                snap = json.loads(self.status_file.read_text(encoding="utf-8"))
                p1, p1t = snap.get("pass1_done", 0), snap.get("pass1_total", 24)
                p2, p2t = snap.get("pass2_done", 0), snap.get("pass2_total", 24)
                self.pb_p1["maximum"] = max(1, p1t)
                self.pb_p2["maximum"] = max(1, p2t)
                self.pb_p1["value"] = p1
                self.pb_p2["value"] = p2
                self.lbl_p1.config(text=f"SON Pass 1 (Local Apriori): {p1} / {p1t}")
                self.lbl_p2.config(text=f"SON Pass 2 (Exact Global Count): {p2} / {p2t}")

                for item in self.worker_tree.get_children():
                    self.worker_tree.delete(item)
                for wid, w in snap.get("workers", {}).items():
                    state_txt = "ALIVE" if w.get("alive") else "DEAD (REASSIGNED)"
                    self.worker_tree.insert(
                        "", "end",
                        values=(
                            wid,
                            w.get("hostname", ""),
                            f"{w.get('physical_cores', '?')}C / {w.get('threads', '?')}T",
                            w.get("tasks_completed", 0),
                            state_txt,
                        ),
                    )
            except Exception:
                pass
        self.after(350, self._poll_status)

    def _on_master_finished(self, rc: int):
        self.running = False
        self.btn_start.config(state="normal")
        self.btn_kill.config(state="disabled")
        self.btn_stop.config(state="disabled")
        for p in self.worker_procs.values():
            if p.poll() is None:
                try:
                    p.wait(timeout=2)
                except Exception:
                    p.kill()

        if rc == 0 and (RESULTS_DIR / "baseline_full" / "rules.csv").exists():
            ok, msg = compare_outputs(RESULTS_DIR / "baseline_full", self.out_dir)
            if ok:
                self.lbl_status_badge.config(text="DONE — 100% EXACT MATCH!", bg="#16a34a", fg="#ffffff")
                self._append_log(f"\n[VERIFY PASS] {msg}")
            else:
                self.lbl_status_badge.config(text="MISMATCH!", bg="#dc2626", fg="#ffffff")
                self._append_log(f"\n[VERIFY FAIL] {msg}")
        else:
            self.lbl_status_badge.config(text=f"STOPPED (rc={rc})", bg="#64748b", fg="#ffffff")

    def _stop_all(self):
        self.running = False
        if self.master_proc and self.master_proc.poll() is None:
            self.master_proc.terminate()
        for p in self.worker_procs.values():
            if p.poll() is None:
                p.kill()
        self.btn_start.config(state="normal")
        self.btn_kill.config(state="disabled")
        self.btn_stop.config(state="disabled")
        self.lbl_status_badge.config(text="STOPPED BY USER", bg="#64748b", fg="#ffffff")

    # ------------------------------------------------------------------
    # TAB 2: MARKET BASKET RULES EXPLORER
    # ------------------------------------------------------------------
    def _build_rules_tab(self):
        top = tk.Frame(self.tab_rules, bg="#1e293b", padx=12, pady=10)
        top.pack(fill="x", padx=6, pady=8)

        tk.Label(top, text="Rule Set:", bg="#1e293b", fg="#e2e8f0", font=("Segoe UI", 9.5, "bold")).pack(side="left", padx=(0, 6))
        self.rule_source = tk.StringVar(value="Category-Level Rules (Readable)")
        cb = ttk.Combobox(
            top,
            textvariable=self.rule_source,
            state="readonly",
            width=30,
            values=["Category-Level Rules (Readable)", "Product-Level Rules (6,712 exact)"],
        )
        cb.pack(side="left", padx=(0, 12))
        cb.bind("<<ComboboxSelected>>", lambda e: self._load_rules())

        tk.Label(top, text="Search:", bg="#1e293b", fg="#e2e8f0", font=("Segoe UI", 9.5, "bold")).pack(side="left", padx=(0, 6))
        self.search_var = tk.StringVar()
        ent = tk.Entry(top, textvariable=self.search_var, bg="#0f172a", fg="#f8fafc", insertbackground="#f8fafc", width=26)
        ent.pack(side="left", padx=(0, 10))
        ent.bind("<KeyRelease>", lambda e: self._load_rules())

        tk.Button(
            top, text="Refresh", bg="#2563eb", fg="#ffffff", relief="flat", padx=10, pady=4,
            font=("Segoe UI", 9, "bold"), command=self._load_rules
        ).pack(side="left")

        self.lbl_rule_count = tk.Label(top, text="", bg="#1e293b", fg="#94a3b8", font=("Segoe UI", 9))
        self.lbl_rule_count.pack(side="right")

        box = tk.Frame(self.tab_rules, bg="#0f172a")
        box.pack(fill="both", expand=True, padx=6, pady=(0, 6))

        self.rules_tree = ttk.Treeview(box, columns=("ant", "cons", "sup", "conf", "lift"), show="headings")
        for col, title, w in (
            ("ant", "If Customer Views (Antecedent)", 300),
            ("cons", "Also Views (Consequent)", 300),
            ("sup", "Support Count", 120),
            ("conf", "Confidence", 110),
            ("lift", "Lift", 100),
        ):
            self.rules_tree.heading(col, text=title)
            self.rules_tree.column(col, width=w, anchor="w" if col in ("ant", "cons") else "center")
        ysb = ttk.Scrollbar(box, orient="vertical", command=self.rules_tree.yview)
        self.rules_tree.configure(yscrollcommand=ysb.set)
        self.rules_tree.pack(side="left", fill="both", expand=True)
        ysb.pack(side="right", fill="y")

        self._load_rules()

    def _load_rules(self):
        for item in self.rules_tree.get_children():
            self.rules_tree.delete(item)
        is_cat = self.rule_source.get().startswith("Category")
        path = (RESULTS_DIR / "ext_category_rules.csv") if is_cat else (RESULTS_DIR / "baseline_full" / "rules.csv")
        if not path.exists():
            self.lbl_rule_count.config(text=f"File not generated yet: {path.name}")
            return

        q = self.search_var.get().strip().lower()
        shown = 0
        total = 0
        with path.open("r", encoding="utf-8") as f:
            reader = csv.reader(f)
            next(reader, None)
            for row in reader:
                total += 1
                if len(row) < 5:
                    continue
                a, b, s, c, l = row[0], row[1], row[2], row[3], row[4]
                if q and q not in a.lower() and q not in b.lower():
                    continue
                if shown < 300:
                    self.rules_tree.insert("", "end", values=(a, b, f"{int(s):,}", f"{float(c):.4f}", f"{float(l):.2f}"))
                    shown += 1
        self.lbl_rule_count.config(text=f"Showing {shown} of {total:,} rules ({path.name})")

    # ------------------------------------------------------------------
    # TAB 3: BENCHMARKS & CHARTS
    # ------------------------------------------------------------------
    def _build_charts_tab(self):
        top = tk.Frame(self.tab_charts, bg="#1e293b", padx=12, pady=10)
        top.pack(fill="x", padx=6, pady=8)

        tk.Label(top, text="Select Figure:", bg="#1e293b", fg="#e2e8f0", font=("Segoe UI", 9.5, "bold")).pack(side="left", padx=(0, 8))
        self.fig_dir = PROJECT_ROOT / "docs" / "figures"
        self.fig_var = tk.StringVar()
        self.fig_cb = ttk.Combobox(top, textvariable=self.fig_var, state="readonly", width=42)
        self.fig_cb.pack(side="left", padx=(0, 10))
        self.fig_cb.bind("<<ComboboxSelected>>", lambda e: self._display_figure())

        tk.Button(
            top, text="Reload Figures", bg="#2563eb", fg="#ffffff", relief="flat", padx=10, pady=4,
            font=("Segoe UI", 9, "bold"), command=self._refresh_figures
        ).pack(side="left")

        self.chart_label = tk.Label(self.tab_charts, bg="#ffffff", text="No figure selected")
        self.chart_label.pack(fill="both", expand=True, padx=10, pady=(0, 10))
        self._refresh_figures()

    def _refresh_figures(self):
        figs = sorted(self.fig_dir.glob("*.png")) if self.fig_dir.exists() else []
        names = [p.name for p in figs]
        self.fig_cb["values"] = names
        if names:
            self.fig_var.set(names[0])
            self._display_figure()

    def _display_figure(self):
        name = self.fig_var.get()
        if not name:
            return
        p = self.fig_dir / name
        if not p.exists():
            return
        img = Image.open(p)
        img.thumbnail((1040, 560), Image.Resampling.LANCZOS)
        self.current_photo = ImageTk.PhotoImage(img)
        self.chart_label.config(image=self.current_photo, text="")

    def _on_close(self):
        self._stop_all()
        self.destroy()


def main():
    app = CoBuyGUI()
    app.mainloop()


if __name__ == "__main__":
    main()
