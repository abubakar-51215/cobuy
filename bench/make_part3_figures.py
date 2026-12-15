"""
Generate publication-grade Part 3 matplotlib figures directly from measured CSVs:
  - docs/figures/fig4_fault_tolerance.png
  - docs/figures/fig5_extensions_pcy_cap.png
  - docs/figures/fig6_cluster_scaling.png
"""

import csv
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np

from config import PROJECT_ROOT, RESULTS_DIR


def main():
    fig_dir = PROJECT_ROOT / "docs" / "figures"
    fig_dir.mkdir(parents=True, exist_ok=True)
    plt.rcParams.update(
        {
            "font.family": "serif",
            "font.size": 9.5,
            "axes.edgecolor": "#334155",
            "axes.grid": True,
            "grid.alpha": 0.3,
        }
    )

    # ---- Figure 4: Fault Tolerance Scenarios ----
    ft_csv = RESULTS_DIR / "bench_fault_tolerance.csv"
    if ft_csv.exists():
        with ft_csv.open("r", encoding="utf-8") as f:
            rows = list(csv.DictReader(f))
        labels = [
            "Healthy\n(3 workers)",
            "Crash\nPass 1",
            "Crash\nPass 2",
            "Late Dup\n(>6s pause)",
            "Master\n--resume",
        ]
        walls = [float(r["wall_s"]) for r in rows]
        colors = ["#16a34a", "#2563eb", "#2563eb", "#d97706", "#7c3aed"]
        fig, ax = plt.subplots(figsize=(7.2, 3.4))
        x = np.arange(len(labels))
        bars = ax.bar(x, walls, width=0.55, color=colors)
        for rect, r in zip(bars, rows):
            w = float(r["wall_s"])
            ov = float(r["overhead_vs_healthy_pct"])
            tag = "baseline" if ov == 0 else f"{ov:+.1f}%"
            ax.text(rect.get_x() + rect.get_width() / 2, w + 0.35, f"{w:.2f}s\n({tag})", ha="center", fontsize=8)
        ax.set_title("Live Fault-Tolerance Recovery Time (All 5 Scenarios: 100% Exact Match)")
        ax.set_ylabel("Total Wall-Clock Time (s)")
        ax.set_xticks(x)
        ax.set_xticklabels(labels)
        ax.set_ylim(0, max(walls) * 1.28)
        fig.tight_layout()
        fig.savefig(fig_dir / "fig4_fault_tolerance.png", dpi=220)
        plt.close(fig)
        print("[OK] fig4_fault_tolerance.png")

    # ---- Figure 5: Complexity Extensions (PCY + Basket Cap) ----
    pcy_csv = RESULTS_DIR / "ext_pcy_comparison.csv"
    cap_csv = RESULTS_DIR / "ext_basket_cap.csv"
    if pcy_csv.exists() and cap_csv.exists():
        with pcy_csv.open("r", encoding="utf-8") as f:
            prows = list(csv.DictReader(f))
        with cap_csv.open("r", encoding="utf-8") as f:
            crows = list(csv.DictReader(f))

        fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(9.2, 3.5))
        p_labels = ["No PCY", "PCY 200k", "PCY 1M", "PCY 2M"]
        p_pruned = [float(r["pairs_pruned_pct"]) for r in prows]
        p_time = [float(r["total_s"]) for r in prows]
        x1 = np.arange(len(p_labels))
        ax1.bar(x1, p_pruned, width=0.52, color="#0284c7", label="Pairs pruned by PCY (%)")
        for i, (pr, tm) in enumerate(zip(p_pruned, p_time)):
            ax1.text(i, pr + 2.0, f"{pr:.1f}%\n({tm:.2f}s)", ha="center", fontsize=8)
        ax1.set_title("PCY Hash-Bucket Pruning (Exact Output)")
        ax1.set_ylabel("Pair Updates Pruned (%)")
        ax1.set_xticks(x1)
        ax1.set_xticklabels(p_labels)
        ax1.set_ylim(0, 118)

        c_labels = [r["basket_cap"] for r in crows]
        c_checks = [int(r["pair_checks"]) / 1e6 for r in crows]
        c_recall = [float(r["recall_vs_exact_pct"]) for r in crows]
        x2 = np.arange(len(c_labels))
        ax2.bar(x2, c_checks, width=0.5, color="#f59e0b")
        for i, (chk, rec) in enumerate(zip(c_checks, c_recall)):
            ax2.text(i, chk + 0.9, f"{chk:.1f}M pairs\n(recall {rec:.1f}%)", ha="center", fontsize=8)
        ax2.set_title("Basket-Cap Skew vs. Recall Trade-Off")
        ax2.set_ylabel("Frequent Pair Checks (Millions)")
        ax2.set_xticks(x2)
        ax2.set_xticklabels(c_labels)
        ax2.set_ylim(0, max(c_checks) * 1.26)

        fig.tight_layout()
        fig.savefig(fig_dir / "fig5_extensions_pcy_cap.png", dpi=220)
        plt.close(fig)
        print("[OK] fig5_extensions_pcy_cap.png")

    # ---- Figure 6: Local 1/2/3-Worker TCP SON Strong & Weak Scaling ----
    st_csv = RESULTS_DIR / "bench_scaling_local_strong.csv"
    wk_csv = RESULTS_DIR / "bench_scaling_local_weak.csv"
    if st_csv.exists() and wk_csv.exists():
        with st_csv.open("r", encoding="utf-8") as f:
            srows = list(csv.DictReader(f))
        with wk_csv.open("r", encoding="utf-8") as f:
            wrows = list(csv.DictReader(f))

        fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(9.2, 3.5))
        ws = [int(r["workers"]) for r in srows]
        sp = [float(r["speedup_vs_1w"]) for r in srows]
        wt = [float(r["median_wall_s"]) for r in srows]
        ax1.plot(ws, sp, "o-", linewidth=2.2, color="#0f172a", label="Measured TCP SON (1 host)")
        ax1.plot(ws, ws, "--", linewidth=1.2, color="#94a3b8", label="Ideal linear (S = W)")
        for x, y, t in zip(ws, sp, wt):
            ax1.annotate(f"{y:.2f}x\n({t:.1f}s)", (x, y), textcoords="offset points", xytext=(0, 7), ha="center", fontsize=8)
        ax1.set_title("Strong Scaling (24 Partitions, Local TCP)")
        ax1.set_xlabel("Worker Processes")
        ax1.set_ylabel("Speedup vs. 1 Worker")
        ax1.set_xticks(ws)
        ax1.set_ylim(0, 3.6)
        ax1.legend(fontsize=8)

        ww = [int(r["workers"]) for r in wrows]
        wt2 = [float(r["median_wall_s"]) for r in wrows]
        wg = [float(r["time_growth_pct"]) for r in wrows]
        ax2.bar(np.arange(len(ww)), wt2, width=0.5, color="#1d4ed8")
        for i, (t, g) in enumerate(zip(wt2, wg)):
            ax2.text(i, t + 0.25, f"{t:.2f}s\n({g:+.1f}%)", ha="center", fontsize=8)
        ax2.set_title("Weak Scaling (8, 16, 24 Partitions, Local TCP)")
        ax2.set_xlabel("Workers / Partitions")
        ax2.set_ylabel("Median Wall Time (s)")
        ax2.set_xticks(np.arange(len(ww)))
        ax2.set_xticklabels(["1W / 8p", "2W / 16p", "3W / 24p"])
        ax2.set_ylim(0, max(wt2) * 1.28)

        fig.tight_layout()
        fig.savefig(fig_dir / "fig6_cluster_scaling.png", dpi=220)
        plt.close(fig)
        print("[OK] fig6_cluster_scaling.png")


if __name__ == "__main__":
    main()
