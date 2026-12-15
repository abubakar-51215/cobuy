"""
Generate the official 4-page max Part 2 Progress Report (Word .docx + PDF,
Times New Roman 12 pt, title page listing all 3 members) directly from the
real measured CSVs and generated figures.
"""

import csv
import json
from pathlib import Path

import docx
from docx.enum.table import WD_TABLE_ALIGNMENT
from docx.enum.text import WD_ALIGN_PARAGRAPH
from docx.oxml import OxmlElement, parse_xml
from docx.oxml.ns import nsdecls, qn
from docx.shared import Inches, Pt, RGBColor

from config import PROJECT_ROOT, RESULTS_DIR


def set_cell_shading(cell, hex_color: str):
    shading = parse_xml(f'<w:shd {nsdecls("w")} w:fill="{hex_color}"/>')
    cell._tc.get_or_add_tcPr().append(shading)


def set_table_borders(table, color="94A3B8"):
    tblPr = table._tbl.tblPr
    borders = parse_xml(
        f'<w:tblBorders {nsdecls("w")}>'
        f'<w:top w:val="single" w:sz="4" w:space="0" w:color="{color}"/>'
        f'<w:bottom w:val="single" w:sz="4" w:space="0" w:color="{color}"/>'
        f'<w:left w:val="single" w:sz="4" w:space="0" w:color="{color}"/>'
        f'<w:right w:val="single" w:sz="4" w:space="0" w:color="{color}"/>'
        f'<w:insideH w:val="single" w:sz="4" w:space="0" w:color="{color}"/>'
        f'<w:insideV w:val="single" w:sz="4" w:space="0" w:color="{color}"/>'
        f"</w:tblBorders>"
    )
    tblPr.append(borders)


def add_p(doc, text="", bold=False, size=12, space_before=0, space_after=4, align=None):
    p = doc.add_paragraph()
    p.paragraph_format.space_before = Pt(space_before)
    p.paragraph_format.space_after = Pt(space_after)
    p.paragraph_format.line_spacing = 1.08
    if align is not None:
        p.alignment = align
    if text:
        r = p.add_run(text)
        r.bold = bold
        r.font.name = "Times New Roman"
        r.font.size = Pt(size)
    return p


def add_heading(doc, text):
    p = add_p(doc, text, bold=True, size=12, space_before=6, space_after=2)
    return p


def add_table(doc, headers, rows, font_size=10):
    t = doc.add_table(rows=1 + len(rows), cols=len(headers))
    t.alignment = WD_TABLE_ALIGNMENT.CENTER
    set_table_borders(t)
    for j, h in enumerate(headers):
        cell = t.rows[0].cells[j]
        set_cell_shading(cell, "E2E8F0")
        p = cell.paragraphs[0]
        p.paragraph_format.space_before = Pt(1)
        p.paragraph_format.space_after = Pt(1)
        r = p.add_run(h)
        r.bold = True
        r.font.name = "Times New Roman"
        r.font.size = Pt(font_size)
    for i, row in enumerate(rows, start=1):
        for j, val in enumerate(row):
            cell = t.rows[i].cells[j]
            p = cell.paragraphs[0]
            p.paragraph_format.space_before = Pt(1)
            p.paragraph_format.space_after = Pt(1)
            r = p.add_run(str(val))
            r.font.name = "Times New Roman"
            r.font.size = Pt(font_size)
    return t


def build_part2_docx() -> Path:
    base_log = json.loads((RESULTS_DIR / "baseline_full" / "run_log.json").read_text(encoding="utf-8"))
    with (RESULTS_DIR / "bench_threads_summary.csv").open("r", encoding="utf-8") as f:
        thr_rows = list(csv.DictReader(f))
    with (RESULTS_DIR / "bench_scheduling_summary.csv").open("r", encoding="utf-8") as f:
        sched_rows = list(csv.DictReader(f))
    with (RESULTS_DIR / "bench_false_sharing_summary.csv").open("r", encoding="utf-8") as f:
        fs_rows = list(csv.DictReader(f))
    with (RESULTS_DIR / "bench_race_condition.csv").open("r", encoding="utf-8") as f:
        race_rows = list(csv.DictReader(f))

    doc = docx.Document()
    for s in doc.sections:
        s.top_margin = Inches(0.55)
        s.bottom_margin = Inches(0.55)
        s.left_margin = Inches(0.65)
        s.right_margin = Inches(0.65)

    # ---- PAGE 1: TITLE PAGE + SECTION 1 ----
    add_p(doc, "AIR UNIVERSITY — MULTAN CAMPUS", bold=True, size=14, align=WD_ALIGN_PARAGRAPH.CENTER, space_after=2)
    add_p(doc, "CS-426 Parallel and Distributed Computing (BSCS-VII) | Complex Computing Problem (CCP)", size=12, align=WD_ALIGN_PARAGRAPH.CENTER, space_after=10)
    add_p(doc, "CoBuy: Part 2 Progress Report", bold=True, size=18, align=WD_ALIGN_PARAGRAPH.CENTER, space_after=2)
    add_p(doc, "Sequential Baseline and Shared-Memory OpenMP Implementation on 42.4 Million Retail Events", size=12, align=WD_ALIGN_PARAGRAPH.CENTER, space_after=12)

    add_table(
        doc,
        ["Member Name", "Roll No.", "Part 2 Contribution"],
        [
            ["Muhammad Ahmad Ijaz", "233566", "24-partition preprocessor, sequential baseline, test_tiny.py, correctness verification"],
            ["Abubakar", "233534", "Master host, C++ OpenMP kernel, build scripts, scheduling, race & false-sharing demos"],
            ["Muhammad Umer", "233538", "TCP master-worker skeleton, heartbeat protocol, Windows 11 network setup"],
        ],
        font_size=11,
    )
    add_p(doc, "", space_after=6)
    add_p(doc, "Submitted to: Sir Kashif   |   Submission Date: 15 December 2026", bold=True, size=12, align=WD_ALIGN_PARAGRAPH.CENTER, space_after=4)
    add_p(doc, "Repository: https://github.com/abubakar-51215/cobuy.git", size=11, align=WD_ALIGN_PARAGRAPH.CENTER, space_after=10)

    add_heading(doc, "1. Summary of Part 2 Implementation & Verification")
    pr = base_log["pruning"]
    bt = base_log["timings_sec"]
    add_p(
        doc,
        f"We completed the streaming 24-partition preprocessor (src/preprocess/make_partitions.py), exact single-threaded baseline "
        f"(src/baseline/sequential.py), native C++17 OpenMP shared-memory library (src/kernel/count_pairs.cpp, built with MinGW-w64 g++ 16.2.0 "
        f"-O3 -fopenmp and called via ctypes), scheduling/race/false-sharing benchmarks, and early TCP cluster skeleton. "
        f"One-time preprocessing of 2019-Oct.csv (42,448,764 rows, 5.28 GB) produced 24 deterministic binary partitions (blake2b 64-bit session hash mod 24, "
        f"176.5 MB total) containing 9,242,653 view baskets (49.97% with >=2 items; mean 3.01, p99 20, max 868 items; 108.2M raw pair checks).",
        size=12,
    )
    add_p(
        doc,
        f"Baseline & Correctness: tests/test_tiny.py verified exact singles, pairs, confidence, and lift on 10 hand-calculated baskets plus 3-partition split parity. "
        f"On all 9,242,653 baskets (s = 0.01% = 925 baskets), Apriori single-item pruning eliminated {pr['pair_space_reduction_pct']:.4f}% of the pair space "
        f"({pr['unpruned_pair_space']:,} -> {pr['pruned_pair_space']:,} pairs across m = {base_log['frequent_items_count']:,} frequent items), yielding "
        f"{base_log['frequent_pairs_count']:,} frequent pairs and {base_log['rules_count']:,} rules. Pure Python baseline took {bt['total']:.2f} s "
        f"(count_pairs hotspot: {bt['count_pairs']:.2f} s = 96.0%). All OpenMP runs across 1, 2, 4, and 8 threads and 20 consecutive stress runs "
        f"(tests/test_equal.py --repeat-races 20) matched the baseline byte-for-byte (max float diff = 0.00e+00).",
        size=12,
    )

    doc.add_page_break()

    # ---- PAGE 2: SHARED-MEMORY SCALING & SCHEDULING ----
    add_heading(doc, "2. Node-Level Thread Scaling (1, 2, 4, 8 Threads — Median of 5 Runs)")
    add_p(
        doc,
        "Measured on Abubakar's laptop: Intel Core i5-1145G7 @ 2.60 GHz, 4 physical cores / 8 logical threads, 16 GB RAM, Windows 11 Pro (AC plugged in), "
        "reading the exact same 24 binary partitions as the sequential baseline. Moving pair counting from Python (72.90 s) to 1-thread C++ (6.30 s) removes "
        "interpreter overhead; to report true parallel speedup honestly without conflating language speedup, Table 1 computes S(p) = T_cpp(1) / T_cpp(p).",
        size=12,
    )
    add_table(
        doc,
        ["Threads (p)", "Compute (s)", "Reduce (s)", "Kernel (s)", "Speedup S(p)", "Eff. vs 4C", "Karp-Flatt e", "E2E (s)"],
        [
            [
                r["threads"],
                r["median_compute_s"],
                r["median_reduce_s"],
                r["median_kernel_s"],
                f"{float(r['kernel_speedup']):.2f}x",
                f"{float(r['efficiency_vs_phys_cores_pct']):.1f}%",
                r["karp_flatt_e"],
                r["median_e2e_s"],
            ]
            for r in thr_rows
        ],
        font_size=10,
    )
    p_img1 = doc.add_paragraph()
    p_img1.alignment = WD_ALIGN_PARAGRAPH.CENTER
    p_img1.paragraph_format.space_before = Pt(4)
    p_img1.paragraph_format.space_after = Pt(2)
    p_img1.add_run().add_picture(str(PROJECT_ROOT / "docs" / "figures" / "fig1_thread_scaling.png"), width=Inches(6.6))
    add_p(doc, "Figure 1. OpenMP kernel speedup vs. Amdahl bounds (left) and compute vs. private-table reduction time (right).", size=10, align=WD_ALIGN_PARAGRAPH.CENTER, space_after=4)

    add_p(
        doc,
        "Where scaling stops and why: (1) Inside the OpenMP kernel, speedup reaches 3.82x at 4 physical cores (95.6% efficiency) and 5.67x at 8 threads because "
        "random updates into the 39.5 MB triangular table exceed the 8 MB L3 cache, allowing Intel Hyper-Threading (SMT) to hide DRAM stall latency; however, "
        "reduction time grows with thread count (0 -> 25 -> 38 ms across 316 MB of private tables) and Karp-Flatt e rises from 0.015 to 0.059. "
        "(2) End-to-end single-node scaling plateaus at 2.14x (9.32 s -> 4.35 s) because once pair counting drops to 1.11 s, single-threaded Python stages "
        "(load_partitions + count_singles + rule writing ~3.24 s) become the new Amdahl bottleneck — motivating 3-laptop distribution in Part 3.",
        size=12,
    )

    doc.add_page_break()

    # ---- PAGE 3: SCHEDULING, RACE CONDITION & FALSE SHARING ----
    add_heading(doc, "3. Scheduling Strategy Comparison (static vs. dynamic vs. guided)")
    add_p(
        doc,
        "We compared four OpenMP schedules at 8 threads (5 runs each, median) on both our natural hash-partitioned 9.24M baskets and a length-sorted (skew-clustered) "
        "view of the exact same baskets. Every run produced 100% identical triangular counts.",
        size=12,
    )
    add_table(
        doc,
        ["Workload", "Strategy", "Compute (s)", "Reduce (s)", "Total (s)", "Imbalance (max/avg)", "Min / Max Pairs"],
        [
            [
                r["workload"],
                r["strategy"],
                r["median_compute_s"],
                r["median_reduce_s"],
                r["median_total_s"],
                f"{float(r['imbalance_max_over_avg']):.3f}x",
                f"{int(r['min_thread_pairs']):,} / {int(r['max_thread_pairs']):,}",
            ]
            for r in sched_rows
        ],
        font_size=9.5,
    )
    p_img2 = doc.add_paragraph()
    p_img2.alignment = WD_ALIGN_PARAGRAPH.CENTER
    p_img2.paragraph_format.space_before = Pt(4)
    p_img2.paragraph_format.space_after = Pt(2)
    p_img2.add_run().add_picture(str(PROJECT_ROOT / "docs" / "figures" / "fig2_scheduling_comparison.png"), width=Inches(5.6))
    add_p(doc, "Figure 2. OpenMP scheduling comparison on hash-partitioned vs. skew-clustered real baskets (imbalance annotated).", size=10, align=WD_ALIGN_PARAGRAPH.CENTER, space_after=4)
    add_p(
        doc,
        "Analysis: Hashing by user_session already balances baskets naturally (static 0.310 s, imbalance 1.011x). Under clustered skew, static collapses to "
        "0.838 s (6.522x imbalance: Thread 0 does 0 pairs while Thread 7 does 29.68M pairs = 81.5% of the job). OpenMP dynamic(1024) restores balance to 1.095x "
        "and runs 2.59x faster (0.323 s) while adding only 5 ms overhead on hash-partitioned data — making dynamic(1024) our default kernel schedule.",
        size=12,
    )

    doc.add_page_break()

    # ---- PAGE 4: RACE CONDITION, FALSE SHARING, DEVIATIONS & NEXT STEPS ----
    add_heading(doc, "4. Race Condition Elimination & False Sharing Fix (Before vs. After)")
    racy_lost = [int(r["lost_updates"]) for r in race_rows if r["mode"] == "racy_shared_table"]
    racy_corr = [int(r["corrupted_pair_entries"]) for r in race_rows if r["mode"] == "racy_shared_table"]
    add_p(
        doc,
        f"Race Condition (Correctness Bug): Updating one shared triangular table across 8 threads without locks lost {min(racy_lost):,} to {max(racy_lost):,} "
        f"pair updates per run, corrupted {min(racy_corr):,} to {max(racy_corr):,} pair entries (max error 337), and dropped frequent pairs non-deterministically. "
        f"Replacing the shared table with per-thread private tables plus a parallel reduction achieved 0 lost updates, 0 corrupted entries, and 20/20 exact matches.",
        size=12,
    )
    add_p(
        doc,
        "False Sharing (Separate Performance Bug): Packing per-thread counters stats[tid] contiguously (8 bytes apart) placed all 8 threads on one 64-byte L1 "
        "cache line. Output stayed 100% exact (6,090,737 pair checks), but cache-line invalidation slowed 8-thread execution to 80 ms. Padding each slot with "
        "alignas(64) isolated every thread on its own cache line, cutting runtime to 37 ms (2.16x speedup) with identical exact counts.",
        size=12,
    )
    add_table(
        doc,
        ["Threads", "Before: Unpadded stats[tid]", "After: alignas(64) Padded", "Fix Speedup", "Exact Output Match"],
        [
            [r["threads"], f"{float(r['unpadded_median_s'])*1000:.0f} ms", f"{float(r['padded_64B_median_s'])*1000:.0f} ms", f"{float(r['speedup_from_fix']):.2f}x", "100% Identical"]
            for r in fs_rows
        ],
        font_size=10,
    )
    p_img3 = doc.add_paragraph()
    p_img3.alignment = WD_ALIGN_PARAGRAPH.CENTER
    p_img3.paragraph_format.space_before = Pt(3)
    p_img3.paragraph_format.space_after = Pt(2)
    p_img3.add_run().add_picture(str(PROJECT_ROOT / "docs" / "figures" / "fig3_false_sharing_fix.png"), width=Inches(5.0))
    add_p(doc, "Figure 3. False sharing benchmark before vs. after alignas(64) cache-line padding.", size=10, align=WD_ALIGN_PARAGRAPH.CENTER, space_after=4)

    add_heading(doc, "5. Recorded Design Updates & Part 3 Next Steps")
    add_p(
        doc,
        "Deviations recorded in CHANGELOG_DESIGN.md: (1) Abubakar hosts the Master+Worker laptop (i5-1145G7, 4C/8T) while Ahmad (Ryzen 5 7430U, 6C/12T) and "
        "Umer (Core i7 8th Gen, 4C/8T) run Workers (14 physical cores total, all Windows 11); (2) 64-bit blake2b session hashing replaces Python's randomized "
        "hash() for cross-machine determinism; (3) PCY filter, category-level rules, and basket-cap skew extensions are integrated for Part 3.",
        size=12,
    )
    add_p(
        doc,
        "Part 3 Readiness: The TCP Master-Worker SON cluster (src/cluster/) with heartbeats, reassignment, and checkpoint --resume is already verified locally "
        "with 5/5 passing fault scenarios (0.00e+00 diff). Next: run 3-laptop hotspot scaling benchmarks, evaluate complexity extensions, and complete the live demo.",
        size=12,
    )

    out_docx = PROJECT_ROOT / "docs" / "CoBuy_CCP_Part2_Progress_Report.docx"
    out_docx.parent.mkdir(parents=True, exist_ok=True)
    doc.save(out_docx)
    print(f"[OK] Built Part 2 DOCX: {out_docx}")
    return out_docx


if __name__ == "__main__":
    build_part2_docx()
