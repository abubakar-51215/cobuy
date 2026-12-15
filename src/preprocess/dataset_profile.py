"""Stream all 42.4M rows of 2019-Oct.csv to profile all 9 columns, build the
product metadata catalog for frequent items, and extract representative raw
sample events with their deterministic partition IDs.

Outputs (written under results/):
  - dataset_rich_profile.json  (all 9 columns, daily/hourly trends, brands, categories, funnel, revenue)
  - product_catalog.json       (brand, category_code, category_id, price for all frequent items)
  - sample_events.json         (300 real raw rows across view/cart/purchase with all 9 columns + partition_id)
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
import os
import time
from collections import defaultdict
from pathlib import Path
from typing import Dict, List

import numpy as np
import pandas as pd

import config

DEFAULT_CSV = Path(r"D:\PDC Project\Project_Files_and_Archive\Prototype_and_Data\2019-Oct.csv\2019-Oct.csv")


def session_partition(session_id: str, num_partitions: int = config.NUM_PARTITIONS) -> int:
    digest = hashlib.blake2b(session_id.encode("utf-8"), digest_size=8).digest()
    return int.from_bytes(digest, "little") % num_partitions


def load_frequent_product_ids() -> set[int]:
    path = config.RESULTS_DIR / "baseline_full" / "frequent_items.csv"
    ids: set[int] = set()
    if path.exists():
        with path.open("r", encoding="utf-8") as f:
            reader = csv.reader(f)
            next(reader, None)
            for r in reader:
                if r:
                    ids.add(int(r[0]))
    return ids


def run_profile(csv_path: Path, chunksize: int = 1_500_000) -> None:
    t0 = time.perf_counter()
    if not csv_path.exists():
        raise FileNotFoundError(f"Dataset CSV not found: {csv_path}")

    freq_ids = load_frequent_product_ids()
    print(f"[Profile] Streaming {csv_path} ({csv_path.stat().st_size / (1024**3):.3f} GB)...")
    print(f"[Profile] Loaded {len(freq_ids):,} frequent product IDs for catalog enrichment.")

    total_rows = 0
    non_null_counts = defaultdict(int)
    event_counts = defaultdict(int)
    event_value_sum = defaultdict(float)

    daily_stats: Dict[str, Dict[str, float]] = defaultdict(
        lambda: {"views": 0, "carts": 0, "purchases": 0, "revenue": 0.0}
    )
    hourly_stats: Dict[int, Dict[str, int]] = {
        h: {"views": 0, "carts": 0, "purchases": 0} for h in range(24)
    }

    brand_events = defaultdict(int)
    brand_purchases = defaultdict(int)
    brand_revenue = defaultdict(float)
    brand_price_sum = defaultdict(float)

    cat_events = defaultdict(int)
    cat_purchases = defaultdict(int)
    cat_revenue = defaultdict(float)
    cat_price_sum = defaultdict(float)

    # Track top products + all frequent products
    prod_views = defaultdict(int)
    prod_carts = defaultdict(int)
    prod_purchases = defaultdict(int)
    prod_revenue = defaultdict(float)
    prod_meta: Dict[int, Dict[str, object]] = {}

    # Exact unique tracking for moderate-cardinality columns + fast 64-bit hashes for users/sessions
    unique_products: set[int] = set()
    unique_cat_ids: set[int] = set()
    unique_cat_codes: set[str] = set()
    unique_brands: set[str] = set()
    unique_users: set[int] = set()
    # Session count comes directly from preprocessing_stats.csv (exact 9,242,653)

    price_min = float("inf")
    price_max = 0.0
    price_sum = 0.0
    price_pos_count = 0
    price_buckets = {
        "$0": 0,
        "$0.01 - $50": 0,
        "$50 - $150": 0,
        "$150 - $500": 0,
        "$500 - $1,000": 0,
        "$1,000+": 0,
    }

    date_min = "9999-99-99"
    date_max = "0000-00-00"

    # Diverse sample events: up to 100 each of view, cart, purchase across chunks
    samples_by_type: Dict[str, List[Dict[str, object]]] = {"view": [], "cart": [], "purchase": []}
    target_per_type = 100

    dtypes = {
        "event_time": "string",
        "event_type": "string",
        "product_id": "int64",
        "category_id": "int64",
        "category_code": "string",
        "brand": "string",
        "price": "float64",
        "user_id": "int64",
        "user_session": "string",
    }

    cols = [
        "event_time",
        "event_type",
        "product_id",
        "category_id",
        "category_code",
        "brand",
        "price",
        "user_id",
        "user_session",
    ]

    for chunk_idx, df in enumerate(pd.read_csv(csv_path, chunksize=chunksize, dtype=dtypes)):
        n = len(df)
        total_rows += n

        for c in cols:
            non_null_counts[c] += int(df[c].notna().sum())

        # Event types & revenue
        et_vc = df["event_type"].value_counts()
        for et, cnt in et_vc.items():
            event_counts[str(et)] += int(cnt)
        et_val = df.groupby("event_type", observed=True)["price"].sum()
        for et, val in et_val.items():
            event_value_sum[str(et)] += float(val)

        # Dates & hours from event_time ("2019-10-01 00:00:00 UTC")
        dates = df["event_time"].str.slice(0, 10)
        hours = df["event_time"].str.slice(11, 13).astype("int16")
        dmin = str(dates.iloc[0])
        dmax = str(dates.iloc[-1])
        if dmin < date_min:
            date_min = dmin
        if dmax > date_max:
            date_max = dmax

        day_et = df.groupby([dates, df["event_type"]], observed=True)["price"].agg(["count", "sum"])
        for (d, et), row in day_et.iterrows():
            ds = daily_stats[str(d)]
            cnt = int(row["count"])
            if et == "view":
                ds["views"] += cnt
            elif et == "cart":
                ds["carts"] += cnt
            elif et == "purchase":
                ds["purchases"] += cnt
                ds["revenue"] += float(row["sum"])

        hr_et = df.groupby([hours, df["event_type"]], observed=True).size()
        for (h, et), cnt in hr_et.items():
            hs = hourly_stats[int(h)]
            if et == "view":
                hs["views"] += int(cnt)
            elif et == "cart":
                hs["carts"] += int(cnt)
            elif et == "purchase":
                hs["purchases"] += int(cnt)

        # Price stats & buckets
        prices = df["price"].to_numpy()
        pos = prices[prices > 0]
        if len(pos):
            price_min = min(price_min, float(pos.min()))
            price_max = max(price_max, float(pos.max()))
            price_sum += float(pos.sum())
            price_pos_count += int(len(pos))
        price_buckets["$0"] += int((prices <= 0).sum())
        price_buckets["$0.01 - $50"] += int(((prices > 0) & (prices <= 50)).sum())
        price_buckets["$50 - $150"] += int(((prices > 50) & (prices <= 150)).sum())
        price_buckets["$150 - $500"] += int(((prices > 150) & (prices <= 500)).sum())
        price_buckets["$500 - $1,000"] += int(((prices > 500) & (prices <= 1000)).sum())
        price_buckets["$1,000+"] += int((prices > 1000).sum())

        # Uniques
        unique_products.update(df["product_id"].unique().tolist())
        unique_cat_ids.update(df["category_id"].unique().tolist())
        unique_cat_codes.update(df["category_code"].dropna().unique().tolist())
        unique_brands.update(df["brand"].dropna().unique().tolist())
        unique_users.update(df["user_id"].unique().tolist())

        # Brands aggregation
        df_b = df[df["brand"].notna()]
        b_all = df_b.groupby("brand", observed=True)["price"].agg(["count", "sum"])
        for b, row in b_all.iterrows():
            bs = str(b)
            brand_events[bs] += int(row["count"])
            brand_price_sum[bs] += float(row["sum"])
        df_bp = df_b[df_b["event_type"] == "purchase"]
        if len(df_bp):
            b_pur = df_bp.groupby("brand", observed=True)["price"].agg(["count", "sum"])
            for b, row in b_pur.iterrows():
                bs = str(b)
                brand_purchases[bs] += int(row["count"])
                brand_revenue[bs] += float(row["sum"])

        # Category aggregation
        df_c = df[df["category_code"].notna()]
        c_all = df_c.groupby("category_code", observed=True)["price"].agg(["count", "sum"])
        for c, row in c_all.iterrows():
            cs = str(c)
            cat_events[cs] += int(row["count"])
            cat_price_sum[cs] += float(row["sum"])
        df_cp = df_c[df_c["event_type"] == "purchase"]
        if len(df_cp):
            c_pur = df_cp.groupby("category_code", observed=True)["price"].agg(["count", "sum"])
            for c, row in c_pur.iterrows():
                cs = str(c)
                cat_purchases[cs] += int(row["count"])
                cat_revenue[cs] += float(row["sum"])

        # Frequent product metadata & counts (fast filtered subset)
        if freq_ids:
            df_f = df[df["product_id"].isin(freq_ids)]
            if len(df_f):
                # Capture metadata for unseen frequent products
                missing_mask = ~df_f["product_id"].isin(prod_meta.keys())
                if missing_mask.any():
                    first_rows = df_f[missing_mask].drop_duplicates("product_id")
                    for r in first_rows.itertuples(index=False):
                        pid = int(r.product_id)
                        prod_meta[pid] = {
                            "product_id": pid,
                            "category_id": str(r.category_id),
                            "category_code": "" if pd.isna(r.category_code) else str(r.category_code),
                            "brand": "" if pd.isna(r.brand) else str(r.brand),
                            "price": round(float(r.price), 2),
                        }
                # Aggregate counts per frequent product
                pf_et = df_f.groupby(["product_id", "event_type"], observed=True)["price"].agg(["count", "sum"])
                for (pid, et), row in pf_et.iterrows():
                    p_int = int(pid)
                    cnt = int(row["count"])
                    if et == "view":
                        prod_views[p_int] += cnt
                    elif et == "cart":
                        prod_carts[p_int] += cnt
                    elif et == "purchase":
                        prod_purchases[p_int] += cnt
                        prod_revenue[p_int] += float(row["sum"])

        # Collect diverse samples (4 rows of each event_type per chunk with non-null brand & category_code)
        rich = df[df["brand"].notna() & df["category_code"].notna() & df["user_session"].notna()]
        for et in ("view", "cart", "purchase"):
            need = target_per_type - len(samples_by_type[et])
            if need <= 0:
                continue
            sub = rich[rich["event_type"] == et]
            if len(sub) == 0:
                continue
            take = min(4, need, len(sub))
            picked = sub.iloc[:: max(1, len(sub) // take)][:take]
            for r in picked.itertuples(index=False):
                sess = str(r.user_session)
                samples_by_type[et].append(
                    {
                        "event_time": str(r.event_time),
                        "event_type": str(r.event_type),
                        "product_id": int(r.product_id),
                        "category_id": str(r.category_id),
                        "category_code": str(r.category_code),
                        "brand": str(r.brand),
                        "price": round(float(r.price), 2),
                        "user_id": int(r.user_id),
                        "user_session": sess,
                        "partition_id": session_partition(sess),
                    }
                )

        if (chunk_idx + 1) % 5 == 0:
            print(f"  processed {total_rows:,} rows in {time.perf_counter() - t0:.1f}s...")

    # Total sessions from preprocessing_stats.csv
    total_sessions = 0
    pstats_path = config.RESULTS_DIR / "preprocessing_stats.csv"
    if pstats_path.exists():
        with pstats_path.open("r", encoding="utf-8") as f:
            for r in csv.DictReader(f):
                total_sessions += int(r["num_baskets"])

    # Build top brands, categories, products
    top_brands = []
    for b, ev in sorted(brand_events.items(), key=lambda x: -x[1])[:20]:
        top_brands.append(
            {
                "brand": b,
                "events": ev,
                "purchases": brand_purchases[b],
                "revenue": round(brand_revenue[b], 2),
                "avg_price": round(brand_price_sum[b] / max(ev, 1), 2),
            }
        )

    top_categories = []
    for c, ev in sorted(cat_events.items(), key=lambda x: -x[1])[:20]:
        top_categories.append(
            {
                "category_code": c,
                "events": ev,
                "purchases": cat_purchases[c],
                "revenue": round(cat_revenue[c], 2),
                "avg_price": round(cat_price_sum[c] / max(ev, 1), 2),
            }
        )

    # Enrich catalog with counts
    catalog: Dict[str, Dict[str, object]] = {}
    for pid, meta in prod_meta.items():
        catalog[str(pid)] = {
            **meta,
            "views": prod_views[pid],
            "carts": prod_carts[pid],
            "purchases": prod_purchases[pid],
            "revenue": round(prod_revenue[pid], 2),
        }

    top_products = sorted(
        catalog.values(),
        key=lambda x: (x["purchases"], x["views"]),
        reverse=True,
    )[:30]

    column_utilization = [
        {
            "column": "event_time",
            "dtype": "UTC Timestamp",
            "non_null": non_null_counts["event_time"],
            "pct_present": round(100.0 * non_null_counts["event_time"] / total_rows, 2),
            "role": "Temporal Traffic & Peak-Hour Analysis",
            "how_used": f"Spans {date_min} to {date_max}; powers daily 31-day sales trends and 24-hour shopping peak profiling.",
        },
        {
            "column": "event_type",
            "dtype": "Categorical (3 values)",
            "non_null": non_null_counts["event_type"],
            "pct_present": round(100.0 * non_null_counts["event_type"] / total_rows, 2),
            "role": "Conversion Funnel & Basket Filter",
            "how_used": f"Tracks {event_counts['view']:,} views, {event_counts['cart']:,} carts, and {event_counts['purchase']:,} purchases; selects high-density view baskets per Part 1 rule.",
        },
        {
            "column": "product_id",
            "dtype": "int64",
            "non_null": non_null_counts["product_id"],
            "pct_present": round(100.0 * non_null_counts["product_id"] / total_rows, 2),
            "role": "Core Apriori / SON Mining Key",
            "how_used": f"{len(unique_products):,} distinct products packed into int32 binary arrays; Apriori prunes 99.93% of pairs to mine 4,551 items & 6,712 rules.",
        },
        {
            "column": "category_id",
            "dtype": "int64",
            "non_null": non_null_counts["category_id"],
            "pct_present": round(100.0 * non_null_counts["category_id"] / total_rows, 2),
            "role": "Numeric Taxonomy ID",
            "how_used": f"{len(unique_cat_ids):,} unique store taxonomy IDs preserved in the product catalog to link even unlabelled items.",
        },
        {
            "column": "category_code",
            "dtype": "Hierarchical String",
            "non_null": non_null_counts["category_code"],
            "pct_present": round(100.0 * non_null_counts["category_code"] / total_rows, 2),
            "role": "Category-Level Co-Purchase Rules",
            "how_used": f"{len(unique_cat_codes):,} readable categories (e.g., electronics.smartphone) mapped to 54 cross-category association rules.",
        },
        {
            "column": "brand",
            "dtype": "String",
            "non_null": non_null_counts["brand"],
            "pct_present": round(100.0 * non_null_counts["brand"] / total_rows, 2),
            "role": "Brand Analytics & Rule Readability",
            "how_used": f"{len(unique_brands):,} brands aggregated for market-share & revenue charts and attached to all 6,712 mined product rules.",
        },
        {
            "column": "price",
            "dtype": "float64 (USD)",
            "non_null": non_null_counts["price"],
            "pct_present": round(100.0 * non_null_counts["price"] / total_rows, 2),
            "role": "Revenue, Price Tiers & Basket Value",
            "how_used": f"Avg ${price_sum/max(price_pos_count,1):.2f} (max ${price_max:,.2f}); computes ${event_value_sum['purchase']/1e6:.2f}M October purchase revenue & item price labels.",
        },
        {
            "column": "user_id",
            "dtype": "int64",
            "non_null": non_null_counts["user_id"],
            "pct_present": round(100.0 * non_null_counts["user_id"] / total_rows, 2),
            "role": "Shopper Reach & Repeat-Visit Analysis",
            "how_used": f"{len(unique_users):,} unique shoppers across {total_sessions:,} sessions (~{total_sessions/max(len(unique_users),1):.2f} sessions/shopper).",
        },
        {
            "column": "user_session",
            "dtype": "UUID String",
            "non_null": non_null_counts["user_session"],
            "pct_present": round(100.0 * non_null_counts["user_session"] / total_rows, 2),
            "role": "Basket Grouping & 24-Partition Distribution Key",
            "how_used": "Defines each shopping basket and hashes via blake2b(user_session) mod 24 so every session stays intact on one worker.",
        },
    ]

    profile = {
        "dataset_name": "REES46 eCommerce Behavior Data (2019-Oct.csv)",
        "file_size_gb": round(csv_path.stat().st_size / (1024**3), 3),
        "total_rows": total_rows,
        "date_min": date_min,
        "date_max": date_max,
        "profile_time_s": round(time.perf_counter() - t0, 2),
        "unique_counts": {
            "products": len(unique_products),
            "category_ids": len(unique_cat_ids),
            "category_codes": len(unique_cat_codes),
            "brands": len(unique_brands),
            "users": len(unique_users),
            "sessions": total_sessions,
        },
        "event_funnel": {
            "view": {"count": event_counts["view"], "value_usd": round(event_value_sum["view"], 2)},
            "cart": {"count": event_counts["cart"], "value_usd": round(event_value_sum["cart"], 2)},
            "purchase": {"count": event_counts["purchase"], "value_usd": round(event_value_sum["purchase"], 2)},
        },
        "price_stats": {
            "min": round(price_min, 2) if price_min < float("inf") else 0.0,
            "avg": round(price_sum / max(price_pos_count, 1), 2),
            "max": round(price_max, 2),
            "total_purchase_revenue": round(event_value_sum["purchase"], 2),
            "buckets": price_buckets,
        },
        "columns": column_utilization,
        "daily_events": [
            {"date": d, **daily_stats[d]} for d in sorted(daily_stats.keys())
        ],
        "hourly_events": [
            {"hour": h, **hourly_stats[h]} for h in range(24)
        ],
        "top_brands": top_brands,
        "top_categories": top_categories,
        "top_products": top_products,
    }

    out_profile = config.RESULTS_DIR / "dataset_rich_profile.json"
    out_catalog = config.RESULTS_DIR / "product_catalog.json"
    out_samples = config.RESULTS_DIR / "sample_events.json"

    out_profile.write_text(json.dumps(profile, indent=2), encoding="utf-8")
    out_catalog.write_text(json.dumps(catalog), encoding="utf-8")
    samples = samples_by_type["purchase"] + samples_by_type["cart"] + samples_by_type["view"]
    out_samples.write_text(json.dumps(samples, indent=2), encoding="utf-8")

    print(f"\n[Profile] DONE in {profile['profile_time_s']}s!")
    print(f"  Rows: {total_rows:,} | Products: {len(unique_products):,} | Brands: {len(unique_brands):,} | Users: {len(unique_users):,}")
    print(f"  Purchase Revenue: ${event_value_sum['purchase']:,.2f} across {event_counts['purchase']:,} purchases")
    print(f"  Enriched catalog entries: {len(catalog):,} | Sample events: {len(samples)}")
    print(f"  Saved: {out_profile}, {out_catalog}, {out_samples}")


def main() -> None:
    parser = argparse.ArgumentParser(description="Profile all 9 columns of 2019-Oct.csv")
    parser.add_argument("--csv", type=Path, default=DEFAULT_CSV)
    parser.add_argument("--chunksize", type=int, default=1_500_000)
    args = parser.parse_args()
    run_profile(args.csv, chunksize=args.chunksize)


if __name__ == "__main__":
    main()
