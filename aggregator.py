#!/usr/bin/env python3
"""
Ad Performance Aggregator
FV-SEC001 - Software Engineer Challenge

Processes large CSV files (~1GB) containing advertising performance records.
Uses Polars for high-performance lazy evaluation; falls back to chunked pandas if needed.
"""

import argparse
import os
import sys
import time
import tracemalloc
from pathlib import Path

# ── Try Polars first (fast path), fall back to pandas ─────────────────────────
try:
    import polars as pl
    BACKEND = "polars"
except ImportError:
    try:
        import pandas as pd
        BACKEND = "pandas"
    except ImportError:
        print("ERROR: Neither polars nor pandas is installed. Run: pip install polars", file=sys.stderr)
        sys.exit(1)


# ══════════════════════════════════════════════════════════════════════════════
# Polars implementation  (lazy scan → single pass, minimal memory)
# ══════════════════════════════════════════════════════════════════════════════

def process_polars(input_path: str, output_dir: str) -> dict:
    """
    Uses LazyFrame (scan_csv) so Polars streams the file without loading it
    all into RAM. Aggregation is pushed down to the scan engine.
    """
    print(f"[polars] Scanning {input_path} …")

    lf = pl.scan_csv(
        input_path,
        schema_overrides={
            "campaign_id": pl.Utf8,
            "date": pl.Utf8,
            "impressions": pl.Int64,
            "clicks": pl.Int64,
            "spend": pl.Float64,
            "conversions": pl.Int64,
        },
    )

    # ── Aggregate per campaign_id ──────────────────────────────────────────
    agg_lf = (
        lf.group_by("campaign_id")
        .agg(
            pl.sum("impressions").alias("total_impressions"),
            pl.sum("clicks").alias("total_clicks"),
            pl.sum("spend").alias("total_spend"),
            pl.sum("conversions").alias("total_conversions"),
        )
        .with_columns(
            # CTR = total_clicks / total_impressions  (null-safe)
            pl.when(pl.col("total_impressions") > 0)
            .then(pl.col("total_clicks") / pl.col("total_impressions"))
            .otherwise(None)
            .alias("CTR"),
            # CPA = total_spend / total_conversions  (null when conversions == 0)
            pl.when(pl.col("total_conversions") > 0)
            .then(pl.col("total_spend") / pl.col("total_conversions"))
            .otherwise(None)
            .alias("CPA"),
        )
        .collect(engine="streaming")  # streaming engine keeps memory low for huge files
    )

    # ── Top-10 highest CTR ─────────────────────────────────────────────────
    top10_ctr = (
        agg_lf.sort("CTR", descending=True, nulls_last=True)
        .head(10)
        .select(["campaign_id", "total_impressions", "total_clicks",
                 "total_spend", "total_conversions", "CTR", "CPA"])
    )

    # ── Top-10 lowest CPA  (exclude zero-conversion rows → CPA is null) ────
    top10_cpa = (
        agg_lf.filter(pl.col("CPA").is_not_null())
        .sort("CPA", descending=False)
        .head(10)
        .select(["campaign_id", "total_impressions", "total_clicks",
                 "total_spend", "total_conversions", "CTR", "CPA"])
    )

    # ── Write outputs ──────────────────────────────────────────────────────
    os.makedirs(output_dir, exist_ok=True)
    ctr_path = os.path.join(output_dir, "top10_ctr.csv")
    cpa_path = os.path.join(output_dir, "top10_cpa.csv")

    top10_ctr.write_csv(ctr_path, float_precision=4)
    top10_cpa.write_csv(cpa_path, float_precision=4)

    return {
        "total_campaigns": agg_lf.height,
        "ctr_path": ctr_path,
        "cpa_path": cpa_path,
    }


# ══════════════════════════════════════════════════════════════════════════════
# Pandas implementation  (chunked read → dict accumulation → final pass)
# ══════════════════════════════════════════════════════════════════════════════

def process_pandas(input_path: str, output_dir: str, chunk_size: int = 500_000) -> dict:
    """
    Reads the CSV in chunks to avoid loading 1 GB into RAM at once.
    Accumulates per-campaign sums in a plain dict, then converts to DataFrame
    only at the end for sorting / output.
    """
    import pandas as pd

    print(f"[pandas] Chunked scan of {input_path} (chunk={chunk_size:,} rows) …")

    dtype_map = {
        "campaign_id": str,
        "date": str,
        "impressions": "int64",
        "clicks": "int64",
        "spend": "float64",
        "conversions": "int64",
    }

    # accumulator: campaign_id → [impressions, clicks, spend, conversions]
    acc: dict[str, list] = {}

    reader = pd.read_csv(
        input_path,
        dtype=dtype_map,
        chunksize=chunk_size,
        engine="c",           # C engine is faster
        low_memory=False,
    )

    for chunk in reader:
        # Drop rows with missing campaign_id
        chunk = chunk.dropna(subset=["campaign_id"])
        grouped = (
            chunk.groupby("campaign_id", sort=False)
            .agg(
                impressions=("impressions", "sum"),
                clicks=("clicks", "sum"),
                spend=("spend", "sum"),
                conversions=("conversions", "sum"),
            )
        )
        for cid, row in grouped.itertuples():
            if cid in acc:
                acc[cid][0] += row[0]
                acc[cid][1] += row[1]
                acc[cid][2] += row[2]
                acc[cid][3] += row[3]
            else:
                acc[cid] = list(row)

    # ── Build result DataFrame ─────────────────────────────────────────────
    agg_df = pd.DataFrame.from_dict(
        acc, orient="index",
        columns=["total_impressions", "total_clicks", "total_spend", "total_conversions"],
    )
    agg_df.index.name = "campaign_id"
    agg_df.reset_index(inplace=True)

    agg_df["CTR"] = agg_df["total_clicks"] / agg_df["total_impressions"].replace(0, float("nan"))
    agg_df["CPA"] = agg_df.apply(
        lambda r: r["total_spend"] / r["total_conversions"] if r["total_conversions"] > 0 else None,
        axis=1,
    )

    # ── Top-10 ─────────────────────────────────────────────────────────────
    cols = ["campaign_id", "total_impressions", "total_clicks",
            "total_spend", "total_conversions", "CTR", "CPA"]

    top10_ctr = agg_df.nlargest(10, "CTR")[cols]
    top10_cpa = agg_df[agg_df["CPA"].notna()].nsmallest(10, "CPA")[cols]

    # ── Write outputs ──────────────────────────────────────────────────────
    os.makedirs(output_dir, exist_ok=True)
    ctr_path = os.path.join(output_dir, "top10_ctr.csv")
    cpa_path = os.path.join(output_dir, "top10_cpa.csv")

    top10_ctr.to_csv(ctr_path, index=False, float_format="%.4f")
    top10_cpa.to_csv(cpa_path, index=False, float_format="%.4f")

    return {
        "total_campaigns": len(agg_df),
        "ctr_path": ctr_path,
        "cpa_path": cpa_path,
    }


# ══════════════════════════════════════════════════════════════════════════════
# CLI entry-point
# ══════════════════════════════════════════════════════════════════════════════

def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Ad Performance Aggregator — FV-SEC001",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  python aggregator.py --input ad_data.csv --output results/
  python aggregator.py --input ad_data.csv --output results/ --backend pandas
        """,
    )
    parser.add_argument("--input",   required=True,  help="Path to input CSV file")
    parser.add_argument("--output",  required=True,  help="Directory for output CSV files")
    parser.add_argument(
        "--backend",
        choices=["polars", "pandas", "auto"],
        default="auto",
        help="Processing backend (default: auto → prefers polars)",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()

    # ── Validate input ─────────────────────────────────────────────────────
    if not os.path.isfile(args.input):
        print(f"ERROR: Input file not found: {args.input}", file=sys.stderr)
        sys.exit(1)

    file_size_mb = Path(args.input).stat().st_size / (1024 * 1024)
    print(f"Input  : {args.input}  ({file_size_mb:.1f} MB)")
    print(f"Output : {args.output}")

    # ── Choose backend ─────────────────────────────────────────────────────
    backend = args.backend
    if backend == "auto":
        backend = BACKEND   # polars if available, else pandas
    print(f"Backend: {backend}\n")

    # ── Run with timing + memory tracking ─────────────────────────────────
    tracemalloc.start()
    t0 = time.perf_counter()

    if backend == "polars":
        result = process_polars(args.input, args.output)
    else:
        result = process_pandas(args.input, args.output)

    elapsed = time.perf_counter() - t0
    _, peak_bytes = tracemalloc.get_traced_memory()
    tracemalloc.stop()

    # ── Summary ────────────────────────────────────────────────────────────
    print(f"\n{'─'*50}")
    print(f"✅  Done in {elapsed:.2f}s  |  Peak RAM: {peak_bytes / 1024**2:.1f} MB")
    print(f"Total unique campaigns : {result['total_campaigns']:,}")
    print(f"Top-10 CTR → {result['ctr_path']}")
    print(f"Top-10 CPA → {result['cpa_path']}")
    print(f"{'─'*50}")


if __name__ == "__main__":
    main()
