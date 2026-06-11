#!/usr/bin/env python3
"""
generate_test_data.py

Generates a realistic ad_data.csv (~1 GB) for testing aggregator.py locally.
Uses buffered writes to stay memory-efficient.

Usage:
    python generate_test_data.py                        # default ~1 GB
    python generate_test_data.py --rows 5000000        # custom row count
    python generate_test_data.py --rows 100000 --out sample.csv  # quick sample
"""

import argparse
import csv
import os
import random
import sys
import time
from datetime import date, timedelta

CAMPAIGN_COUNT = 500          # 500 unique campaign IDs
DATE_START = date(2024, 1, 1)
DATE_RANGE_DAYS = 365
WRITE_BUFFER = 50_000          # rows before flush


def generate(output_path: str, target_rows: int) -> None:
    campaign_ids = [f"CMP{str(i).zfill(3)}" for i in range(1, CAMPAIGN_COUNT + 1)]
    dates = [str(DATE_START + timedelta(days=d)) for d in range(DATE_RANGE_DAYS)]

    t0 = time.perf_counter()
    print(f"Generating {target_rows:,} rows → {output_path}")

    with open(output_path, "w", newline="", buffering=1 << 20) as f:  # 1 MB write buffer
        writer = csv.writer(f)
        writer.writerow(["campaign_id", "date", "impressions", "clicks", "spend", "conversions"])

        buffer = []
        for i in range(target_rows):
            cid = random.choice(campaign_ids)
            dt = random.choice(dates)
            impressions = random.randint(1_000, 50_000)
            # CTR roughly 0.5 – 8 %
            clicks = random.randint(int(impressions * 0.005), int(impressions * 0.08))
            spend = round(random.uniform(5.0, 500.0), 2)
            # ~10 % of rows have 0 conversions (tests null CPA handling)
            conversions = 0 if random.random() < 0.10 else random.randint(1, max(1, clicks // 5))
            buffer.append((cid, dt, impressions, clicks, spend, conversions))

            if len(buffer) >= WRITE_BUFFER:
                writer.writerows(buffer)
                buffer.clear()
                if (i + 1) % 1_000_000 == 0:
                    elapsed = time.perf_counter() - t0
                    size_mb = os.path.getsize(output_path) / (1024 * 1024)
                    print(f"  {i+1:>10,} rows  {elapsed:5.1f}s  {size_mb:6.0f} MB")

        if buffer:
            writer.writerows(buffer)

    size_mb = os.path.getsize(output_path) / (1024 * 1024)
    elapsed = time.perf_counter() - t0
    print(f"\nDone: {target_rows:,} rows  {size_mb:.1f} MB  in {elapsed:.1f}s")


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Generate synthetic ad performance CSV")
    p.add_argument("--rows", type=int, default=8_000_000, help="Number of rows (default ~1 GB)")
    p.add_argument("--out",  type=str, default="ad_data.csv", help="Output filename")
    return p.parse_args()


if __name__ == "__main__":
    args = parse_args()
    generate(args.out, args.rows)
