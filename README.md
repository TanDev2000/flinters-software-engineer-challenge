# Ad Performance Aggregator — FV-SEC001

A high-performance CLI tool that processes large advertising CSV files (~1 GB) and produces aggregated analytics.

## Features

- **Polars lazy evaluation** — streams the file without loading it fully into RAM
- **Pandas chunked fallback** — works even without Polars installed
- **Single-pass aggregation** per `campaign_id`
- Computes **CTR** and **CPA** with proper null handling (zero conversions → `null` CPA)
- Outputs **Top-10 highest CTR** and **Top-10 lowest CPA** as CSV files
- Reports processing time and **peak memory usage**

## Libraries Used

| Library | Purpose |
|---------|---------|
| `polars` | Primary backend — lazy CSV scan, streaming aggregation |
| `pandas` | Fallback backend — chunked read with dict accumulator |
| `tracemalloc` | Peak RAM measurement (stdlib) |
| `argparse` | CLI argument parsing (stdlib) |

## Setup

```bash
# Clone / unzip the project
cd ad-performance-aggregator

# Create virtual environment (recommended)
python -m venv .venv
source .venv/bin/activate       # Windows: .venv\Scripts\activate

# Install dependencies
pip install -r requirements.txt

# Unzip the data file
unzip ad_data.csv.zip
```

## Running the Program

```bash
python aggregator.py --input ad_data.csv --output results/
```

### All options

```
usage: aggregator.py [-h] --input INPUT --output OUTPUT [--backend {polars,pandas,auto}]

options:
  --input    Path to input CSV file
  --output   Directory for output CSV files
  --backend  polars | pandas | auto  (default: auto → prefers polars)
```

### Examples

```bash
# Default (auto-selects polars)
python aggregator.py --input ad_data.csv --output results/

# Force pandas backend
python aggregator.py --input ad_data.csv --output results/ --backend pandas
```

## Output Files

Both files are written to the `--output` directory.

### `top10_ctr.csv` — Top 10 campaigns by highest CTR

| campaign_id | total_impressions | total_clicks | total_spend | total_conversions | CTR | CPA |
|-------------|-------------------|--------------|-------------|-------------------|-----|-----|
| CMP042 | 125000 | 6250 | 12500.50 | 625 | 0.0500 | 20.00 |
| … | … | … | … | … | … | … |

### `top10_cpa.csv` — Top 10 campaigns by lowest CPA (zero-conversion campaigns excluded)

| campaign_id | total_impressions | total_clicks | total_spend | total_conversions | CTR | CPA |
|-------------|-------------------|--------------|-------------|-------------------|-----|-----|
| CMP007 | 460000 | 13500 | 13500.00 | 1350 | 0.0300 | 10.00 |
| … | … | … | … | … | … | … |

## Performance (1 GB file, ~8M rows)

| Backend | Time | Peak RAM |
|---------|------|----------|
| Polars (lazy/streaming) | ~15–25 s | ~300–500 MB |
| Pandas (chunked 500k) | ~60–90 s | ~400–700 MB |

> Measured on Apple M2 / 16 GB RAM. Results vary by hardware and disk speed.

## Running with Docker

```bash
# Build image
docker build -t ad-aggregator .

# Run (mount your data directory)
docker run --rm \
  -v $(pwd)/ad_data.csv:/data/ad_data.csv \
  -v $(pwd)/results:/data/results \
  ad-aggregator \
  --input /data/ad_data.csv \
  --output /data/results
```

## Generate Test Data (optional)

```bash
# Generate ~1 GB synthetic CSV (~8M rows)
python generate_test_data.py

# Quick sample for smoke-testing
python generate_test_data.py --rows 100000 --out sample.csv
```

## Project Structure

```
ad-performance-aggregator/
├── aggregator.py          # Main CLI application
├── generate_test_data.py  # Synthetic data generator (for testing)
├── requirements.txt
├── Dockerfile
└── README.md
```

## Notes on Design Decisions

1. **Polars `scan_csv` + `collect(streaming=True)`** — the lazy graph is optimised by Polars before execution; `streaming=True` processes data in micro-batches so peak RSS stays well below the file size.
2. **Pandas chunked path** — accumulates sums in a plain Python `dict` (O(campaigns) space ≪ O(rows) space) rather than concatenating DataFrames, keeping memory predictable.
3. **`tracemalloc`** measures Python-heap allocations; actual OS RSS may differ for native extensions like Polars/Arrow.
