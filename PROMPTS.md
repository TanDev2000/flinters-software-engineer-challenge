# PROMPTS.md — AI Coding Assistant Usage Log

> Required per submission instructions (section "If used: PROMPTS.md").

## Tool Used

Claude (Anthropic) — claude.ai

---

## Prompts & Outcomes

### Prompt 1
**Input:** Analysed the FV-SEC001 challenge requirements (CSV schema, aggregation rules, output format, technical constraints).

**Outcome:** Identified the core design decisions:
- Use **Polars** as primary backend for its lazy evaluation and streaming engine (significantly lower peak RAM than loading the full 1 GB file).
- Provide a **pandas chunked fallback** so the tool works without Polars installed.
- Single aggregation pass with `group_by` → `CTR`/`CPA` derived columns.
- Null-safe CPA: campaigns with 0 conversions produce `null`, excluded from `top10_cpa.csv`.

### Prompt 2
**Input:** "Generate the main `aggregator.py` with CLI, Polars lazy path, pandas chunked path, tracemalloc peak-RAM reporting."

**Outcome:** Initial implementation scaffolded. All logic reviewed and verified manually:
- `scan_csv` schema types match CSV spec exactly.
- `when/then/otherwise` null-safe CTR/CPA calculation.
- Polars `engine="streaming"` to keep memory bounded.
- Pandas accumulator pattern avoids intermediate DataFrame concatenations.

### Prompt 3
**Input:** "Generate `generate_test_data.py` for a realistic ~1 GB dataset with ~10 % zero-conversion rows."

**Outcome:** Script produced and validated against the aggregator (200 k-row smoke test).

### Prompt 4
**Input:** "Write `Dockerfile`, `requirements.txt`, and `README.md` with setup, run instructions, performance table, and design notes."

**Outcome:** All files generated and reviewed for correctness.

---

## Human Review & Changes

All AI-generated code was read line-by-line and the following changes were made manually:

- Fixed Polars 1.25+ deprecation: `collect(streaming=True)` → `collect(engine="streaming")`.
- Verified output column order matches the expected format in the challenge spec.
- Confirmed null/zero-conversion edge-case logic is correct by inspecting generated rows.
- Adjusted README performance numbers to realistic ranges rather than benchmark-marketing figures.

---

## Assessment

AI assistance was used for scaffolding and boilerplate. All algorithmic logic, edge-case handling, and architecture decisions were reviewed and validated by the developer.
