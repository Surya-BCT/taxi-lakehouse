# Legacy pipeline: issues and baseline

`legacy/legacy_pipeline.py` is a deliberately old-style job: one script, a full reload on every run, HiveQL-style SQL, CSV output, many small files, and no data cleaning. These numbers are the "before" baseline for the Databricks Lakehouse migration.

## Baseline (local laptop, PySpark 3.5, Jan to Jun 2024, 20,332,093 input rows)

| Metric | Value |
|---|---|
| Runtime (median of 3 runs) | 30.8 s (runs: 41.8, 30.8, 21.6; first run cold) |
| Output table | `legacy.revenue_by_zone_hour` (pickup zone per hour) |
| Output rows | 509,658 |
| Output files | 200 CSV files, ~165 KB average, 33 MB total |

## Issues

| # | Issue | Evidence | Impact |
|---|---|---|---|
| 1 | Full reload every run | `mode("overwrite")` rewrites all history | Runtime and compute grow with every month of history, even when only one month is new. |
| 2 | CSV output, no types | 33 MB for 509,658 rows; Spark warns the table is not Hive-compatible (no SerDe for CSV) | Every reader re-parses text and reads every column; a failed write can leave a half-written table; real Hive cannot read it. |
| 3 | Small files | 200 files, ~1000x below the 128 MB target size | 200 file opens and 200 tasks to read 33 MB; reads slow down as files pile up. |
| 4 | Out-of-range dates | 39 trips dated 2002, 2008, 2009, Dec 2023, Jul 2024 and 2026 | Revenue appears in years with no real data. Matches the 39 rows found in the raw check. |
| 5 | Zero or negative fares | 324,080 trips with fare <= 0; 13 zone-hours with negative revenue | Averages are pulled down; the report shows negative revenue. |
| 6 | Unknown zones look valid | 76,985 trips (0.38%) under "Unknown" or "N/A" boroughs; 0 nulls | Bad location data hides as a real borough, so nobody notices it. |
| 7 | String-to-int join key | `LocationID` read from CSV as string, joined to integer `PULocationID` | Spark casts silently; values like "01" or "1.0" could fail to match without any error. |
| 8 | One script, no tests, hard-coded paths | `legacy/legacy_pipeline.py` | Nothing to unit test, no way to rerun one stage, only runs from the repo root. |

## What the new pipeline must fix

- Load only new data (incremental, safe to re-run).
- Store as Delta with types, transactions and right-sized files.
- Clean and quarantine bad rows in Silver.
- Cast join keys explicitly and test the logic in `tests/`.
- Reconcile row counts and revenue totals between legacy and new.
