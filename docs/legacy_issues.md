# Legacy pipeline: issues and baseline

## Baseline (local laptop, 6 months, 20,332,093 input rows)
| Metric | Value |
|---|---|
| Runtime (median of 3) | 30.8 s (runs: 41.8, 30.8, 21.6) |
| Output rows | 509,658 |
| Output files | 200 CSV (~165 KB avg, 33 MB total) |

## Issues
| # | Issue | Evidence | Impact |
|---|---|---|---|
| 1 | Full reload every run | mode("overwrite") | |
| 2 | CSV output, no types | 33 MB for 509,658 rows; not Hive-compatible (SerDe warning) | |
| 3 | Small files | 200 files, ~1000x below 128 MB | |
| 4 | Out-of-range dates | ___ trips (2002, 2008, 2026) | |
| 5 | Zero or negative fares | 324,080 trips; ___ negative-revenue rows | |
| 6 | Unknown zones look valid | ___ trips in Unknown/N/A | |
| 7 | String-to-int join key | LocationID read as string | |
| 8 | No tests, hard-coded paths, one script | legacy_pipeline.py | |

