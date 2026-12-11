# Taxi Lakehouse: project journal

A plain-language record of what I built, what I learned, and the real numbers from my own runs.

**Goal:** migrate a legacy NYC taxi Spark pipeline to a Databricks Lakehouse, at USD 0 cost.

**Story so far, in one line:** Built a deliberately flawed legacy Spark pipeline on 20.3M NYC taxi trips and measured its baseline (30.8 s, 200 small files, 0.38% unattributed trips) to justify and benchmark a Lakehouse migration.

---

## Part 1: What I have done so far

### Step 1: Local setup

**What I built**

- WSL Ubuntu on Windows, so I work in a real Linux shell.
- Java 17, installed system-wide with `apt`.
- Python 3.11, managed by `uv`.
- A project virtual environment (`.venv`) containing PySpark 3.5, pytest (tests), chispa (comparing Spark DataFrames in tests) and ruff (linting and formatting).
- VS Code connected to WSL, so the editor runs against the Linux files and Python.

**What I learned**

- **System tools live outside the venv, project libraries live inside it.** Java is a system tool: one copy for the whole machine. PySpark, pytest and the others are project libraries: they sit in `.venv`, so each project can pin its own versions without clashing.
- **Why Spark needs Java.** Spark itself is written in Scala and runs on the JVM (Java Virtual Machine). PySpark is a Python front end: my Python code sends instructions through a bridge (py4j) to a JVM process that does the real work. No Java means no JVM, which means Spark cannot start.

### Step 2: GitHub repo

**What I built**

- The public repo `Surya-BCT/taxi-lakehouse`.
- A folder skeleton (`scripts/`, `src/taxi/`, `tests/`, `legacy/`, `docs/`, `notebooks/`, `resources/`, `benchmarks/`).
- A `.gitignore` that keeps data, the venv, Spark output, and secrets (`.env`, `.databrickscfg`) out of git.
- Two long-lived branches: `main` (stable) and `dev` (integration).
- `gh` CLI login, so I can manage GitHub from the terminal.

**What I learned**

- `git config` sets my name and email for commits.
- `git init`, `git commit` and `git push` are the basic loop.
- If the remote URL is wrong, `git remote set-url origin <url>` fixes it without starting over.

### Step 3: Data

**What I built**

- `scripts/download_data.py`, which downloads six months (Jan to Jun 2024) of NYC yellow taxi trip Parquet files plus the taxi zone lookup CSV.
  - It is **idempotent**: running it twice gives the same result as running it once. It skips files it already has.
  - It downloads to a `.part` temp file first and only renames it to the final name when the download completes. A half-finished download never looks like a finished file.
- `scripts/check_data.py`, which loads the raw data with Spark and prints counts and data-quality checks.
- My first feature-branch pull request, merged into `dev`.

**Real numbers from the raw data**

| Check | Value |
|---|---|
| Trips (6 months) | 20,332,093 |
| Zones | 265 |
| Trips with fare <= 0 | 324,080 |
| Trips with distance <= 0 | 364,322 |
| Trips dated outside Jan to Jun 2024 | 39 |

### Step 4: Legacy pipeline

**What I built**

- `legacy/legacy_pipeline.py`: a deliberately old-style job. It:
  1. starts Spark **with Hive support**,
  2. reads the trip Parquet files and the zone CSV,
  3. registers both as temporary views and runs HiveQL-style SQL with a `LEFT JOIN` from trips to zones,
  4. groups to one row per pickup date, hour, borough and zone (trip count, total revenue, average fare),
  5. forces 200 partitions and writes the result as a **CSV Hive table**, `legacy.revenue_by_zone_hour`, which produces 200 small files.
- `docs/legacy_issues.md`: the baseline numbers and a list of everything wrong with the job.

**Baseline numbers**

| Metric | Value |
|---|---|
| Median runtime (3 runs) | 30.8 s |
| Output rows | 509,658 |
| Output files | 200, about 165 KB each |
| Trips with unknown zone | 76,985 (0.38%) |
| Zone-hours with negative revenue | 13 |

**What I learned**

- **Lazy evaluation and actions.** Transformations (`select`, `join`, `groupBy`) only build a plan. Nothing runs until an action (`count`, `show`, `write`) asks for a result. That is why timing a single line of transformation code tells you nothing.
- **The Hive metastore** (`metastore_db/`, `spark-warehouse/`). See Part 3.
- **The small file problem.** Many tiny files are slow to read: each file costs an open, a metadata lookup and usually a task. The usual target is files of about 128 MB to 1 GB. Mine are about 165 KB.
- **AQE (Adaptive Query Execution).** Spark can change the plan while it runs, for example by merging small shuffle partitions. My explicit `repartition(200)` forces 200 output files no matter what AQE would choose.
- **Grain.** What one row of a table means. My output's grain is one pickup zone per date per hour.
- **Reconciliation.** Proving the new pipeline gives the same answers as the old one, by comparing row counts and totals.
- **Implicit casts.** The zone CSV is read as strings, but trips use integer location IDs. Spark casts silently in the join, which can hide mismatches.
- **Fair benchmarking.** The first run is "cold" (JVM start-up, empty caches) and slower. Run 3 times and report the median, not the best or the first run.

### Git and GitHub workflow

**What I built**

- Branch protection on `main` and `dev`, set from the CLI: a pull request is required, the rules apply to admins too, and force pushes are blocked.
- I tested the protection by trying a direct push and watching GitHub reject it.

**What I learned**

- **The branch, PR, merge, delete loop:** create a feature branch from `dev`, commit, push, open a PR, merge it, then delete the branch.
- **Three places a change can be:** the working folder (edited files), staging (`git add`, what goes into the next commit), and a commit (saved history).
- **The `-a` trap:** `git commit -a` stages every modified tracked file, including changes I did not mean to commit, and it skips new untracked files.
- **Never amend a pushed commit.** Amending rewrites history. Anyone who already has the old commit, including GitHub, now has a different history, and pushing needs a force push, which my protection rules block anyway.
- **Recovering lost work** from an old commit (git keeps history, so a committed change is hard to truly lose).

---

## Part 2: Legacy pipeline issues

These are the problems the Lakehouse migration must fix. Full evidence is in `docs/legacy_issues.md`.

| # | Issue | What is happening | Why it matters |
|---|---|---|---|
| 1 | Full reload every run | `mode("overwrite")` rewrites the whole history every time. | Cost and runtime grow every month, even when only one new month arrived. |
| 2 | CSV output, no types | The table is stored as plain text (33 MB for 509,658 rows). | Every reader re-parses text and reads every column. A failed write can leave a half-written table. Real Hive cannot read this table. |
| 3 | Small files | 200 files of about 165 KB, around 1000 times below a healthy size. | 200 file opens and 200 tasks just to read 33 MB. |
| 4 | Out-of-range dates | 39 trips dated 2002, 2008, 2009, Dec 2023, Jul 2024 and 2026. | Revenue shows up in years with no real data. |
| 5 | Zero or negative fares | 324,080 trips with fare <= 0; 13 zone-hours with negative revenue. | Averages are dragged down and the report shows negative revenue. |
| 6 | Unknown zones look valid | 76,985 trips (0.38%) fall under "Unknown" or "N/A" boroughs, with 0 nulls. | Bad location data looks like a real borough, so nobody notices it. |
| 7 | String-to-integer join key | `LocationID` from the CSV is a string, joined to integer `PULocationID`. | Spark casts silently; values such as "01" or "1.0" could fail to match with no error. |
| 8 | One script, no tests, hard-coded paths | Everything is in `legacy/legacy_pipeline.py`. | Nothing to unit test, no way to rerun one stage, and it only works from the repo root. |

**What the new pipeline must do:** load only new data and be safe to re-run; store Delta tables with types, transactions and right-sized files; clean and quarantine bad rows in Silver; cast join keys explicitly and test the logic; reconcile counts and revenue against the legacy output.

---

## Part 3: The Hive metastore, explained

### The big idea: data and metadata are stored separately

A table in Spark is really two things:

1. **The data:** the actual files with the rows (my 200 CSV files).
2. **The metadata:** facts *about* the data. The table's name, which database it belongs to, its columns and types, its file format (CSV), and the folder where its files live.

The **metastore** is the catalog that holds the metadata. Think of a library: the books on the shelves are the data, and the catalog card that says "this book is on shelf 4, it is in English, it has 300 pages" is the metadata. The metastore is the card catalog. It does not hold any rows.

This separation is what lets me write `SELECT * FROM legacy.revenue_by_zone_hour` instead of remembering a folder path, a file format and a schema.

### How it is set up in my project

My pipeline starts Spark like this:

```python
spark = SparkSession.builder.appName("legacy_taxi").enableHiveSupport().getOrCreate()
```

`enableHiveSupport()` tells Spark to keep a **persistent** catalog, one that survives after the script ends. I have no Hive server and no config file (`hive-site.xml`), so Spark uses the simplest default setup and creates two folders **in the directory I ran the script from**:

| Folder | What it is | What is inside |
|---|---|---|
| `metastore_db/` | The **metadata**. A small embedded database (Apache Derby) that Spark runs inside its own process. | Records saying: database `legacy` exists; table `revenue_by_zone_hour` belongs to it; it has these columns; its format is CSV; its files are at `.../spark-warehouse/legacy.db/revenue_by_zone_hour`. |
| `spark-warehouse/` | The **data**. The default "warehouse" folder where managed tables keep their files. | `legacy.db/revenue_by_zone_hour/part-00000-....csv` through `part-00199-....csv`. |

Both folders are in `.gitignore`, because they are generated output, not source code.

### What happens when I write the table

```python
spark.sql("CREATE DATABASE IF NOT EXISTS legacy")
report.repartition(200).write.mode("overwrite").format("csv") \
      .option("header", True).saveAsTable("legacy.revenue_by_zone_hour")
```

Step by step:

1. `CREATE DATABASE legacy` adds a database record to `metastore_db` and creates the folder `spark-warehouse/legacy.db/`. A database is just a namespace plus a folder.
2. `saveAsTable` is an **action**, so the whole lazy plan (read, join, group by) finally runs.
3. `repartition(200)` shuffles the result into 200 partitions. Each partition is written by one task as one file, which gives 200 CSV files in `spark-warehouse/legacy.db/revenue_by_zone_hour/`.
4. Because the mode is `overwrite`, the old table's files are deleted first and the whole table is rewritten.
5. Spark writes or updates the table's record in `metastore_db`: name, columns and types, format CSV, location.

This is a **managed table**: Spark owns both the metadata and the files. If I run `DROP TABLE legacy.revenue_by_zone_hour`, the metastore record **and the data files** are deleted. (An **external table** points at files somewhere else; dropping it removes only the metadata and leaves the files alone.)

Note the warning I saw: Spark said the table is not Hive-compatible. Spark records "this is a CSV data source table" in the metastore in its own Spark-specific way. Spark can read it back, but a real Hive engine would not know how to.

### What happens when I read the table

```python
spark.table("legacy.revenue_by_zone_hour").count()
# or
spark.sql("SELECT * FROM legacy.revenue_by_zone_hour")
```

1. Spark asks the metastore: "what is `legacy.revenue_by_zone_hour`?"
2. The metastore answers: CSV format, these columns, files at this folder.
3. Spark lists the 200 files in that folder and reads them, using the schema from the metastore.

I give only the table name; the metastore supplies the rest.

### Temp views are different

`trips_raw` and `zone_lookup` in my script are **temporary views** (`createOrReplaceTempView`). They live only in the memory of the current Spark session, are never written to `metastore_db`, and disappear when the script ends. They are names for a DataFrame, so I can use SQL on it. Only `legacy.revenue_by_zone_hour` is a real, persistent table.

### Ways to look inside it myself

Run these in a PySpark session started **from the repo root** with Hive support:

```python
spark = SparkSession.builder.enableHiveSupport().getOrCreate()

spark.sql("SHOW DATABASES").show()                       # should list default and legacy
spark.sql("SHOW TABLES IN legacy").show()                # revenue_by_zone_hour
spark.sql("DESCRIBE EXTENDED legacy.revenue_by_zone_hour").show(50, truncate=False)
# look for the rows: Type = MANAGED, Provider = csv, Location = .../spark-warehouse/...
spark.table("legacy.revenue_by_zone_hour").show(5)
```

And from the shell, to see the raw files directly:

```bash
ls spark-warehouse/legacy.db/revenue_by_zone_hour | head
ls spark-warehouse/legacy.db/revenue_by_zone_hour | wc -l
du -sh spark-warehouse/legacy.db/revenue_by_zone_hour
```

I can also skip the metastore completely and read the files by path, which is what any tool without access to the catalog has to do:

```python
spark.read.option("header", True).csv("spark-warehouse/legacy.db/revenue_by_zone_hour").count()
```

### Gotchas with this local setup

- **The folder you run from matters.** `metastore_db/` and `spark-warehouse/` are created in the current directory. Run the script from `scripts/` or anywhere else and Spark quietly creates a brand-new, empty metastore there, and the `legacy` table "does not exist".
- **Only one Spark session at a time.** Embedded Derby allows a single connection. If a notebook or another script already holds `metastore_db`, a second session fails with a lock error.
- **Deleting the folders resets everything.** Deleting `metastore_db/` makes Spark forget every table, even though the files in `spark-warehouse/` are still there. Deleting `spark-warehouse/` leaves metadata pointing to files that no longer exist.

### How real teams do it, and where this project goes next

- In production, the metastore is a **shared service** (a Hive Metastore server backed by MySQL or PostgreSQL, or a managed catalog such as AWS Glue), not a local Derby file. Many engines and users can then see the same tables.
- On Databricks I will use **Unity Catalog**, the modern replacement. It uses a three-level name, `catalog.schema.table` instead of `database.table`, and adds permissions, lineage and auditing. The same idea still holds: the catalog stores metadata, and the data lives as files in storage.
- The data format changes from CSV to **Delta Lake**: Parquet files plus a transaction log (`_delta_log/`). That log gives the table ACID transactions, schema enforcement and time travel, which fixes legacy issues 1, 2 and 3.
