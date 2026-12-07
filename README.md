# Retail ELT Pipeline (PySpark · PostgreSQL · Airflow)

A batch ELT pipeline that loads the public **Online Retail II** transaction data (UCI; ~1.07M invoice lines, Dec 2009 – Dec 2011) into a PostgreSQL **star schema**, with data-quality gates, a quarantine for rejected rows, and safe re-runs.

I built it to practise the engineering side of data work: not just cleaning data once, but loading it in a way that can be repeated, checked and explained.

## Architecture

```mermaid
flowchart LR
  A[Excel / CSV<br/>landing zone] --> B[Validate raw<br/>schema, nulls, casts]
  B --> C[PySpark transform<br/>type, clean, line_id]
  C --> D[(Parquet<br/>clean + quarantine)]
  D --> E[COPY to staging table]
  E --> F[Idempotent merge<br/>dims upsert, fact insert]
  F --> G[(PostgreSQL star schema)]
  F --> H[Validate warehouse<br/>reconciliation, orphans]
  B & C & H --> I[(etl_runs / dq_check_results)]
```

**Star schema:** `fact_sales` (one row per invoice line) with `dim_date`, `dim_customer`, `dim_product`, `dim_country`. Guest checkouts (no Customer ID, ~20% of rows) map to an explicit `Unknown` customer (key −1) instead of being dropped.

## Design decisions

| Decision | Why |
|---|---|
| Rejected rows go to `quarantine_sales` with a reason, never silently dropped | `raw rows = clean rows + quarantined rows` is checked on every run |
| `line_id` = md5 of the source row fields | Same source row always gets the same id, so reloads cannot create duplicates (`ON CONFLICT (line_id) DO NOTHING`) |
| Checks are **blocking** or **warning** | Schema drift or unparseable data stops the run; a high guest rate only flags it |
| Source file SHA-256 recorded in `etl_runs` | An unchanged file is skipped (exit code 99); `--force` overrides |
| Each step is its own CLI command | Maps one-to-one to Airflow tasks, so a failed step can be retried alone |
| Exit codes: 0 ok, 1 error, 2 data-quality failure, 99 nothing to do | Airflow treats 99 as "skipped", not failed |

## Results on the real data

![Airflow run: two loads succeeded, third skipped](docs/airflow_run.png)

| Run | Raw rows | Clean | Quarantined | Inserted | Already present |
|---|---|---|---|---|---|
| 1: 2009–10 file | 525,461 | 511,880 | 13,581 | 511,880 | 0 |
| 2: 2010–11 file | 541,910 | 531,172 | 10,738 | 509,248 | 21,924 |
| 3: re-run of file 1 (`--force`) | 525,461 | 511,880 | 13,581 | **0** | 511,880 |

- Warehouse after runs 1–2: **1,021,128 fact rows** (= distinct `line_id`s), 5,876 dates, 4,721 customers, 739 products, 43 countries.
- Run 1 quarantine reasons: exact duplicate 6,865 · non-positive price 3,684 · non-product stock code (postage, fees etc.) 3,032.
- Overlap between the two source files (21,924 lines) was detected and skipped, and re-loading a file inserted nothing. That is the idempotence guarantee working.
- All 17 quality checks passed on every run (see `dq_check_results`).

## Run it

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt            # needs Java 11/17 for PySpark
# PostgreSQL with the users/databases from docker/postgres-init/01-create-databases.sql

export PYTHONPATH=src
python -m elt extract --xlsx path/to/online_retail_II.xlsx   # xlsx -> CSV landing files
python -m elt run                                            # next unloaded file, all steps
python -m elt report --run-id <id>                           # per-run summary and checks
```

**With Airflow (Docker):** `docker compose up --build`, open http://localhost:8080 (admin / admin), enable the `retail_elt` DAG.
The full stack (Airflow + PostgreSQL + PySpark in Docker) has been run end to end on an Apple Silicon Mac: the first trigger loaded the 2009–10 file, the second loaded the 2010–11 file, and a third trigger was skipped because there was nothing new to load. The warehouse row counts matched the standalone run exactly (1,021,128 fact rows).

## Tests

```bash
PG_ADMIN_PASSWORD=<postgres password> pytest -q
```

13 tests. Quality tests inject one fault at a time (renamed/extra column, blank required fields, unparseable values, duplicates, empty file) and assert the matching check fires with the right severity. Transform tests check row reconciliation, the quarantine reasons and that `line_id` is deterministic. Warehouse tests (need Postgres, skipped otherwise) load the same data twice and an overlapping file and assert no duplicate fact rows.

## Limitations

- Single machine (Spark `local[*]`); not tuned or tested on a cluster.
- Source is a static historical file; there is no streaming or incremental source, so the "daily" schedule only demonstrates the mechanics.
- No cloud deployment.
- Debugging the Docker setup taught me two things worth knowing: a hard-coded `JAVA_HOME` breaks on Apple Silicon (fixed by linking whichever JVM is installed), and the DAG file itself needs a test (a string-formatting bug in my first version broke Airflow's templating).
