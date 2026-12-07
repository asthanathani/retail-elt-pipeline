"""Load: stage Parquet output into PostgreSQL, then merge into the star schema.
The merge is idempotent: dimensions are upserted and facts use ON CONFLICT DO NOTHING on a deterministic
line_id, so re-running or loading an overlapping file never creates duplicate fact rows."""
from __future__ import annotations
import hashlib
import io
from pathlib import Path
import psycopg2
import pyarrow as pa
import pyarrow.csv as pacsv
import pyarrow.dataset as ds
from elt.config import PG, SQL_DIR, THRESHOLDS
from elt.quality import CheckResult, rate_check

STG_COLUMNS = ["line_id", "invoice_no", "stock_code", "description", "quantity", "invoice_ts",
               "unit_price", "customer_id", "country", "is_cancellation", "revenue"]
QUARANTINE_COLUMNS = ["run_id", "reason", "invoice", "stock_code", "description", "quantity",
                      "invoice_date", "price", "customer_id", "country"]


def connect():
    return psycopg2.connect(**PG)


def apply_schema(conn) -> None:
    with conn.cursor() as cur:
        cur.execute((SQL_DIR / "schema.sql").read_text())
    conn.commit()


def file_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as fh:
        for block in iter(lambda: fh.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def already_loaded(conn, sha: str) -> bool:
    with conn.cursor() as cur:
        cur.execute("SELECT 1 FROM etl_runs WHERE file_sha256 = %s AND status = 'success' LIMIT 1", (sha,))
        return cur.fetchone() is not None


def find_next_file(conn, landing_dir: Path) -> Path | None:
    for path in sorted(landing_dir.glob("*.csv")):
        if not already_loaded(conn, file_sha256(path)):
            return path
    return None


def create_run(conn, run_id: str, input_file: Path, sha: str) -> None:
    with conn.cursor() as cur:
        cur.execute("INSERT INTO etl_runs (run_id, input_file, file_sha256) VALUES (%s, %s, %s)", (run_id, str(input_file), sha))
    conn.commit()


def update_run(conn, run_id: str, **fields) -> None:
    if not fields:
        return
    assignments = ", ".join(f"{k} = %s" for k in fields)
    with conn.cursor() as cur:
        cur.execute(f"UPDATE etl_runs SET {assignments} WHERE run_id = %s", (*fields.values(), run_id))
    conn.commit()


def record_checks(conn, run_id: str, results: list[CheckResult]) -> None:
    with conn.cursor() as cur:
        for r in results:
            cur.execute("INSERT INTO dq_check_results (run_id, layer, check_name, severity, passed, value, threshold, details) "
                        "VALUES (%s,%s,%s,%s,%s,%s,%s,%s)", (run_id, r.layer, r.name, r.severity, r.passed, r.value, r.threshold, r.details))
    conn.commit()


def _copy_parquet(cur, parquet_dir: str, table: str, columns: list[str]) -> int:
    dataset = ds.dataset(parquet_dir, format="parquet")
    options = pacsv.WriteOptions(include_header=False)
    total = 0
    for batch in dataset.to_batches(columns=columns, batch_size=50_000):
        buf = io.BytesIO()
        pacsv.write_csv(pa.Table.from_batches([batch]), buf, write_options=options)
        buf.seek(0)
        cur.copy_expert(f"COPY {table} ({', '.join(columns)}) FROM STDIN WITH (FORMAT csv)", buf)
        total += batch.num_rows
    return total


def stage(conn, run_id: str, clean_dir: str, quarantine_dir: str) -> dict:
    with conn.cursor() as cur:
        cur.execute("TRUNCATE stg_sales")
        staged = _copy_parquet(cur, clean_dir, "stg_sales", STG_COLUMNS)
        cur.execute("DELETE FROM quarantine_sales WHERE run_id = %s", (run_id,))
        quarantined = _copy_parquet(cur, quarantine_dir, "quarantine_sales", QUARANTINE_COLUMNS)
    conn.commit()
    return {"staged_rows": staged, "quarantine_rows_loaded": quarantined}


_DIM_COUNTRY = "INSERT INTO dim_country (country_name) SELECT DISTINCT COALESCE(country,'Unknown') FROM stg_sales ON CONFLICT (country_name) DO NOTHING"
_DIM_PRODUCT = """INSERT INTO dim_product (stock_code, description)
SELECT DISTINCT ON (stock_code) stock_code, description FROM stg_sales ORDER BY stock_code, (description IS NULL), invoice_ts DESC
ON CONFLICT (stock_code) DO UPDATE SET description = COALESCE(EXCLUDED.description, dim_product.description), updated_at = now()"""
_DIM_CUSTOMER = """INSERT INTO dim_customer (customer_id, first_order_date, last_order_date)
SELECT customer_id, MIN(invoice_ts)::date, MAX(invoice_ts)::date FROM stg_sales WHERE customer_id IS NOT NULL GROUP BY customer_id
ON CONFLICT (customer_id) DO UPDATE SET first_order_date = LEAST(dim_customer.first_order_date, EXCLUDED.first_order_date),
 last_order_date = GREATEST(dim_customer.last_order_date, EXCLUDED.last_order_date)"""
_DIM_DATE = """INSERT INTO dim_date (date_key, full_date, year, quarter, month, month_name, day, day_of_week, is_weekend)
SELECT to_char(d,'YYYYMMDD')::int, d::date, extract(year FROM d)::int, extract(quarter FROM d)::int, extract(month FROM d)::int,
 trim(to_char(d,'Month')), extract(day FROM d)::int, extract(isodow FROM d)::int, extract(isodow FROM d) IN (6,7)
FROM generate_series((SELECT MIN(invoice_ts)::date FROM stg_sales),(SELECT MAX(invoice_ts)::date FROM stg_sales), interval '1 day') AS g(d)
ON CONFLICT (date_key) DO NOTHING"""
_FACT = """INSERT INTO fact_sales (line_id, invoice_no, date_key, customer_key, product_key, country_key, invoice_ts, quantity, unit_price, revenue, is_cancellation, run_id)
SELECT s.line_id, s.invoice_no, to_char(s.invoice_ts,'YYYYMMDD')::int, COALESCE(c.customer_key,-1), p.product_key, co.country_key,
 s.invoice_ts, s.quantity, s.unit_price, s.revenue, s.is_cancellation, %(run_id)s
FROM stg_sales s LEFT JOIN dim_customer c ON c.customer_id = s.customer_id
JOIN dim_product p ON p.stock_code = s.stock_code JOIN dim_country co ON co.country_name = COALESCE(s.country,'Unknown')
ON CONFLICT (line_id) DO NOTHING"""


def merge(conn, run_id: str) -> dict:
    counts: dict[str, int] = {}
    with conn.cursor() as cur:
        cur.execute("SELECT COUNT(*) FROM stg_sales"); counts["staged_rows"] = cur.fetchone()[0]
        cur.execute("SELECT COUNT(*) FROM stg_sales s JOIN fact_sales f USING (line_id)"); counts["skipped_existing"] = cur.fetchone()[0]
        for name, sql in [("dim_country", _DIM_COUNTRY), ("dim_product", _DIM_PRODUCT), ("dim_customer", _DIM_CUSTOMER), ("dim_date", _DIM_DATE)]:
            cur.execute(sql); counts[f"{name}_upserted"] = cur.rowcount
        cur.execute(_FACT, {"run_id": run_id}); counts["fact_inserted"] = cur.rowcount
    conn.commit()
    return counts


def validate_warehouse(conn, mc: dict) -> list[CheckResult]:
    results: list[CheckResult] = []
    staged, accounted = mc["staged_rows"], mc["fact_inserted"] + mc["skipped_existing"]
    with conn.cursor() as cur:
        results.append(CheckResult("stage_to_fact_reconciliation", "warehouse", "blocking", accounted == staged, float(staged - accounted), 0.0,
                                   f"staged {staged:,} = inserted {mc['fact_inserted']:,} + already present {mc['skipped_existing']:,}"))
        cur.execute("SELECT COALESCE(SUM(s.revenue),0), COALESCE(SUM(f.revenue),0) FROM stg_sales s LEFT JOIN fact_sales f USING (line_id)")
        a, b = (float(x) for x in cur.fetchone()); diff = abs(a - b)
        results.append(CheckResult("revenue_control_total", "warehouse", "blocking", diff <= THRESHOLDS["revenue_tolerance"], diff,
                                   THRESHOLDS["revenue_tolerance"], f"staged revenue {a:,.2f} vs warehouse {b:,.2f}"))
        cur.execute("""SELECT COUNT(*) FROM fact_sales f LEFT JOIN dim_date d ON d.date_key=f.date_key LEFT JOIN dim_customer c ON c.customer_key=f.customer_key
            LEFT JOIN dim_product p ON p.product_key=f.product_key LEFT JOIN dim_country co ON co.country_key=f.country_key
            WHERE d.date_key IS NULL OR c.customer_key IS NULL OR p.product_key IS NULL OR co.country_key IS NULL""")
        o = cur.fetchone()[0]
        results.append(CheckResult("orphan_dimension_keys", "warehouse", "blocking", o == 0, float(o), 0.0, f"{o:,} fact rows pointing at a missing dimension row"))
        cur.execute("SELECT COUNT(*) FROM fact_sales WHERE (is_cancellation AND quantity>=0) OR (NOT is_cancellation AND quantity<=0)")
        bs = cur.fetchone()[0]
        results.append(CheckResult("cancellation_sign_consistency", "warehouse", "blocking", bs == 0, float(bs), 0.0, f"{bs:,} fact rows where quantity sign contradicts invoice type"))
        cur.execute("SELECT COALESCE(AVG((f.customer_key=-1)::int),0) FROM stg_sales s JOIN fact_sales f USING (line_id)")
        u = float(cur.fetchone()[0])
        results.append(rate_check("unknown_customer_share", "warehouse", "warning", u, THRESHOLDS["guest_rate_warn"], f"{u:.1%} of this batch maps to the 'Unknown' customer"))
        cur.execute("SELECT COUNT(*) FROM fact_sales WHERE invoice_ts > now()")
        fu = cur.fetchone()[0]
        results.append(CheckResult("future_dated_rows", "warehouse", "warning", fu == 0, float(fu), 0.0, f"{fu:,} fact rows dated in the future"))
    return results
