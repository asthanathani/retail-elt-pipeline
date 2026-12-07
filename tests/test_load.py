"""Integration test against a throwaway PostgreSQL database (skipped when none is reachable)."""
import os
import psycopg2
import pytest
from pathlib import Path

TEST_DB = "warehouse_test"


@pytest.fixture()
def conn(monkeypatch):
    try:
        admin = psycopg2.connect(host=os.getenv("WAREHOUSE_HOST", "localhost"), port=os.getenv("WAREHOUSE_PORT", "5432"),
                                 dbname="postgres", user=os.getenv("PG_ADMIN_USER", "postgres"),
                                 password=os.getenv("PG_ADMIN_PASSWORD", ""))
    except Exception:
        pytest.skip("no PostgreSQL admin connection available")
    admin.autocommit = True
    with admin.cursor() as c:
        c.execute(f"DROP DATABASE IF EXISTS {TEST_DB}")
        c.execute(f"CREATE DATABASE {TEST_DB} OWNER elt")
    admin.close()
    from elt import config, load
    monkeypatch.setitem(config.PG, "dbname", TEST_DB)
    monkeypatch.setitem(load.PG, "dbname", TEST_DB)
    c = load.connect()
    load.apply_schema(c)
    yield c
    c.close()


def _load(conn, spark, write_csv, tmp_path, rows, run_id, name):
    from elt import load
    from elt.transform import transform
    src = write_csv(rows, name=name)
    sha = load.file_sha256(src)
    load.create_run(conn, run_id, src, sha)
    metrics, _ = transform(spark, src, tmp_path / run_id, run_id)
    load.stage(conn, run_id, metrics["clean_path"], metrics["quarantine_path"])
    counts = load.merge(conn, run_id)
    results = load.validate_warehouse(conn, counts)
    return counts, results


def test_reload_is_idempotent_and_overlap_is_skipped(conn, spark, write_csv, tmp_path):
    from conftest import GOOD_ROWS
    c1, r1 = _load(conn, spark, write_csv, tmp_path, GOOD_ROWS, "run-1", "a.csv")
    assert c1["fact_inserted"] == len(GOOD_ROWS) and all(r.passed for r in r1 if r.severity == "blocking")

    c2, _ = _load(conn, spark, write_csv, tmp_path, GOOD_ROWS, "run-2", "b.csv")        # identical data again
    assert c2["fact_inserted"] == 0 and c2["skipped_existing"] == len(GOOD_ROWS)

    extra = GOOD_ROWS[:3] + ["500099,22752,SET 7 BABUSHKA NESTING BOXES,1,2010-12-07 10:00:00,7.65,13047.0,France"]
    c3, _ = _load(conn, spark, write_csv, tmp_path, extra, "run-3", "c.csv")            # 3 overlapping + 1 new
    assert c3["fact_inserted"] == 1 and c3["skipped_existing"] == 3

    with conn.cursor() as cur:
        cur.execute("SELECT COUNT(*), COUNT(DISTINCT line_id) FROM fact_sales")
        total, distinct = cur.fetchone()
    assert total == distinct == len(GOOD_ROWS) + 1


def test_guest_checkout_maps_to_unknown_customer(conn, spark, write_csv, tmp_path):
    from conftest import GOOD_ROWS
    _load(conn, spark, write_csv, tmp_path, GOOD_ROWS, "run-g", "g.csv")
    with conn.cursor() as cur:
        cur.execute("SELECT COUNT(*) FROM fact_sales WHERE customer_key = -1")
        assert cur.fetchone()[0] == 1       # the one row with a blank Customer ID
