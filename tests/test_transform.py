import pandas as pd
from elt.transform import transform
from conftest import GOOD_ROWS


def run(spark, write_csv, tmp_path, rows):
    metrics, checks = transform(spark, write_csv(rows), tmp_path / "out", "test-run")
    return metrics, {c.name: c for c in checks}


def test_every_row_is_either_clean_or_quarantined(spark, write_csv, tmp_path):
    rows = GOOD_ROWS + [GOOD_ROWS[0],                                     # exact duplicate
                        "500020,85123A,X,1,2010-12-06 08:00:00,0,1.0,UK",   # zero price
                        "500021,POST,POSTAGE,1,2010-12-06 08:00:00,18,1.0,UK",  # non-product code
                        "500022,85123A,X,-2,2010-12-06 08:00:00,2.0,1.0,UK",    # negative qty, not a cancellation
                        "C500023,85123A,X,2,2010-12-06 08:00:00,2.0,1.0,UK"]    # cancellation with positive qty
    metrics, checks = run(spark, write_csv, tmp_path, rows)
    assert metrics["raw_rows"] == len(rows)
    assert metrics["raw_rows"] == metrics["clean_rows"] + metrics["quarantined_rows"]
    assert checks["row_reconciliation"].passed
    assert metrics["quarantine_reasons"] == {"exact_duplicate": 1, "non_positive_price": 1,
                                             "non_product_stock_code": 1, "sign_mismatch": 2}


def test_clean_output_is_typed_and_revenue_correct(spark, write_csv, tmp_path):
    metrics, _ = run(spark, write_csv, tmp_path, GOOD_ROWS)
    df = pd.read_parquet(metrics["clean_path"])
    assert len(df) == len(GOOD_ROWS)
    assert df["line_id"].is_unique
    first = df[(df.invoice_no == "500001") & (df.stock_code == "85123A")].iloc[0]
    assert first.quantity == 6 and abs(first.revenue - 15.30) < 1e-9
    assert bool(df[df.invoice_no == "C500004"].iloc[0].is_cancellation) is True
    assert df[df.invoice_no == "500003"].iloc[0].customer_id is None or pd.isna(df[df.invoice_no == "500003"].iloc[0].customer_id)


def test_line_id_is_deterministic_across_runs(spark, write_csv, tmp_path):
    m1, _ = transform(spark, write_csv(GOOD_ROWS), tmp_path / "a", "r1")
    m2, _ = transform(spark, write_csv(GOOD_ROWS, name="again.csv"), tmp_path / "b", "r2")
    ids1 = set(pd.read_parquet(m1["clean_path"]).line_id)
    ids2 = set(pd.read_parquet(m2["clean_path"]).line_id)
    assert ids1 == ids2          # same source row -> same id, which is what makes reloads safe


def test_too_many_rejects_trips_the_hard_limit(spark, write_csv, tmp_path):
    bad = ["500030,POST,POSTAGE,1,2010-12-06 08:00:00,18,1.0,UK"] * 6
    _, checks = run(spark, write_csv, tmp_path, GOOD_ROWS[:4] + bad)
    assert not checks["quarantine_rate_hard_limit"].passed
