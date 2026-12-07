"""Transform: clean and type raw rows with PySpark; route rejected rows to quarantine.
Nothing is silently dropped: raw_rows == clean_rows + quarantined_rows (verified as a quality check)."""
from __future__ import annotations
from pathlib import Path
from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from elt.config import RAW_COLUMNS, THRESHOLDS
from elt.quality import CheckResult, rate_check


def read_raw(spark: SparkSession, csv_path: Path) -> DataFrame:
    """Every column read as a string, so type problems are detected by us, not hidden by inference."""
    return spark.read.option("header", True).csv(str(csv_path))


def _typed(raw: DataFrame) -> DataFrame:
    raw_cols = [F.col(f"`{c}`") for c in RAW_COLUMNS]
    w = Window.partitionBy(*raw_cols).orderBy(F.lit(1))
    return (
        raw.select(*raw_cols)
        .withColumn("_dup_rank", F.row_number().over(w))
        .withColumn("invoice_no", F.trim(F.col("Invoice")))
        .withColumn("stock_code", F.upper(F.trim(F.col("StockCode"))))
        .withColumn("description", F.trim(F.col("Description")))
        .withColumn("quantity", F.col("Quantity").cast("int"))
        .withColumn("invoice_ts", F.to_timestamp(F.col("InvoiceDate"), "yyyy-MM-dd HH:mm:ss"))
        .withColumn("unit_price", F.col("Price").cast("double"))
        .withColumn("customer_id", F.col("`Customer ID`").cast("double").cast("long"))
        .withColumn("country", F.trim(F.col("Country")))
        .withColumn("line_id", F.md5(F.concat_ws("\u001f", *[F.coalesce(c, F.lit("")) for c in raw_cols])))
    )


def _quarantine_reason() -> F.Column:
    is_cancel = F.col("invoice_no").startswith("C")
    required_missing = (F.col("invoice_no").isNull() | (F.col("invoice_no") == "") | F.col("stock_code").isNull()
                        | (F.col("stock_code") == "") | F.col("invoice_ts").isNull() | F.col("quantity").isNull()
                        | F.col("unit_price").isNull())
    return (
        F.when(F.col("_dup_rank") > 1, "exact_duplicate")
        .when(required_missing, "missing_or_invalid_required_field")
        .when(F.col("unit_price") <= 0, "non_positive_price")
        .when(F.col("quantity") == 0, "zero_quantity")
        .when(~F.col("stock_code").rlike(r"^[0-9]{5}"), "non_product_stock_code")
        .when(is_cancel & (F.col("quantity") > 0), "sign_mismatch")
        .when(~is_cancel & (F.col("quantity") < 0), "sign_mismatch")
    )


def transform(spark: SparkSession, csv_path: Path, out_dir: Path, run_id: str):
    raw = read_raw(spark, csv_path)
    labelled = _typed(raw).withColumn("_reason", _quarantine_reason()).persist(StorageLevel.MEMORY_AND_DISK)
    clean = labelled.where(F.col("_reason").isNull()).select(
        "line_id", "invoice_no", "stock_code", "description", "quantity",
        F.date_format("invoice_ts", "yyyy-MM-dd HH:mm:ss").alias("invoice_ts"),
        "unit_price", "customer_id", "country",
        F.col("invoice_no").startswith("C").alias("is_cancellation"),
        F.round(F.col("quantity") * F.col("unit_price"), 2).alias("revenue"))
    quarantine = labelled.where(F.col("_reason").isNotNull()).select(
        F.lit(run_id).alias("run_id"), F.col("_reason").alias("reason"), F.col("Invoice").alias("invoice"),
        F.col("StockCode").alias("stock_code"), F.col("Description").alias("description"),
        F.col("Quantity").alias("quantity"), F.col("InvoiceDate").alias("invoice_date"),
        F.col("Price").alias("price"), F.col("`Customer ID`").alias("customer_id"), F.col("Country").alias("country"))
    out_dir.mkdir(parents=True, exist_ok=True)
    clean_path, quarantine_path = out_dir / "clean", out_dir / "quarantine"
    clean.coalesce(2).write.mode("overwrite").parquet(str(clean_path))
    quarantine.coalesce(1).write.mode("overwrite").parquet(str(quarantine_path))

    raw_rows = labelled.count()
    reasons = {r["_reason"]: r["count"] for r in labelled.where(F.col("_reason").isNotNull()).groupBy("_reason").count().collect()}
    cw, qw = spark.read.parquet(str(clean_path)), spark.read.parquet(str(quarantine_path))
    clean_rows, quarantined_rows = cw.count(), qw.count()
    distinct_ids = cw.select("line_id").distinct().count()
    labelled.unpersist()
    metrics = {"raw_rows": raw_rows, "clean_rows": clean_rows, "quarantined_rows": quarantined_rows,
               "quarantine_reasons": reasons, "clean_path": str(clean_path), "quarantine_path": str(quarantine_path)}
    return metrics, post_transform_checks(metrics, distinct_ids)


def post_transform_checks(metrics: dict, distinct_ids: int) -> list[CheckResult]:
    raw_rows, clean_rows, q = metrics["raw_rows"], metrics["clean_rows"], metrics["quarantined_rows"]
    results = [
        CheckResult("row_reconciliation", "transform", "blocking", raw_rows == clean_rows + q,
                    float(raw_rows - clean_rows - q), 0.0, f"raw {raw_rows:,} = clean {clean_rows:,} + quarantined {q:,}"),
        CheckResult("clean_rows_nonzero", "transform", "blocking", clean_rows > 0, float(clean_rows), 1.0, f"{clean_rows:,} clean rows"),
        CheckResult("line_id_unique", "transform", "blocking", distinct_ids == clean_rows,
                    float(clean_rows - distinct_ids), 0.0, f"{clean_rows - distinct_ids:,} repeated line ids among clean rows"),
    ]
    if raw_rows:
        rate = q / raw_rows
        results.append(rate_check("quarantine_rate_hard_limit", "transform", "blocking", rate,
                                  THRESHOLDS["quarantine_rate_block"], f"{rate:.2%} of rows rejected"))
        results.append(rate_check("quarantine_rate", "transform", "warning", rate, THRESHOLDS["quarantine_rate_warn"],
                                  f"{rate:.2%} rejected: " + ", ".join(f"{k}={v:,}" for k, v in sorted(metrics["quarantine_reasons"].items()))))
    return results
