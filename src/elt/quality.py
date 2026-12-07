"""Data quality framework. Every check produces a CheckResult stored in dq_check_results.
A blocking failure stops the pipeline before bad data reaches the warehouse; a warning is recorded only."""
from __future__ import annotations
from dataclasses import dataclass
from typing import Iterable
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from elt.config import RAW_COLUMNS, REQUIRED_RAW, THRESHOLDS


class DataQualityError(Exception):
    """Raised when one or more blocking checks fail."""


@dataclass
class CheckResult:
    name: str
    layer: str
    severity: str
    passed: bool
    value: float | None = None
    threshold: float | None = None
    details: str = ""

    def label(self) -> str:
        return "PASS" if self.passed else ("FAIL" if self.severity == "blocking" else "WARN")


def rate_check(name, layer, severity, value, threshold, details="") -> CheckResult:
    return CheckResult(name, layer, severity, value <= threshold, value, threshold, details)


def blocking_failures(results: Iterable[CheckResult]) -> list[CheckResult]:
    return [r for r in results if r.severity == "blocking" and not r.passed]


def raise_if_blocking(results: Iterable[CheckResult]) -> None:
    failures = blocking_failures(results)
    if failures:
        raise DataQualityError("Blocking data quality failure(s): " + "; ".join(f"{r.name} ({r.details or r.value})" for r in failures))


def _blank(col: str):
    return F.col(f"`{col}`").isNull() | (F.trim(F.col(f"`{col}`")) == "")


def validate_raw(df: DataFrame) -> list[CheckResult]:
    """Checks on the untouched raw file (every column is still a string)."""
    results: list[CheckResult] = []
    missing = [c for c in RAW_COLUMNS if c not in df.columns]
    unexpected = [c for c in df.columns if c not in RAW_COLUMNS]
    parts = []
    if missing:
        parts.append(f"missing: {missing}")
    if unexpected:
        parts.append(f"unexpected: {unexpected}")
    results.append(CheckResult("schema_drift", "raw", "blocking", not (missing or unexpected),
                               float(len(missing) + len(unexpected)), 0.0,
                               "; ".join(parts) or "columns match the expected contract"))
    if missing:
        return results

    any_blank = F.lit(False)
    for c in REQUIRED_RAW:
        any_blank = any_blank | _blank(c)
    qty_bad = ~_blank("Quantity") & F.col("`Quantity`").cast("int").isNull()
    price_bad = ~_blank("Price") & F.col("`Price`").cast("double").isNull()
    date_bad = ~_blank("InvoiceDate") & F.to_timestamp(F.col("`InvoiceDate`"), "yyyy-MM-dd HH:mm:ss").isNull()
    cust_bad = ~_blank("Customer ID") & F.col("`Customer ID`").cast("double").isNull()
    agg = df.agg(
        F.count(F.lit(1)).alias("n"),
        F.sum(any_blank.cast("int")).alias("required_blank"),
        F.sum((qty_bad | price_bad | date_bad | cust_bad).cast("int")).alias("cast_fail"),
        F.sum(_blank("Customer ID").cast("int")).alias("guest"),
    ).first()
    n, required_blank, cast_fail, guest = agg["n"] or 0, agg["required_blank"] or 0, agg["cast_fail"] or 0, agg["guest"] or 0

    results.append(CheckResult("row_count_nonzero", "raw", "blocking", n > 0, float(n), 1.0, f"{n:,} rows"))
    if n == 0:
        return results
    results.append(rate_check("required_fields_null_rate", "raw", "blocking", required_blank / n,
                              THRESHOLDS["required_null_rate_block"], f"{required_blank:,} rows with a blank required field"))
    results.append(rate_check("type_cast_failure_rate", "raw", "blocking", cast_fail / n,
                              THRESHOLDS["cast_failure_rate_block"], f"{cast_fail:,} rows with an unparseable number/date"))
    results.append(rate_check("guest_checkout_rate", "raw", "warning", guest / n,
                              THRESHOLDS["guest_rate_warn"], f"{guest:,} rows without a customer id (kept as 'Unknown' customer)"))
    duplicates = n - df.dropDuplicates().count()
    results.append(rate_check("exact_duplicate_rate", "raw", "warning", duplicates / n,
                              THRESHOLDS["duplicate_rate_warn"], f"{duplicates:,} rows identical to an earlier row (quarantined)"))
    return results
