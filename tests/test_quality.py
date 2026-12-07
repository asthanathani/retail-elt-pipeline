"""Each test injects one kind of fault and shows the matching check catching it."""
import pytest
from elt.quality import DataQualityError, raise_if_blocking, validate_raw
from elt.transform import read_raw
from conftest import GOOD_ROWS, HEADER


def by_name(results):
    return {r.name: r for r in results}


def test_clean_file_passes_every_check(spark, write_csv):
    res = validate_raw(read_raw(spark, write_csv(GOOD_ROWS)))
    assert all(r.passed for r in res if r.severity == "blocking")
    raise_if_blocking(res)  # must not raise


def test_schema_drift_renamed_column_is_blocking(spark, write_csv):
    drifted = HEADER.replace("Price", "UnitPrice")
    res = by_name(validate_raw(read_raw(spark, write_csv(GOOD_ROWS, header=drifted))))
    assert not res["schema_drift"].passed
    assert "missing" in res["schema_drift"].details and "unexpected" in res["schema_drift"].details
    with pytest.raises(DataQualityError):
        raise_if_blocking(list(res.values()))


def test_schema_drift_extra_column_is_blocking(spark, write_csv):
    rows = [r + ",x" for r in GOOD_ROWS]
    res = by_name(validate_raw(read_raw(spark, write_csv(rows, header=HEADER + ",Extra"))))
    assert not res["schema_drift"].passed


def test_blank_required_fields_above_threshold_block(spark, write_csv):
    rows = GOOD_ROWS + [",85123A,X,1,2010-12-06 08:00:00,1.0,1.0,UK"] * 3   # blank invoice
    res = by_name(validate_raw(read_raw(spark, write_csv(rows))))
    assert not res["required_fields_null_rate"].passed
    assert res["required_fields_null_rate"].severity == "blocking"


def test_unparseable_values_block(spark, write_csv):
    rows = GOOD_ROWS + ["500010,85123A,X,abc,2010-12-06 08:00:00,1.0,1.0,UK",
                        "500011,85123A,X,1,not-a-date,1.0,1.0,UK"] * 2
    res = by_name(validate_raw(read_raw(spark, write_csv(rows))))
    assert not res["type_cast_failure_rate"].passed


def test_duplicates_are_detected_but_only_warn(spark, write_csv):
    rows = GOOD_ROWS + [GOOD_ROWS[0]] * 2
    res = by_name(validate_raw(read_raw(spark, write_csv(rows))))
    assert not res["exact_duplicate_rate"].passed
    assert res["exact_duplicate_rate"].severity == "warning"
    raise_if_blocking(list(res.values()))   # a warning must not stop the run


def test_empty_file_blocks(spark, write_csv):
    res = by_name(validate_raw(read_raw(spark, write_csv([]))))
    assert not res["row_count_nonzero"].passed
