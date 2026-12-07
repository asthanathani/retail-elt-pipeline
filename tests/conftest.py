import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
import pytest

HEADER = "Invoice,StockCode,Description,Quantity,InvoiceDate,Price,Customer ID,Country"
GOOD_ROWS = [
    "500001,85123A,WHITE HANGING HEART,6,2010-12-01 08:26:00,2.55,17850.0,United Kingdom",
    "500001,71053,WHITE METAL LANTERN,6,2010-12-01 08:26:00,3.39,17850.0,United Kingdom",
    "500002,84406B,CREAM CUPID HEARTS,8,2010-12-01 09:01:00,2.75,13047.0,United Kingdom",
    "500003,22752,SET 7 BABUSHKA NESTING BOXES,2,2010-12-02 10:10:00,7.65,,France",
    "C500004,85123A,WHITE HANGING HEART,-1,2010-12-03 11:11:00,2.55,17850.0,United Kingdom",
    "500005,21730,GLASS STAR FROSTED T-LIGHT HOLDER,4,2010-12-03 12:00:00,4.25,12583.0,Germany",
    "500006,22633,HAND WARMER UNION JACK,6,2010-12-04 08:00:00,1.85,13047.0,United Kingdom",
    "500007,22632,HAND WARMER RED POLKA DOT,6,2010-12-04 08:05:00,1.85,13047.0,United Kingdom",
    "500008,84029G,KNITTED UNION FLAG HOT WATER BOTTLE,3,2010-12-05 09:09:00,3.75,14688.0,United Kingdom",
    "500009,84029E,RED WOOLLY HOTTIE WHITE HEART,3,2010-12-05 09:10:00,3.75,14688.0,United Kingdom",
]


@pytest.fixture(scope="session")
def spark():
    from elt.spark_session import get_spark
    s = get_spark("tests")
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()


@pytest.fixture()
def write_csv(tmp_path):
    def _write(rows, header=HEADER, name="in.csv"):
        p = tmp_path / name
        p.write_text("\n".join([header, *rows]) + "\n")
        return p
    return _write
