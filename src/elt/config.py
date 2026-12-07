"""Central configuration. Everything can be overridden with environment variables."""
from __future__ import annotations
import os
from pathlib import Path

PROJECT_ROOT = Path(os.getenv("ELT_PROJECT_ROOT", Path(__file__).resolve().parents[2]))
DATA_DIR = Path(os.getenv("ELT_DATA_DIR", PROJECT_ROOT / "data"))
LANDING_DIR = DATA_DIR / "landing"
STAGING_DIR = DATA_DIR / "staging"
SQL_DIR = PROJECT_ROOT / "sql"

PG = {
    "host": os.getenv("WAREHOUSE_HOST", "localhost"), "port": int(os.getenv("WAREHOUSE_PORT", "5432")),
    "dbname": os.getenv("WAREHOUSE_DB", "warehouse"), "user": os.getenv("WAREHOUSE_USER", "elt"),
    "password": os.getenv("WAREHOUSE_PASSWORD", "elt"),
}
# The raw file contract (UCI "Online Retail II"). Any change to this list is treated as schema drift.
RAW_COLUMNS = ["Invoice", "StockCode", "Description", "Quantity", "InvoiceDate", "Price", "Customer ID", "Country"]
REQUIRED_RAW = ["Invoice", "StockCode", "InvoiceDate", "Quantity", "Price"]
THRESHOLDS = {
    "required_null_rate_block": 0.01, "cast_failure_rate_block": 0.01, "guest_rate_warn": 0.30,
    "duplicate_rate_warn": 0.05, "quarantine_rate_warn": 0.05, "quarantine_rate_block": 0.25,
    "revenue_tolerance": 0.01,
}
