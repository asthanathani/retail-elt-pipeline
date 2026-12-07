"""Extract: turn the source Excel workbook into one landing-zone CSV per sheet."""
from __future__ import annotations
import re
from pathlib import Path
import pandas as pd
from elt.config import LANDING_DIR


def excel_to_landing(xlsx_path: Path, landing_dir: Path = LANDING_DIR) -> list[Path]:
    """One CSV per worksheet. The two sheets (2009-10, 2010-11) overlap in early Dec 2010, which lets the
    pipeline demonstrate incremental, idempotent loading."""
    landing_dir.mkdir(parents=True, exist_ok=True)
    written: list[Path] = []
    for sheet_name, df in pd.read_excel(xlsx_path, sheet_name=None, dtype=str).items():
        slug = re.sub(r"[^0-9a-zA-Z]+", "_", sheet_name).strip("_").lower()
        out = landing_dir / f"online_retail_{slug}.csv"
        df.to_csv(out, index=False)
        written.append(out)
    return written
