"""CLI. Each step is its own command so Airflow can run them as separate tasks.
Exit codes: 0 ok, 1 error, 2 blocking data-quality failure, 99 nothing to do."""
from __future__ import annotations
import argparse, json, sys, uuid
from datetime import datetime, timezone
from pathlib import Path
from elt import load
from elt.config import LANDING_DIR, STAGING_DIR
from elt.quality import CheckResult, DataQualityError, raise_if_blocking

EXIT_OK, EXIT_ERROR, EXIT_DQ, EXIT_NOTHING = 0, 1, 2, 99


def _state_path(run_id): return STAGING_DIR / run_id / "state.json"
def _read_state(run_id): return json.loads(_state_path(run_id).read_text())


def _write_state(run_id, state):
    p = _state_path(run_id); p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(json.dumps(state, indent=2, default=str))


def _print_checks(results: list[CheckResult]):
    for r in results:
        print(f"  [{r.label():4}] {r.layer:<9} {r.name:<32} {r.details}")


def _mark_failed(run_id, message):
    try:
        load.update_run(load.connect(), run_id, status="failed", finished_at=datetime.now(timezone.utc), error_message=message[:2000])
    except Exception:  # noqa: BLE001
        pass


def _guarded(run_id, fn) -> int:
    try:
        fn(); return EXIT_OK
    except DataQualityError as exc:
        _mark_failed(run_id, str(exc)); print(f"DATA QUALITY GATE FAILED: {exc}", file=sys.stderr); return EXIT_DQ
    except Exception as exc:  # noqa: BLE001
        _mark_failed(run_id, f"{type(exc).__name__}: {exc}"); raise


def step_start(run_id, input_file, force) -> int:
    conn = load.connect(); load.apply_schema(conn)
    path = Path(input_file) if input_file else load.find_next_file(conn, LANDING_DIR)
    if path is None:
        print("No new files in the landing zone. Nothing to do."); return EXIT_NOTHING
    sha = load.file_sha256(path)
    if load.already_loaded(conn, sha) and not force:
        print(f"{path.name} was already loaded successfully (same checksum). Use --force to run it again."); return EXIT_NOTHING
    load.create_run(conn, run_id, path, sha)
    _write_state(run_id, {"run_id": run_id, "input_file": str(path), "file_sha256": sha})
    print(f"Run {run_id}: processing {path}"); return EXIT_OK


def step_validate_raw(run_id) -> int:
    def work():
        from elt.quality import validate_raw
        from elt.spark_session import get_spark
        from elt.transform import read_raw
        st = _read_state(run_id)
        results = validate_raw(read_raw(get_spark("validate-raw"), Path(st["input_file"])))
        load.record_checks(load.connect(), run_id, results); _print_checks(results); raise_if_blocking(results)
    return _guarded(run_id, work)


def step_transform(run_id) -> int:
    def work():
        from elt.spark_session import get_spark
        from elt.transform import transform
        st = _read_state(run_id)
        metrics, results = transform(get_spark("transform"), Path(st["input_file"]), STAGING_DIR / run_id, run_id)
        st["metrics"] = metrics; _write_state(run_id, st)
        conn = load.connect()
        load.update_run(conn, run_id, raw_rows=metrics["raw_rows"], clean_rows=metrics["clean_rows"], quarantined_rows=metrics["quarantined_rows"])
        load.record_checks(conn, run_id, results); _print_checks(results); raise_if_blocking(results)
    return _guarded(run_id, work)


def step_stage(run_id) -> int:
    def work():
        st = _read_state(run_id)
        c = load.stage(load.connect(), run_id, st["metrics"]["clean_path"], st["metrics"]["quarantine_path"])
        st["stage"] = c; _write_state(run_id, st)
        print(f"  staged {c['staged_rows']:,} clean rows; {c['quarantine_rows_loaded']:,} quarantined rows saved for audit")
    return _guarded(run_id, work)


def step_merge(run_id) -> int:
    def work():
        st = _read_state(run_id); conn = load.connect(); c = load.merge(conn, run_id)
        st["merge"] = c; _write_state(run_id, st)
        load.update_run(conn, run_id, fact_inserted=c["fact_inserted"], fact_skipped_existing=c["skipped_existing"])
        print(f"  fact rows inserted: {c['fact_inserted']:,}; already present (skipped): {c['skipped_existing']:,}")
    return _guarded(run_id, work)


def step_validate_warehouse(run_id) -> int:
    def work():
        st = _read_state(run_id); conn = load.connect()
        results = load.validate_warehouse(conn, st["merge"])
        load.record_checks(conn, run_id, results); _print_checks(results); raise_if_blocking(results)
    return _guarded(run_id, work)


def step_report(run_id) -> int:
    conn = load.connect()
    with conn.cursor() as cur:
        cur.execute("SELECT input_file, status, raw_rows, clean_rows, quarantined_rows, fact_inserted, fact_skipped_existing, error_message FROM etl_runs WHERE run_id=%s", (run_id,))
        row = cur.fetchone()
        if row is None:
            print(f"No run named {run_id}"); return EXIT_ERROR
        print(f"\nRun {run_id}")
        for k, v in zip(["input_file", "status", "raw_rows", "clean_rows", "quarantined_rows", "fact_inserted", "fact_skipped_existing", "error_message"], row):
            if v is not None:
                print(f"  {k:<22} {v:,}" if isinstance(v, int) else f"  {k:<22} {v}")
        cur.execute("SELECT layer, check_name, severity, passed, details FROM dq_check_results WHERE run_id=%s ORDER BY id", (run_id,))
        print("  quality checks:")
        for layer, name, sev, passed, details in cur.fetchall():
            print(f"    [{'PASS' if passed else ('FAIL' if sev == 'blocking' else 'WARN'):4}] {layer:<9} {name:<32} {details}")
    return EXIT_OK


def step_finish(run_id, status) -> int:
    load.update_run(load.connect(), run_id, status=status, finished_at=datetime.now(timezone.utc))
    return step_report(run_id)


def step_run_all(input_file, force) -> int:
    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S") + "-" + uuid.uuid4().hex[:6]
    code = step_start(run_id, input_file, force)
    if code != EXIT_OK:
        return code
    for step in (step_validate_raw, step_transform, step_stage, step_merge, step_validate_warehouse):
        code = step(run_id)
        if code != EXIT_OK:
            step_report(run_id); return code
    step_finish(run_id, "success"); return EXIT_OK


def step_extract(xlsx) -> int:
    from elt.extract import excel_to_landing
    for p in excel_to_landing(Path(xlsx)):
        print(f"wrote {p}")
    return EXIT_OK


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(prog="elt", description="Retail ELT pipeline")
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("extract").add_argument("--xlsx", required=True)
    p = sub.add_parser("run"); p.add_argument("--input"); p.add_argument("--force", action="store_true")
    p = sub.add_parser("start"); p.add_argument("--run-id", required=True); p.add_argument("--input"); p.add_argument("--force", action="store_true")
    for name in ("validate-raw", "transform", "stage", "merge", "validate-warehouse", "report"):
        sub.add_parser(name).add_argument("--run-id", required=True)
    p = sub.add_parser("finish"); p.add_argument("--run-id", required=True); p.add_argument("--status", default="success", choices=["success", "failed"])
    a = parser.parse_args(argv)
    h = {"extract": lambda: step_extract(a.xlsx), "run": lambda: step_run_all(a.input, a.force),
         "start": lambda: step_start(a.run_id, a.input, a.force), "validate-raw": lambda: step_validate_raw(a.run_id),
         "transform": lambda: step_transform(a.run_id), "stage": lambda: step_stage(a.run_id), "merge": lambda: step_merge(a.run_id),
         "validate-warehouse": lambda: step_validate_warehouse(a.run_id), "finish": lambda: step_finish(a.run_id, a.status),
         "report": lambda: step_report(a.run_id)}
    return h[a.command]()


if __name__ == "__main__":
    sys.exit(main())
