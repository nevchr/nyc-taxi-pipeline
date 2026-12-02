from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from threading import Lock
from uuid import uuid4

import duckdb

from .sources import DATA, MANIFEST, LoadError, obtain_raw, read_manifest, verify

SQL = Path(__file__).with_name("sql")
DB_NAME = "taxi.duckdb"
_WRITER = Lock()  # DuckDB locks across processes. Serialize in-process callers as well.


def script(name: str) -> str:
    return (SQL / name).read_text(encoding="utf-8")


def validate_schema(db, path: Path) -> None:
    fields = db.execute("DESCRIBE SELECT * FROM read_parquet(?)", [str(path)]).fetchall()
    types = {name.lower(): datatype for name, datatype, *_ in fields}
    integers = {"TINYINT", "SMALLINT", "INTEGER", "BIGINT",
                "UTINYINT", "USMALLINT", "UINTEGER", "UBIGINT"}
    timestamps = {"TIMESTAMP", "TIMESTAMP_S", "TIMESTAMP_MS", "TIMESTAMP_NS"}
    numeric = integers | {"FLOAT", "DOUBLE"}
    required = {
        "tpep_pickup_datetime": timestamps, "tpep_dropoff_datetime": timestamps,
        "pulocationid": integers, "dolocationid": integers,
        "fare_amount": numeric, "total_amount": numeric,
    }
    for field, allowed in required.items():
        datatype = types.get(field, "missing")
        if datatype in allowed or (field in {"fare_amount", "total_amount"}
                                   and datatype.startswith("DECIMAL(")):
            continue
        raise LoadError(f"Invalid schema for {field}: {datatype}")


def stage_zones(db, path: Path) -> None:
    db.execute("""
        CREATE TEMP TABLE staged_zones AS
        SELECT CASE WHEN regexp_full_match(LocationID, '[0-9]+')
                    THEN try_cast(LocationID AS INTEGER) END AS location_id,
               Borough AS borough, Zone AS zone, service_zone
        FROM read_csv(?, header = true, all_varchar = true)
    """, [str(path)])
    count, distinct_ids, invalid = db.execute("""
        SELECT count(*), count(DISTINCT location_id), countif(
            location_id IS NULL OR location_id < 1 OR coalesce(trim(borough), '') = ''
            OR coalesce(trim(zone), '') = '' OR coalesce(trim(service_zone), '') = '')
        FROM staged_zones
    """).fetchone()
    if not count or invalid or distinct_ids != count:
        raise LoadError("Taxi-zone lookup has empty, invalid or duplicate entries")
    stored = db.execute("SELECT count(*) FROM taxi_zones").fetchone()[0]
    if stored:
        missing = db.execute("""
            SELECT count(*) FROM (FROM staged_zones EXCEPT FROM taxi_zones)
        """).fetchone()[0]
        if stored != count or missing:
            raise LoadError("Taxi-zone lookup differs from the published dimension")


def stage_month(db, path: Path, month: str, counts: dict) -> None:
    counts["source_rows"] = db.execute(
        "SELECT num_rows FROM parquet_file_metadata(?)", [str(path)]
    ).fetchone()[0]
    validate_schema(db, path)
    start = date.fromisoformat(f"{month}-01")
    end = (start + timedelta(days=32)).replace(day=1)
    db.execute(script("classify.sql"), {"source": str(path), "start_date": start, "end_date": end})

    accepted, rejected, fare_n, fare_sum, total_n, total_sum = db.execute("""
        SELECT count(*) FILTER (reason IS NULL), count(reason),
               count(fare) FILTER (reason IS NULL), sum(fare) FILTER (reason IS NULL),
               count(total) FILTER (reason IS NULL), sum(total) FILTER (reason IS NULL)
        FROM classified
    """).fetchone()
    counts.update(accepted_rows=accepted, rejected_rows=rejected)
    if accepted + rejected != counts["source_rows"] or not accepted:
        raise LoadError("Row reconciliation failed or month has no accepted trips")

    db.execute(script("aggregate.sql"), {"month": month})
    groups, flagged, *metrics = db.execute("""
        SELECT count(*), sum(flagged_count), sum(trip_count), sum(fare_count),
               sum(fare_sum_usd), sum(total_count), sum(total_sum_usd)
        FROM staged_hourly
    """).fetchone()
    counts.update(hourly_rows=groups, flagged_rows=flagged)
    if metrics != [accepted, fare_n, fare_sum, total_n, total_sum]:
        raise LoadError("Hourly trip counts or dollar metrics did not reconcile")


def publish(db, month: str, run_id: str) -> None:
    db.execute("""
        INSERT INTO taxi_zones BY NAME
        SELECT * FROM staged_zones WHERE NOT EXISTS (FROM taxi_zones)
    """)
    db.execute("DELETE FROM hourly_pickup_zone WHERE source_month = ?", [month])
    db.execute("INSERT INTO hourly_pickup_zone BY NAME SELECT * FROM staged_hourly")
    db.execute("DELETE FROM rejected_trips WHERE source_month = ?", [month])
    db.execute("""
        INSERT INTO rejected_trips
        SELECT ?, source_row, reason FROM classified WHERE reason IS NOT NULL
    """, [month])
    db.execute("INSERT OR REPLACE INTO published_months VALUES (?, ?)", [month, run_id])


def finish_run(db, run_id, status, counts, error=None) -> None:
    db.execute("""
        UPDATE load_runs SET finished_at = $finished_at, status = $status,
            source_rows = $source_rows, accepted_rows = $accepted_rows,
            rejected_rows = $rejected_rows, hourly_rows = $hourly_rows,
            flagged_rows = $flagged_rows, error = $error WHERE run_id = $run_id
    """, {**counts, "run_id": run_id, "status": status, "error": error,
          "finished_at": datetime.now(timezone.utc)})


def load_month(month: str, operation: str, data_dir: Path = DATA, manifest: Path = MANIFEST) -> dict:
    sources = read_manifest(manifest)
    if month not in sources["months"] or operation not in {"ingest", "rebuild"}:
        raise LoadError(f"Expected ingest or rebuild and a pinned month: {', '.join(sources['months'])}")
    source = sources["months"][month]
    lookup = sources["lookup"]
    data_dir.mkdir(parents=True, exist_ok=True)
    run_id = str(uuid4())
    counts = dict.fromkeys(("source_rows", "accepted_rows", "rejected_rows", "hourly_rows", "flagged_rows"))

    with _WRITER, duckdb.connect(str(data_dir / DB_NAME)) as db:
        db.execute(script("schema.sql"))
        db.execute("""
            UPDATE load_runs SET status = 'interrupted', finished_at = current_timestamp,
                error = 'Writer exited before commit; detected on next load' WHERE status = 'running'
        """)
        db.execute("""
            INSERT INTO load_runs (run_id, source_month, operation, source_file, source_url,
                                   expected_sha256, lookup_sha256, status)
            VALUES (?, ?, ?, ?, ?, ?, ?, 'running')
        """, [run_id, month, operation, source["file"], source["url"], source["sha256"], lookup["sha256"]])

        db.begin()
        try:
            path = obtain_raw(data_dir / "raw", source, offline=operation == "rebuild")
            lookup_path = manifest.parent / "reference" / lookup["file"]
            verify(lookup_path, lookup["sha256"])
            stage_zones(db, lookup_path)
            stage_month(db, path, month, counts)
            publish(db, month, run_id)
            finish_run(db, run_id, "succeeded", counts)
            db.commit()
        except Exception as exc:
            db.rollback()
            finish_run(db, run_id, "failed", counts, str(exc))
            raise
    return {"source_month": month, "operation": operation, "run_id": run_id, **counts}
