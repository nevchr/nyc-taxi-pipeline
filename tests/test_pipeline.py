import calendar
import hashlib
import json
from decimal import Decimal

import duckdb
import pytest

from taxi import pipeline
from taxi.demo import run_demo, snapshot
from taxi.sources import LoadError

MONTHS = ["2024-01", "2024-02", "2024-03"]


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def tiny_parquet(path, month):
    first = f"{month}-01"
    last = f"{month}-{calendar.monthrange(2024, int(month[-2:]))[1]}"
    next_month = f"2024-{int(month[-2:]) + 1:02}-01"
    ride = (f"{first} 03:10", f"{first} 03:20", 1, 2, 10, 12.50)
    rows = [
        ride, ride,
        (f"{first} 03:40", f"{first} 03:40", 1, 264, -2, -1.50),
        (f"{first} 04:00", f"{month}-03 04:01", 2, 1, None, float("inf")),
        (f"{last} 23:59", f"{next_month} 00:01", 2, 1, 0, 3),
        (None, first, 999, 999, 1, 2),
        (next_month, next_month, 1, 1, 1, 2),
        (first, None, 1, 1, 1, 2),
        (f"{first} 01:00", first, 1, 1, 1, 2),
        (first, first, 999, 1, 1, 2),
        (first, first, 1, None, 1, 2),
    ]
    with duckdb.connect() as db:
        db.execute("""CREATE TABLE trips (
            tpep_pickup_datetime TIMESTAMP, tpep_dropoff_datetime TIMESTAMP,
            PULocationID INTEGER, DOLocationID INTEGER, fare_amount DOUBLE, total_amount DOUBLE)""")
        db.executemany("INSERT INTO trips VALUES (?, ?, ?, ?, ?, ?)", rows)
        db.execute("COPY trips TO ? (FORMAT PARQUET)", [str(path)])


@pytest.fixture
def project(tmp_path):
    reference = tmp_path / "reference"
    reference.mkdir()
    lookup = reference / "zones.csv"
    lookup.write_text("LocationID,Borough,Zone,service_zone\n"
                      "1,Queens,A,Boro Zone\n2,Manhattan,B,Yellow Zone\n"
                      "264,Unknown,N/A,N/A\n", encoding="utf-8")
    months = {}
    for month in MONTHS:
        path = tmp_path / f"{month}.parquet"
        tiny_parquet(path, month)
        months[month] = {"file": path.name, "url": path.as_uri(), "sha256": digest(path)}
    manifest = tmp_path / "sources.json"
    manifest.write_text(json.dumps({"months": months, "lookup": {
        "file": lookup.name, "sha256": digest(lookup), "url": lookup.as_uri()}}), encoding="utf-8")
    return tmp_path / "data", manifest


def query(project, sql):
    with duckdb.connect(str(project[0] / pipeline.DB_NAME), read_only=True) as db:
        return db.execute(sql).fetchall()


def test_three_month_demo(project):
    run_demo(*project)
    totals = query(project, """SELECT source_month, sum(trip_count) FROM hourly_pickup_zone
                               GROUP BY source_month ORDER BY source_month""")
    assert totals == [(month, 5) for month in MONTHS]


def test_reingest_counts_quality_money_and_source_positions(project):
    data_dir, manifest = project
    month = MONTHS[0]
    first = pipeline.load_month(month, "ingest", *project)
    before = snapshot(data_dir, [month])
    (manifest.parent / f"{month}.parquet").unlink()  # Repeat relies on the verified cache.
    again = pipeline.load_month(month, "ingest", *project)
    after = snapshot(data_dir, [month])
    assert first["run_id"] != again["run_id"]
    assert (again["source_rows"], again["accepted_rows"], again["rejected_rows"],
            again["flagged_rows"], again["hourly_rows"]) == (11, 5, 6, 2, 3)
    for key in ("hourly_sha256", "rejects_sha256"):
        assert before[month][key] == after[month][key]
    assert query(project, """SELECT trip_count, fare_count, fare_sum_usd, total_sum_usd,
                 flagged_count, negative_amount_count, special_zone_count, unusual_duration_count
                 FROM hourly_pickup_zone WHERE pickup_zone_id = 1""") == [
                     (3, 3, Decimal("18.00"), Decimal("23.50"), 1, 1, 1, 1)]
    assert query(project, """SELECT trip_count, fare_count, fare_sum_usd, total_count, total_sum_usd,
                 flagged_count, missing_amount_count FROM hourly_pickup_zone WHERE hour(pickup_hour) = 4"""
                 ) == [(1, 0, None, 0, None, 1, 1)]
    assert query(project, "SELECT source_row, reason FROM rejected_trips ORDER BY source_row") == [
        (5, "invalid_pickup"), (6, "pickup_outside_month"), (7, "invalid_dropoff"),
        (8, "dropoff_before_pickup"), (9, "unmatched_pickup_zone"), (10, "unmatched_dropoff_zone")]
    assert query(project, "SELECT status, count(*) FROM load_runs GROUP BY status") == [("succeeded", 2)]


def test_offline_rebuild_replaces_only_requested_month(project):
    data_dir, manifest = project
    for month in MONTHS:
        pipeline.load_month(month, "ingest", *project)
    before = snapshot(data_dir, MONTHS)
    # A newly pinned source revision contains a sixth accepted trip.
    source = data_dir / "raw" / "revised.parquet"
    with duckdb.connect() as db:
        db.execute("""COPY (WITH t AS (FROM read_parquet($input))
                   FROM t UNION ALL (FROM t WHERE DOLocationID = 2 LIMIT 1))
                   TO $output (FORMAT PARQUET)""",
                   {"input": str(data_dir / "raw" / "2024-02.parquet"), "output": str(source)})
    change_month_pin(manifest, source)
    run = pipeline.load_month("2024-02", "rebuild", *project)
    after = snapshot(data_dir, MONTHS)
    assert run["source_rows"] == 12 and after["2024-02"]["trips"] == 6
    assert after["2024-02"]["run_id"] != before["2024-02"]["run_id"]
    assert after["2024-02"]["hourly_sha256"] != before["2024-02"]["hourly_sha256"]
    assert after["2024-01"] == before["2024-01"]
    assert after["2024-03"] == before["2024-03"]


def change_month_pin(manifest, path):
    sources = json.loads(manifest.read_text())
    sources["months"]["2024-02"] = {"file": path.name, "url": path.as_uri(), "sha256": digest(path)}
    manifest.write_text(json.dumps(sources), encoding="utf-8")


@pytest.mark.parametrize(("selection", "message"), [
    ("* EXCLUDE (total_amount)", "Invalid schema for total_amount: missing"),
    ("* REPLACE (CAST(fare_amount AS VARCHAR) AS fare_amount)", "Invalid schema for fare_amount"),
    ("* REPLACE (1.5 AS PULocationID)", "Invalid schema for pulocationid"),
    ("* REPLACE ('bad' AS tpep_pickup_datetime)", "Invalid schema for tpep_pickup_datetime"),
    ("* REPLACE (NULL::TIMESTAMP AS tpep_pickup_datetime)", "no accepted trips"),
])
def test_bad_replacement_retains_publication_and_audits_failure(project, selection, message):
    data_dir, manifest = project
    pipeline.load_month("2024-02", "ingest", *project)
    before = snapshot(data_dir, ["2024-02"])
    bad = manifest.parent / "broken.parquet"
    with duckdb.connect() as db:
        db.execute(f"COPY (SELECT {selection} FROM read_parquet($input)) TO $output (FORMAT PARQUET)",
                   {"input": str(manifest.parent / "2024-02.parquet"), "output": str(bad)})
    change_month_pin(manifest, bad)
    with pytest.raises(LoadError, match=message):
        pipeline.load_month("2024-02", "ingest", *project)
    assert snapshot(data_dir, ["2024-02"]) == before
    assert query(project, """SELECT source_file, source_rows, finished_at IS NOT NULL
                 FROM load_runs WHERE status = 'failed'""") == [(bad.name, 11, True)]


def test_write_failure_rolls_back_data_and_publication_pointer(project, monkeypatch):
    data_dir, _ = project
    pipeline.load_month("2024-02", "ingest", *project)
    before = snapshot(data_dir, ["2024-02"])
    publish = pipeline.publish

    def fail_after_writes(db, month, run_id):
        publish(db, month, run_id)
        db.execute("DELETE FROM rejected_trips")
        db.execute("DELETE FROM hourly_pickup_zone")
        raise RuntimeError("simulated failure after replacement writes")

    monkeypatch.setattr(pipeline, "publish", fail_after_writes)
    with pytest.raises(RuntimeError, match="simulated failure"):
        pipeline.load_month("2024-02", "rebuild", *project)
    assert snapshot(data_dir, ["2024-02"]) == before
    assert query(project, "SELECT accepted_rows, rejected_rows FROM load_runs WHERE status='failed'") == [(5, 6)]


def test_checksum_failure_does_not_install_partial_or_replace_good_data(project):
    data_dir, manifest = project
    pipeline.load_month("2024-02", "ingest", *project)
    before = snapshot(data_dir, ["2024-02"])
    raw = data_dir / "raw" / "2024-02.parquet"
    raw.unlink()
    (manifest.parent / raw.name).write_bytes(b"truncated")
    with pytest.raises(LoadError, match="SHA-256 mismatch"):
        pipeline.load_month("2024-02", "ingest", *project)
    assert not raw.exists() and not list(raw.parent.glob("*.part"))
    assert snapshot(data_dir, ["2024-02"]) == before
    assert query(project, "SELECT source_rows FROM load_runs WHERE status = 'failed'") == [(None,)]


def test_rebuild_never_refetches_a_missing_raw_file(project):
    data_dir, _ = project
    pipeline.load_month("2024-02", "ingest", *project)
    before = snapshot(data_dir, ["2024-02"])
    raw = data_dir / "raw" / "2024-02.parquet"
    raw.unlink()
    with pytest.raises(FileNotFoundError):
        pipeline.load_month("2024-02", "rebuild", *project)
    assert not raw.exists()
    assert snapshot(data_dir, ["2024-02"]) == before


def test_duplicate_lookup_key_cannot_multiply_trips(project):
    data_dir, manifest = project
    pipeline.load_month("2024-02", "ingest", *project)
    before = snapshot(data_dir, ["2024-02"])
    sources = json.loads(manifest.read_text())
    lookup = manifest.parent / "reference" / sources["lookup"]["file"]
    with lookup.open("a", encoding="utf-8") as stream:
        stream.write("1,Queens,Duplicate,Boro Zone\n")
    sources["lookup"]["sha256"] = digest(lookup)
    manifest.write_text(json.dumps(sources), encoding="utf-8")
    with pytest.raises(LoadError, match="duplicate"):
        pipeline.load_month("2024-02", "rebuild", *project)
    assert snapshot(data_dir, ["2024-02"]) == before
