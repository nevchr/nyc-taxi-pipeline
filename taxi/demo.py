import hashlib
import json

import duckdb

from .pipeline import DB_NAME, load_month
from .sources import DATA, MANIFEST, read_manifest


def row_digest(db, ordered_sql, month):
    """Hash a canonical stream of newline-delimited JSON records in key order."""
    digest = hashlib.sha256()
    cursor = db.execute(ordered_sql, [month])
    while rows := cursor.fetchmany(8192):
        digest.update(("\n".join(row[0] for row in rows) + "\n").encode("utf-8"))
    return digest.hexdigest()


def snapshot(data_dir, months):
    result = {}
    with duckdb.connect(str(data_dir / DB_NAME), read_only=True) as db:
        for month in months:
            run_id, = db.execute("SELECT run_id FROM published_months WHERE source_month = ?", [month]).fetchone()
            trips, = db.execute(
                "SELECT sum(trip_count) FROM hourly_pickup_zone WHERE source_month = ?", [month]
            ).fetchone()
            hourly = row_digest(db, """
                SELECT to_json(h) FROM hourly_pickup_zone h WHERE source_month = ?
                ORDER BY pickup_hour, pickup_zone_id
            """, month)
            rejects = row_digest(db, """
                SELECT to_json(r) FROM rejected_trips r WHERE source_month = ? ORDER BY source_row
            """, month)
            result[month] = {"run_id": str(run_id), "trips": trips, "hourly_sha256": hourly,
                             "rejects_sha256": rejects}
    return result


def check_replacement(before, after, target):
    for month, old in before.items():
        new = after[month]
        if month != target:
            if old != new:
                raise RuntimeError(f"{month}: an untargeted publication changed")
        elif (old["run_id"] == new["run_id"] or
              any(old[key] != new[key] for key in ("trips", "hourly_sha256", "rejects_sha256"))):
            raise RuntimeError(f"{target}: replacement run or content comparison failed")


def run_demo(data_dir=DATA, manifest=MANIFEST):
    months = sorted(read_manifest(manifest)["months"])
    target = months[1]
    for month in months:
        print(json.dumps(load_month(month, "ingest", data_dir, manifest)), flush=True)
    previous = snapshot(data_dir, months)
    for operation in ("ingest", "rebuild"):
        print(json.dumps(load_month(target, operation, data_dir, manifest)), flush=True)
        current = snapshot(data_dir, months)
        check_replacement(previous, current, target)
        print(f"{operation} verified for {target}. Trips {previous[target]['trips']:,} -> "
              f"{current[target]['trips']:,}. All content hashes match. "
              "Other months retain their publication IDs.", flush=True)
        previous = current
    print(json.dumps(previous, indent=2))
