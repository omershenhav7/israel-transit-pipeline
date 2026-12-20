"""Checks of gold on the VM, run inside the Airflow container (needs GTFS_BUCKET and AWS keys).

    python scripts/gold_check.py count --feed-date 2026-11-25
    python scripts/gold_check.py rows --feed-date 2026-11-25
    python scripts/gold_check.py files
    python scripts/gold_check.py invariant
    python scripts/gold_check.py measure --feed-date 2026-11-25

`count` is independent of the pipeline: it reads the landing zip with zipfile and csv only,
with no Spark and no `transit` import. The other commands read gold with Spark.
"""

import argparse
import csv
import io
import os
import sys
import tempfile
import time
import zipfile
from datetime import date

_FACT = "fct_planned_stop_visit"
_SNAPSHOTS = ("snapshot_route", "snapshot_stop")
_DIMS = (("dim_route", "snapshot_route", "route_id"), ("dim_stop", "snapshot_stop", "stop_id"))
_WEEKDAYS = ("monday", "tuesday", "wednesday", "thursday", "friday", "saturday", "sunday")


def _bucket() -> str:
    return os.environ["GTFS_BUCKET"]


# ---------------------------------------------------------------- count (no Spark, no transit)


def _rows(zf: zipfile.ZipFile, name: str):
    """(header, line, row dict) for each data row of a feed file; header without BOM."""
    with zf.open(name) as raw:
        text = io.TextIOWrapper(raw, encoding="utf-8-sig", newline="")
        reader = csv.reader(text)
        header = next(reader)
        for row in reader:
            yield header, ",".join(row), dict(zip(header, row))


def _seconds(gtfs_time: str) -> int:
    h, m, s = (int(p) for p in gtfs_time.strip().split(":"))
    return h * 3600 + m * 60 + s


def count(day: date) -> None:
    """Stop times of bus trips running on the day, and five sample lines of stop_times.txt."""
    import boto3

    key = f"landing/gtfs/feed_date={day.isoformat()}/gtfs.zip"
    with tempfile.TemporaryDirectory() as tmp:
        path = os.path.join(tmp, "gtfs.zip")
        boto3.client("s3").download_file(_bucket(), key, path)
        with zipfile.ZipFile(path) as zf:
            # The same rules as silver and gold: bus is route_type 3 (trimmed), ids untrimmed.
            bus_routes = {
                r["route_id"] for _, _, r in _rows(zf, "routes.txt")
                if r["route_type"].strip() == "3"
            }
            weekday, ymd = _WEEKDAYS[day.weekday()], day.strftime("%Y%m%d")
            running_services = {
                r["service_id"] for _, _, r in _rows(zf, "calendar.txt")
                if r[weekday].strip() == "1"
                and r["start_date"].strip() <= ymd <= r["end_date"].strip()
            }
            running = sorted(
                r["trip_id"] for _, _, r in _rows(zf, "trips.txt")
                if r["route_id"] in bus_routes and r["service_id"] in running_services
            )
            running_set = set(running)
            # Samples: the first trip by ID, the first with an arrival past 24:00, and three
            # trips spread through the sorted IDs. The first stop time of each.
            spread = {running[len(running) * k // 4] for k in (1, 2, 3)} if running else set()
            first_by_trip: dict[str, tuple[int, str]] = {}
            late: tuple[str, int, str] | None = None
            visits = 0
            header = None
            for header, line, r in _rows(zf, "stop_times.txt"):
                trip = r["trip_id"]
                if trip not in running_set:
                    continue
                visits += 1
                seq = int(r["stop_sequence"].strip())
                if trip in spread or trip == running[0]:
                    if trip not in first_by_trip or seq < first_by_trip[trip][0]:
                        first_by_trip[trip] = (seq, line)
                if r["arrival_time"].strip() and _seconds(r["arrival_time"]) >= 86400:
                    if late is None or (trip, seq) < late[:2]:
                        late = (trip, seq, line)

    print(f"count {day}: {visits} stop times of {len(running)} bus trips running")
    if header:
        print("stop_times.txt columns: " + ",".join(header))
    samples = []
    if running:
        samples.append(("first trip", first_by_trip[running[0]][1]))
    if late:
        samples.append(("first trip past 24:00", late[2]))
    samples += [("spread", first_by_trip[t][1]) for t in sorted(spread) if t in first_by_trip]
    shown = set()
    for label, line in samples:
        if line not in shown and len(shown) < 5:
            shown.add(line)
            print(f"  {label}: {line}")


# ---------------------------------------------------------------- Spark commands


def _spark():
    from transit.spark import get_spark

    return get_spark("gold_check")


def _root() -> str:
    from transit.spark import lakehouse_path

    return lakehouse_path()


def _load(spark, table: str):
    from transit.gold.common import GOLD
    from transit.lakehouse import table_path

    return spark.read.format("delta").load(table_path(_root(), GOLD, table))


def _day_of(spark, table: str, day: date):
    from pyspark.sql import functions as F

    from transit.gold.common import DATE_COLUMN

    return _load(spark, table).filter(F.col(DATE_COLUMN[table]) == F.lit(day))


def rows(day: date) -> None:
    """Row count and a content hash of the day's partitions and of the dimensions."""
    from pyspark.sql import functions as F

    spark = _spark()
    frames = [(t, _day_of(spark, t, day)) for t in (_FACT, *_SNAPSHOTS, "gate_unmatched")]
    frames += [(t, _load(spark, t)) for t in ("dim_route", "dim_stop", "dim_date")]
    for table, df in frames:
        columns = [c for c in df.columns if c != "_loaded_at"]
        row = df.agg(
            F.count(F.lit(1)).alias("rows"),
            F.sum(F.xxhash64(*columns).cast("decimal(38,0)")).alias("hash"),
        ).first()
        print(f"{table}: rows {row['rows']}, hash {row['hash']}")


def files() -> None:
    """Every file of every fact and snapshot partition, sorted."""
    spark = _spark()
    for table in (_FACT, *_SNAPSHOTS):
        for path in sorted(_load(spark, table).inputFiles()):
            print(path)


def _landing_dates() -> set[date]:
    import boto3

    pages = boto3.client("s3").get_paginator("list_objects_v2").paginate(
        Bucket=_bucket(), Prefix="landing/gtfs/"
    )
    out = set()
    for page in pages:
        for obj in page.get("Contents", []):
            key = obj["Key"]
            if key.endswith("/gtfs.zip") and "feed_date=" in key:
                out.add(date.fromisoformat(key.split("feed_date=", 1)[1].split("/", 1)[0]))
    return out


def invariant() -> None:
    """For every date in gold gate_result: rows that differ between the dimension rows valid
    on it and its snapshot. Then the captured zips with no gate_result row."""
    from pyspark.sql import functions as F

    spark = _spark()
    dates = _load(spark, "gate_result").select(F.col("service_date").alias("d")).distinct()
    built = sorted(r["d"] for r in dates.collect())
    for dim, snapshot, _ in _DIMS:
        content = [
            c for c in _load(spark, snapshot).columns if c not in ("feed_date", "_loaded_at")
        ]
        dim_df = _load(spark, dim)
        valid = dates.join(
            dim_df,
            (dim_df["valid_from"] <= F.col("d"))
            & (dim_df["valid_to"].isNull() | (dim_df["valid_to"] >= F.col("d"))),
        ).select(F.col("d").alias("feed_date"), *content)
        snaps = (
            _load(spark, snapshot).join(dates, F.col("feed_date") == F.col("d"), "left_semi")
            .select("feed_date", *content)
        )
        diff = valid.exceptAll(snaps).unionByName(snaps.exceptAll(valid))
        counts = {r["feed_date"]: r["count"] for r in diff.groupBy("feed_date").count().collect()}
        for d in built:
            print(f"{dim} {d}: {counts.get(d, 0)} differing rows")
    unbuilt = sorted(_landing_dates() - set(built))
    print("captured, no gate_result: " + (", ".join(map(str, unbuilt)) or "none"))


def _sizes(spark, paths: list[str]) -> int:
    jvm, conf = spark._jvm, spark._jsc.hadoopConfiguration()
    total = 0
    for p in paths:
        path = jvm.org.apache.hadoop.fs.Path(p)
        total += path.getFileSystem(conf).getFileStatus(path).getLen()
    return total


def _timed(action) -> float:
    start = time.monotonic()
    action()
    return time.monotonic() - start


def measure(day: date) -> None:
    """Sizes of the day's partitions, and how long the usual reads take."""
    from transit.gold.dims import periods
    from transit.gold.views import planned_visits

    spark = _spark()
    root = _root()
    for table in (_FACT, *_SNAPSHOTS):
        paths = _day_of(spark, table, day).inputFiles()
        mb = _sizes(spark, paths) / 1e6
        print(f"{table} {day}: {mb:.1f} MB in {len(paths)} files")

    fact = _day_of(spark, _FACT, day)
    seconds = _timed(lambda: fact.groupBy("line_id").count().collect())
    print(f"fact {day} by line_id: {seconds:.1f} s")
    joined = planned_visits(spark, root, day, day)
    seconds = _timed(lambda: joined.groupBy("operator_name").count().collect())
    print(f"planned_visits {day} by operator_name: {seconds:.1f} s")

    for dim, snapshot, key in _DIMS:
        snaps = _load(spark, snapshot)
        size = _sizes(spark, snaps.inputFiles())
        seconds = _timed(lambda: periods(snaps, key, dim).count())
        print(f"{dim} from all {snapshot}: {seconds:.1f} s, {size / 1e6:.1f} MB read")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = parser.add_subparsers(dest="command", required=True)
    for name in ("count", "rows", "measure"):
        sub.add_parser(name).add_argument(
            "--feed-date", required=True, type=date.fromisoformat
        )
    sub.add_parser("files")
    sub.add_parser("invariant")
    args = parser.parse_args(argv)

    if args.command == "count":
        count(args.feed_date)
    elif args.command == "rows":
        rows(args.feed_date)
    elif args.command == "files":
        files()
    elif args.command == "invariant":
        invariant()
    else:
        measure(args.feed_date)
    return 0


if __name__ == "__main__":
    sys.exit(main())
