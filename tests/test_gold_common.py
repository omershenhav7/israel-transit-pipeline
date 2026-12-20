from datetime import date, datetime

import pytest

from transit.gold import common
from transit.gold.common import (
    GOLD, SCHEMAS, GoldBuildError, delete_day, read_day, table_exists, write_day, write_table,
)
from transit.lakehouse import table_path

D1 = date(2026, 11, 24)
D2 = date(2026, 11, 25)
STAMP = datetime(2026, 11, 25, 6)


def test_schemas_match_the_spec():
    assert [f.name for f in SCHEMAS["fct_planned_stop_visit"]] == [
        "service_date", "trip_id", "stop_sequence", "route_id", "stop_id", "line_id",
        "operator_id", "stop_lat", "stop_lon", "trip_headsign", "trip_start_time",
        "planned_arrival", "planned_departure", "boarding_allowed", "alighting_allowed",
        "dist_from_trip_start_m", "is_first_stop", "is_last_stop", "feed_date", "_loaded_at",
    ]

    def types(table):
        return {f.name: f.dataType.simpleString() for f in SCHEMAS[table]}

    assert all(f.nullable for s in SCHEMAS.values() for f in s)
    assert types("snapshot_stop")["lat"] == "double"
    assert types("snapshot_stop")["lon"] == "double"
    fact = types("fct_planned_stop_visit")
    assert fact["stop_lat"] == "double" and fact["stop_lon"] == "double"
    assert fact["stop_sequence"] == "int" and fact["dist_from_trip_start_m"] == "int"
    assert fact["planned_arrival"] == "timestamp"
    gate = types("gate_result")
    assert gate["visits"] == "bigint" and gate["unmatched_share"] == "double"
    assert gate["baseline_days"] == "int"
    date_types = types("dim_date")
    assert date_types["day_of_week"] == "tinyint" and date_types["month"] == "tinyint"
    assert date_types["year"] == "smallint"
    names = [f.name for f in SCHEMAS["dim_route"]]
    assert names[-3:] == ["valid_from", "valid_to", "is_current"]
    assert "feed_date" not in names and "_loaded_at" not in names
    assert [f.name for f in SCHEMAS["dropped_stop_times"]] == [
        f.name for f in SCHEMAS["gate_unmatched"]
    ]


def route_rows(spark, day, ids):
    rows = [(i, "1", "a", "10", "10", "op", "Op", "bus", "o", "oc", "d", "dc", day, STAMP)
            for i in ids]
    return spark.createDataFrame(rows, SCHEMAS["snapshot_route"])


def read_all(spark, root, table):
    path = table_path(root, GOLD, table)
    return spark.read.format("delta").load(path)


def test_write_day_replaces_only_the_day(spark, tmp_path):
    root = str(tmp_path)
    assert write_day(spark, route_rows(spark, D1, ["a", "b"]), root, GOLD, "snapshot_route", D1) == 2
    assert write_day(spark, route_rows(spark, D2, ["c"]), root, GOLD, "snapshot_route", D2) == 1
    before = read_all(spark, root, "snapshot_route").filter(f"feed_date = '{D2}'")
    files = sorted(before.inputFiles())
    assert write_day(spark, route_rows(spark, D1, ["x", "y", "z"]), root, GOLD, "snapshot_route", D1) == 3
    after = read_all(spark, root, "snapshot_route")
    day1 = sorted(r["route_id"] for r in after.filter(f"feed_date = '{D1}'").collect())
    assert day1 == ["x", "y", "z"]
    day2 = after.filter(f"feed_date = '{D2}'")
    assert [r["route_id"] for r in day2.collect()] == ["c"]
    assert sorted(day2.inputFiles()) == files


def test_write_day_empty(spark, tmp_path):
    root = str(tmp_path)
    assert write_day(spark, route_rows(spark, D1, []), root, GOLD, "snapshot_route", D1) == 0
    assert table_exists(spark, root, GOLD, "snapshot_route")


def test_write_table_replaces_everything(spark, tmp_path):
    root = str(tmp_path)
    df = spark.createDataFrame([(D1, 1, "Monday", False, False, None, D1, 11, 2026)],
                               "date date, day_of_week tinyint, day_name string, "
                               "is_weekend boolean, is_holiday boolean, holiday_name string, "
                               "week_start date, month tinyint, year smallint")
    assert write_table(spark, df, root, "dim_date") == 1
    assert write_table(spark, df.limit(0), root, "dim_date") == 0
    assert read_all(spark, root, "dim_date").count() == 0


def test_read_day_required(spark, tmp_path):
    root = str(tmp_path)
    with pytest.raises(GoldBuildError, match=r"snapshot_route.*2026-11-25"):
        read_day(spark, root, GOLD, "snapshot_route", D2)
    write_day(spark, route_rows(spark, D1, ["a"]), root, GOLD, "snapshot_route", D1)
    with pytest.raises(GoldBuildError, match=r"snapshot_route.*2026-11-25"):
        read_day(spark, root, GOLD, "snapshot_route", D2)
    assert read_day(spark, root, GOLD, "snapshot_route", D1).count() == 1


def test_read_day_not_required(spark, tmp_path):
    df = read_day(spark, str(tmp_path), GOLD, "gate_result", D2, required=False)
    assert df.count() == 0
    assert df.schema == SCHEMAS["gate_result"]


def test_read_day_with_silver_date_column(spark, tmp_path):
    root = str(tmp_path)
    path = table_path(root, "silver", "routes")
    spark.createDataFrame([("r", D1)], "route_id string, feed_date date").write.format(
        "delta").partitionBy("feed_date").save(path)
    df = read_day(spark, root, "silver", "routes", D1, date_column="feed_date")
    assert df.count() == 1


def test_delete_day_missing_table(spark, tmp_path):
    delete_day(spark, str(tmp_path), GOLD, "gate_result", D1)


def test_delete_day(spark, tmp_path):
    root = str(tmp_path)
    write_day(spark, route_rows(spark, D1, ["a"]), root, GOLD, "snapshot_route", D1)
    write_day(spark, route_rows(spark, D2, ["b"]), root, GOLD, "snapshot_route", D2)
    delete_day(spark, root, GOLD, "snapshot_route", D1)
    left = read_all(spark, root, "snapshot_route").select("route_id").collect()
    assert [r["route_id"] for r in left] == ["b"]


def test_write_day_count_mismatch(spark, tmp_path, monkeypatch):
    monkeypatch.setattr(common, "_count_day", lambda *a, **k: 1)
    with pytest.raises(GoldBuildError):
        write_day(spark, route_rows(spark, D1, ["a", "b"]), str(tmp_path), GOLD,
                  "snapshot_route", D1)
