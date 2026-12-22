from datetime import date

import pytest

from gold_fixtures import (
    DAY, NOW, put_day, rows_of, s_operator, s_route, s_stop,
    silver_df,
)
from transit.gold.common import SCHEMAS, STAGING, GoldBuildError, write_day
from transit.gold.snapshots import snapshot_route, snapshot_stop, stage_dims
from transit.lakehouse import table_path


def routes_df(spark, rows):
    return silver_df(spark, "routes", rows)


def stops_df(spark, rows):
    return silver_df(spark, "stops", rows)


def test_snapshot_route(spark):
    df = snapshot_route(
        routes_df(spark, [s_route()]), silver_df(spark, "operators", [s_operator()]), DAY, NOW
    )
    assert df.columns == [f.name for f in SCHEMAS["snapshot_route"]]
    (row,) = df.collect()
    assert row["route_id"] == "R1" and row["operator_id"] == "5"
    assert row["operator_name"] == "Operator Five"
    assert row["mode"] == "bus"
    assert row["feed_date"] == DAY and row["_loaded_at"] == NOW
    assert row["line_id"] == "100" and row["line_public_number"] == "10"
    assert row["origin_city"] == "Haifa" and row["destination_city"] == "Acre"


def test_missing_operator_gives_null_name(spark):
    df = snapshot_route(
        routes_df(spark, [s_route(operator_id="77")]),
        silver_df(spark, "operators", [s_operator()]), DAY, NOW,
    )
    (row,) = df.collect()
    assert row["route_id"] == "R1" and row["operator_id"] == "77"
    assert row["operator_name"] is None


def test_station_is_a_row_in_its_own_station(spark):
    stops = [
        s_stop(stop_id="100", station_id="900"),
        s_stop(stop_id="900", stop_name="Central Station", location_type=1),
    ]
    df = snapshot_stop(stops_df(spark, stops), DAY, NOW)
    assert df.columns == [f.name for f in SCHEMAS["snapshot_stop"]]
    rows = {r["stop_id"]: r for r in df.collect()}
    assert set(rows) == {"100", "900"}
    assert rows["100"]["stop_name"] == "Main St"
    assert rows["900"]["stop_name"] == "Central Station"
    assert (rows["900"]["lat"], rows["900"]["lon"]) == (32.8, 35.0)
    for row in rows.values():  # so grouping by station covers visits at the station itself
        assert row["station_id"] == "900" and row["station_name"] == "Central Station"
        assert row["feed_date"] == DAY and row["_loaded_at"] == NOW


def test_missing_station_gives_null_name(spark):
    (row,) = snapshot_stop(stops_df(spark, [s_stop(station_id="900")]), DAY, NOW).collect()
    assert row["station_id"] == "900" and row["station_name"] is None


def test_station_must_be_a_station(spark):
    stops = [
        s_stop(stop_id="100", station_id="101"),
        s_stop(stop_id="101", stop_name="Other Stop"),
    ]
    rows = snapshot_stop(stops_df(spark, stops), DAY, NOW).collect()
    assert sorted(r["stop_id"] for r in rows) == ["100", "101"]
    assert all(r["station_name"] is None for r in rows)


def gate_row(spark, day):
    return spark.createDataFrame(
        [(day, "passed") + (None,) * 15 + (NOW,)], SCHEMAS["gate_result"]
    )


def test_stage_dims_writes_and_clears_the_old_pass(spark, tmp_path):
    root = str(tmp_path)
    put_day(spark, root)
    other = date(2026, 11, 24)
    write_day(spark, gate_row(spark, DAY), root, STAGING, "gate_result", DAY)
    write_day(spark, gate_row(spark, other), root, STAGING, "gate_result", other)

    assert stage_dims(spark, root, DAY, NOW) == {"routes": 1, "stops": 1}

    left = rows_of(spark, root, STAGING, "gate_result")
    assert [r["service_date"] for r in left] == [other]
    (route,) = rows_of(spark, root, STAGING, "snapshot_route", DAY)
    assert route["route_id"] == "R1" and route["operator_name"] == "Operator Five"
    (stop,) = rows_of(spark, root, STAGING, "snapshot_stop", DAY)
    assert stop["stop_id"] == "100"


def test_stage_needs_this_day(spark, tmp_path):
    root = str(tmp_path)
    put_day(spark, root, date(2026, 11, 24))
    with pytest.raises(GoldBuildError, match="2026-11-25"):
        stage_dims(spark, root, DAY, NOW)
    assert not (tmp_path / "gold_staging").exists()


def test_stage_needs_operators(spark, tmp_path):
    from delta.tables import DeltaTable

    root = str(tmp_path)
    put_day(spark, root)
    DeltaTable.forPath(spark, table_path(root, "silver", "operators")).delete(
        f"feed_date = '{DAY.isoformat()}'"
    )
    with pytest.raises(GoldBuildError, match="operators"):
        stage_dims(spark, root, DAY, NOW)
    assert not (tmp_path / "gold_staging").exists()
