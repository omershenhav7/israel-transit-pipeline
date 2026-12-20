from datetime import date

import pytest

from gold_fixtures import (
    DAY, NOW, put_day, rows_of, s_calendar, s_operator, s_reject, s_route,
    s_stop, s_stop_time, s_trip,
)
from transit.gold.common import SCHEMAS, STAGING, GoldBuildError, write_day
from transit.gold.fact import stage_fact
from transit.gold.snapshots import stage_dims
from transit.lakehouse import table_path


def staged(spark, root, **overrides):
    put_day(spark, root, **overrides)
    stage_dims(spark, root, DAY, NOW)


def gate_row(spark, day):
    return spark.createDataFrame(
        [(day, "passed") + (None,) * 15 + (NOW,)], SCHEMAS["gate_result"]
    )


def delete_silver_day(spark, root, table):
    from delta.tables import DeltaTable

    DeltaTable.forPath(spark, table_path(root, "silver", table)).delete(
        f"feed_date = '{DAY.isoformat()}'"
    )


def test_stage_fact_writes_both_tables(spark, tmp_path):
    root = str(tmp_path)
    staged(spark, root, stop_times=[
        s_stop_time(),
        s_stop_time(trip_id="NOTRIP", stop_sequence=1),
        s_stop_time(trip_id="NOTRIP", stop_sequence=2),
        s_stop_time(trip_id="T2", stop_sequence=1),
    ], trips=[s_trip(), s_trip(trip_id="T2", service_id="NOCAL")])

    assert stage_fact(spark, root, DAY, NOW) == {"visits": 1, "dropped": 3}

    (visit,) = rows_of(spark, root, STAGING, "fct_planned_stop_visit", DAY, drop=())
    assert visit["trip_id"] == "T1" and visit["line_id"] == "100"
    assert visit["operator_id"] == "5" and visit["stop_lat"] == 32.8
    assert visit["is_first_stop"] is True and visit["_loaded_at"] == NOW
    dropped = rows_of(spark, root, STAGING, "dropped_stop_times", DAY, drop=())
    assert [(r["reason"], r["missing_id"], r["visits"]) for r in dropped] == [
        ("calendar_missing", "NOCAL", 1), ("trip_missing", "NOTRIP", 2),
    ]
    assert all(r["service_date"] == DAY and r["_loaded_at"] == NOW for r in dropped)


def test_stage_fact_clears_the_old_pass(spark, tmp_path):
    root = str(tmp_path)
    staged(spark, root)
    other = date(2026, 11, 24)
    write_day(spark, gate_row(spark, DAY), root, STAGING, "gate_result", DAY)
    write_day(spark, gate_row(spark, other), root, STAGING, "gate_result", other)

    stage_fact(spark, root, DAY, NOW)

    left = rows_of(spark, root, STAGING, "gate_result")
    assert [r["service_date"] for r in left] == [other]


@pytest.mark.parametrize("table", ["stop_times", "trips", "calendar"])
def test_stage_needs_this_day(spark, tmp_path, table):
    root = str(tmp_path)
    staged(spark, root)
    delete_silver_day(spark, root, table)
    with pytest.raises(GoldBuildError, match=table):
        stage_fact(spark, root, DAY, NOW)
    assert not (tmp_path / "gold_staging" / "fct_planned_stop_visit").exists()


def test_stage_needs_staged_snapshots(spark, tmp_path):
    root = str(tmp_path)
    put_day(spark, root)
    with pytest.raises(GoldBuildError, match="snapshot"):
        stage_fact(spark, root, DAY, NOW)
    assert not (tmp_path / "gold_staging" / "fct_planned_stop_visit").exists()
    assert not (tmp_path / "gold_staging" / "dropped_stop_times").exists()


def test_empty_rejects_is_fine(spark, tmp_path):
    root = str(tmp_path)
    staged(spark, root)
    assert stage_fact(spark, root, DAY, NOW) == {"visits": 1, "dropped": 0}
    assert rows_of(spark, root, STAGING, "dropped_stop_times", DAY) == []


def test_no_rejects_table_is_fine(spark, tmp_path):
    import shutil

    root = str(tmp_path)
    staged(spark, root)
    shutil.rmtree(table_path(root, "silver", "_rejects"))
    assert stage_fact(spark, root, DAY, NOW)["visits"] == 1


def test_rejects_make_trip_ends_unknown(spark, tmp_path):
    root = str(tmp_path)
    staged(spark, root, rejects=[s_reject("T1", "oops")])
    stage_fact(spark, root, DAY, NOW)
    (visit,) = rows_of(spark, root, STAGING, "fct_planned_stop_visit", DAY)
    assert visit["is_first_stop"] is None and visit["is_last_stop"] is None


def test_no_more_rows_than_silver(spark, tmp_path):
    root = str(tmp_path)
    stop_times = [
        s_stop_time(trip_id=t, stop_sequence=q, stop_id=s)
        for t in ("T1", "T2") for q, s in ((1, "100"), (2, "101"))
    ]
    staged(
        spark, root,
        routes=[s_route(), s_route(route_id="R2", operator_id="6", line_id="200")],
        operators=[s_operator(), s_operator(operator_id="6", operator_name="Six")],
        stops=[s_stop(), s_stop(stop_id="101", stop_name="Second")],
        trips=[s_trip(), s_trip(trip_id="T2", route_id="R2")],
        stop_times=stop_times,
    )
    result = stage_fact(spark, root, DAY, NOW)
    rows = rows_of(spark, root, STAGING, "fct_planned_stop_visit", DAY)
    assert result["visits"] == len(rows) <= len(stop_times)
    keys = [(r["trip_id"], r["stop_sequence"]) for r in rows]
    assert len(set(keys)) == len(keys) == 4
    assert {r["operator_id"] for r in rows} == {"5", "6"}


def test_other_days_of_silver_are_ignored(spark, tmp_path):
    root = str(tmp_path)
    other = date(2026, 11, 24)
    put_day(
        spark, root, other,
        trips=[s_trip(trip_id="OLD")], stop_times=[s_stop_time(trip_id="OLD")],
        calendar=[s_calendar(tuesday=True, start_date=other, end_date=DAY)],
    )
    staged(spark, root)
    assert stage_fact(spark, root, DAY, NOW) == {"visits": 1, "dropped": 0}
    rows = rows_of(spark, root, STAGING, "fct_planned_stop_visit")
    assert [r["trip_id"] for r in rows] == ["T1"]
