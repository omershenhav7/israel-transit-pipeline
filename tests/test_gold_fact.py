from datetime import date, timedelta

import pytest
from pyspark.sql import functions as F

from gold_fixtures import (
    DAY, NOW, SILVER_SCHEMAS, s_calendar, s_operator, s_reject, s_route, s_stop,
    s_stop_time, s_trip, silver_df,
)
from transit.gold.common import SCHEMAS
from transit.gold.fact import (
    build_fact, runs_on, service_instant, split_stop_times, trip_ends,
)
from transit.gold.snapshots import snapshot_route, snapshot_stop

# The session time zone is Asia/Jerusalem: get_spark sets it, and the spark fixture uses it.

_DAYS = ("sunday", "monday", "tuesday", "wednesday", "thursday", "friday", "saturday")


def local(spark, seconds: int, day: date) -> str:
    df = spark.range(1).select(
        F.date_format(service_instant(F.lit(seconds), day), "yyyy-MM-dd HH:mm").alias("t")
    )
    return df.first()["t"]


def test_past_midnight(spark):
    assert local(spark, 91800, DAY) == "2026-11-26 01:30"


def test_clock_change_days(spark):
    assert local(spark, 28800, date(2027, 3, 26)) == "2027-03-26 08:00"
    assert local(spark, 28800, date(2027, 10, 31)) == "2027-10-31 08:00"
    assert local(spark, 1800, date(2027, 3, 26)) == "2027-03-25 23:30"
    assert local(spark, 1800, date(2027, 10, 31)) == "2027-10-31 01:30"


def runs(spark, rows, day=DAY) -> set[str]:
    df = silver_df(spark, "calendar", rows).filter(runs_on(day))
    return {r["service_id"] for r in df.collect()}


def test_runs_on(spark):
    rows = [
        s_calendar(service_id="inside", start_date=DAY - timedelta(days=7)),
        s_calendar(service_id="flag_off", wednesday=False, thursday=True),
        s_calendar(service_id="starts_on_d", start_date=DAY),
        s_calendar(service_id="ends_on_d", start_date=DAY - timedelta(days=7), end_date=DAY),
        s_calendar(service_id="starts_after", start_date=DAY + timedelta(days=1)),
        s_calendar(service_id="ended_before", start_date=DAY - timedelta(days=7),
                   end_date=DAY - timedelta(days=1)),
    ]
    assert runs(spark, rows) == {"inside", "starts_on_d", "ends_on_d"}


@pytest.mark.parametrize("offset", range(7))
def test_runs_on_each_weekday(spark, offset):
    # DAY is a Wednesday; DAY + offset is the weekday _DAYS[(3 + offset) % 7].
    day = DAY + timedelta(days=offset)
    flag = _DAYS[(3 + offset) % 7]
    rows = [
        s_calendar(service_id=d, **{x: x == d for x in _DAYS},
                   start_date=DAY, end_date=DAY + timedelta(days=30))
        for d in _DAYS
    ]
    assert runs(spark, rows, day) == {flag}


def split(spark, stop_times, trips, calendar, day=DAY):
    return split_stop_times(
        silver_df(spark, "stop_times", stop_times), silver_df(spark, "trips", trips),
        silver_df(spark, "calendar", calendar), day,
    )


def test_split_drops_unknown_trip_and_calendar(spark):
    running, dropped = split(
        spark,
        [
            s_stop_time(), s_stop_time(trip_id="X"), s_stop_time(trip_id="T2"),
            s_stop_time(trip_id="T3"),
        ],
        [s_trip(), s_trip(trip_id="T2", service_id="S9"), s_trip(trip_id="T3", service_id="S3")],
        [s_calendar(), s_calendar(service_id="S3", wednesday=False, sunday=True)],
    )
    assert dropped.columns == ["reason", "missing_id", "visits"]
    got = {(r["reason"], r["missing_id"], r["visits"]) for r in dropped.collect()}
    assert got == {("trip_missing", "X", 1), ("calendar_missing", "S9", 1)}
    (row,) = running.collect()
    assert row["trip_id"] == "T1" and row["route_id"] == "R1"
    assert row["trip_headsign"] == "Acre"
    assert set(SILVER_SCHEMAS["stop_times"].fieldNames()) <= set(running.columns)


def ends_by_sequence(spark, kept, rejects):
    """{(trip_id, stop_sequence): (trip_start_time "HH:mm" or None, is_first, is_last)}."""
    stop_times = silver_df(spark, "stop_times", kept)
    trips = silver_df(spark, "trips", [s_trip(), s_trip(trip_id="T2")])
    calendar = silver_df(spark, "calendar", [s_calendar()])
    rejects_df = silver_df(spark, "_rejects", rejects)
    running, _ = split_stop_times(stop_times, trips, calendar, DAY)
    ends = trip_ends(stop_times, rejects_df)
    fact = build_fact(
        running, ends,
        snapshot_route(silver_df(spark, "routes", [s_route()]),
                       silver_df(spark, "operators", [s_operator()]), DAY, NOW),
        snapshot_stop(silver_df(spark, "stops", [s_stop()]), DAY, NOW), DAY, NOW,
    ).select(
        "trip_id", "stop_sequence", F.date_format("trip_start_time", "HH:mm").alias("start"),
        "is_first_stop", "is_last_stop",
    )
    return {
        (r["trip_id"], r["stop_sequence"]): (r["start"], r["is_first_stop"], r["is_last_stop"])
        for r in fact.collect()
    }


def times(*sequences, trip_id="T1"):
    # Row n departs at 08:00 + n minutes, so the start time shows which row it came from.
    return [
        s_stop_time(trip_id=trip_id, stop_sequence=n, departure_seconds=28800 + 60 * n,
                    arrival_seconds=28800 + 60 * n)
        for n in sequences
    ]


def test_ends_all_kept(spark):
    got = ends_by_sequence(spark, times(1, 2, 3), [])
    assert got == {
        ("T1", 1): ("08:01", True, False),
        ("T1", 2): ("08:01", False, False),
        ("T1", 3): ("08:01", False, True),
    }


def test_ends_first_rejected(spark):
    got = ends_by_sequence(spark, times(2, 3), [s_reject("T1", "1")])
    assert got == {("T1", 2): (None, False, False), ("T1", 3): (None, False, True)}


def test_ends_last_rejected(spark):
    got = ends_by_sequence(spark, times(1, 2), [s_reject("T1", "3")])
    assert got == {("T1", 1): ("08:01", True, False), ("T1", 2): ("08:01", False, False)}


def test_ends_middle_rejected(spark):
    got = ends_by_sequence(spark, times(1, 3), [s_reject("T1", " 2 ")])
    assert got == {("T1", 1): ("08:01", True, False), ("T1", 3): ("08:01", False, True)}


def test_ends_unreadable_sequence(spark):
    got = ends_by_sequence(spark, times(1, 2, 3), [s_reject("T1", "x")])
    assert got == {("T1", n): (None, None, None) for n in (1, 2, 3)}


def test_ends_ignore_other_tables_rejects(spark):
    other = {**s_reject("T1", "x"), "table": "trips"}
    got = ends_by_sequence(spark, times(1, 2), [other])
    assert got == {("T1", 1): ("08:01", True, False), ("T1", 2): ("08:01", False, True)}


def test_single_stop_and_neighbour_trip(spark):
    # T1's only stop is kept as sequence 1; T2's sequence 1 is rejected. T3 has only an
    # unreadable reject and no kept row, so it isn't in the fact and affects nobody.
    kept = times(1) + times(2, trip_id="T2")
    got = ends_by_sequence(spark, kept, [s_reject("T2", "1"), s_reject("T3", "x")])
    assert got == {("T1", 1): ("08:01", True, True), ("T2", 2): (None, False, True)}


def fact_of(spark, stop_times, routes=None, stops=None):
    running, _ = split_stop_times(
        silver_df(spark, "stop_times", stop_times), silver_df(spark, "trips", [s_trip()]),
        silver_df(spark, "calendar", [s_calendar()]), DAY,
    )
    ends = trip_ends(silver_df(spark, "stop_times", stop_times), silver_df(spark, "_rejects", []))
    snap_route = snapshot_route(
        silver_df(spark, "routes", routes or [s_route()]),
        silver_df(spark, "operators", [s_operator()]), DAY, NOW,
    )
    snap_stop = snapshot_stop(silver_df(spark, "stops", stops or [s_stop()]), DAY, NOW)
    return build_fact(running, ends, snap_route, snap_stop, DAY, NOW)


def test_fact_columns(spark):
    fact = fact_of(spark, [s_stop_time()])
    assert [(f.name, f.dataType) for f in fact.schema] == [
        (f.name, f.dataType) for f in SCHEMAS["fct_planned_stop_visit"]
    ]
    (row,) = fact.collect()
    assert row["line_id"] == "100" and row["operator_id"] == "5"
    assert row["stop_lat"] == 32.8 and row["stop_lon"] == 35.0
    assert row["feed_date"] == DAY and row["service_date"] == DAY
    assert row["route_id"] == "R1" and row["stop_id"] == "100"
    assert row["trip_headsign"] == "Acre" and row["_loaded_at"] == NOW
    assert row["boarding_allowed"] is True and row["dist_from_trip_start_m"] == 0
    shown = fact.select(
        *[F.date_format(c, "yyyy-MM-dd HH:mm").alias(c)
          for c in ("trip_start_time", "planned_arrival", "planned_departure")]
    ).first()
    assert tuple(shown) == ("2026-11-25 08:00",) * 3


def test_unmatched_route_and_stop_stay(spark):
    fact = fact_of(
        spark, [s_stop_time(), s_stop_time(stop_sequence=2, stop_id="999")],
        routes=[s_route(route_id="R7")],
    )
    rows = sorted(fact.collect(), key=lambda r: r["stop_sequence"])
    assert len(rows) == 2
    assert all(r["line_id"] is None and r["operator_id"] is None for r in rows)
    assert rows[0]["stop_lat"] == 32.8 and rows[0]["stop_lon"] == 35.0
    assert rows[1]["stop_lat"] is None and rows[1]["stop_lon"] is None
