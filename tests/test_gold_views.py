"""The date join: each visit with the route and stop versions valid on its service date.

The gold tables are written directly (no build): stop 100 is "Main St" from the 23rd to the
24th and "Renamed St" from the 25th. The 26th has one visit of an unknown route and one at an
unknown stop.
"""

from datetime import date, datetime

import pytest

from transit.gold.common import GOLD, SCHEMAS, write_day, write_table
from transit.gold.dims import dim_date
from transit.gold.views import planned_visits, register_views

D23, D24, D25, D26 = (date(2026, 11, n) for n in range(23, 27))
NOW = datetime(2026, 11, 26, 6)
_FACT = "fct_planned_stop_visit"

COLUMNS = [f.name for f in SCHEMAS[_FACT]] + [
    "route_direction", "route_variant", "line_public_number", "operator_name", "mode",
    "origin_name", "origin_city", "destination_name", "destination_city",
    "stop_public_code", "stop_name", "street", "stop_city", "platform", "floor",
    "station_id", "station_name", "route_matched", "stop_matched",
]

_ROUTE = {
    "route_id": "R1", "route_direction": "1", "route_variant": "a", "line_id": "100",
    "line_public_number": "10", "operator_id": "5", "operator_name": "Operator Five",
    "mode": "bus", "origin_name": "Origin", "origin_city": "Haifa",
    "destination_name": "Destination", "destination_city": "Acre",
}
_STOP = {
    "stop_id": "100", "stop_public_code": "10001", "stop_name": "Main St", "street": "Main",
    "city": "Haifa", "lat": 32.8, "lon": 35.0, "station_id": None, "station_name": None,
    "platform": None, "floor": None,
}


def frame(spark, table: str, rows: list[dict]):
    schema = SCHEMAS[table]
    return spark.createDataFrame([tuple(r.get(f.name) for f in schema) for r in rows], schema)


def visit(day: date, **kw) -> dict:
    return {
        "service_date": day, "trip_id": "T1", "stop_sequence": 1, "route_id": "R1",
        "stop_id": "100", "line_id": "100", "operator_id": "5", "stop_lat": 32.8,
        "stop_lon": 35.0, "trip_headsign": "Acre",
        "trip_start_time": datetime.combine(day, datetime.min.time()).replace(hour=8),
        "planned_arrival": datetime.combine(day, datetime.min.time()).replace(hour=8),
        "planned_departure": datetime.combine(day, datetime.min.time()).replace(hour=8),
        "boarding_allowed": True, "alighting_allowed": True, "dist_from_trip_start_m": 0,
        "is_first_stop": True, "is_last_stop": True, "feed_date": day, "_loaded_at": NOW,
        **kw,
    }


VISITS = {
    D23: [visit(D23)],
    D24: [visit(D24), visit(D24, trip_id="T2")],
    D25: [visit(D25)],
    D26: [
        visit(D26, route_id="RX", line_id="999", operator_id="77"),
        visit(D26, trip_id="T3", stop_id="NOSTOP", stop_lat=None, stop_lon=None),
    ],
}


@pytest.fixture(scope="module")
def root(spark, tmp_path_factory):
    root = str(tmp_path_factory.mktemp("views"))
    for day, rows in VISITS.items():
        write_day(spark, frame(spark, _FACT, rows), root, GOLD, _FACT, day)
    period = {"valid_from": D23, "valid_to": None, "is_current": True}
    write_table(spark, frame(spark, "dim_route", [{**_ROUTE, **period}]), root, "dim_route")
    stops = [
        {**_STOP, "valid_from": D23, "valid_to": D24, "is_current": False},
        {**_STOP, "stop_name": "Renamed St", "valid_from": D25, "valid_to": None,
         "is_current": True},
    ]
    write_table(spark, frame(spark, "dim_stop", stops), root, "dim_stop")
    write_table(spark, dim_date(spark, D26), root, "dim_date")
    return root


def test_columns(spark, root):
    assert planned_visits(spark, root).columns == COLUMNS


def test_matches_the_version_of_the_day(spark, root):
    rows = planned_visits(spark, root, D23, D25).collect()
    names = sorted((r["service_date"], r["trip_id"], r["stop_name"]) for r in rows)
    assert names == [
        (D23, "T1", "Main St"),
        (D24, "T1", "Main St"),  # valid_to
        (D24, "T2", "Main St"),
        (D25, "T1", "Renamed St"),  # valid_from
    ]
    assert all(r["route_matched"] and r["stop_matched"] for r in rows)
    assert {r["stop_city"] for r in rows} == {"Haifa"}
    assert {r["operator_name"] for r in rows} == {"Operator Five"}


def test_keeps_unmatched_and_never_multiplies(spark, root):
    rows = {r["trip_id"]: r for r in planned_visits(spark, root, D26, D26).collect()}
    assert len(rows) == len(VISITS[D26])

    route_gone = rows["T1"]
    assert (route_gone["route_matched"], route_gone["stop_matched"]) == (False, True)
    assert route_gone["operator_name"] is None and route_gone["line_public_number"] is None
    assert (route_gone["line_id"], route_gone["operator_id"]) == ("999", "77")
    assert route_gone["stop_name"] == "Renamed St"

    stop_gone = rows["T3"]
    assert (stop_gone["route_matched"], stop_gone["stop_matched"]) == (True, False)
    assert stop_gone["stop_name"] is None and stop_gone["stop_city"] is None
    assert stop_gone["line_id"] == "100"

    total = sum(len(v) for v in VISITS.values())
    assert planned_visits(spark, root).count() == total


def test_dates_filter(spark, root):
    def days(date_from, date_to):
        rows = planned_visits(spark, root, date_from, date_to).collect()
        return sorted({r["service_date"] for r in rows})

    assert days(D24, D24) == [D24]
    assert days(D24, D25) == [D24, D25]
    assert days(D25, None) == [D25, D26]
    assert days(None, D24) == [D23, D24]
    assert days(None, None) == [D23, D24, D25, D26]


def test_fact_plan_reads_one_partition(spark, root):
    plan = planned_visits(spark, root, D24, D24)._jdf.queryExecution().executedPlan().toString()
    partition_filters = [line for line in plan.splitlines() if "PartitionFilters" in line]
    assert any("service_date" in line for line in partition_filters), plan
    assert "BroadcastHashJoin" in plan or "BroadcastNestedLoopJoin" in plan, plan


def test_register_views(spark, root):
    register_views(spark, root)
    total = sum(len(v) for v in VISITS.values())
    assert spark.sql("select count(*) from planned_visits").first()[0] == total
    assert spark.sql("select count(*) from fct_planned_stop_visit").first()[0] == total
    assert spark.sql("select count(*) from dim_stop").first()[0] == 2
    assert spark.sql("select count(*) from dim_route").first()[0] == 1
    assert spark.sql("select count(*) from dim_date where date = '2026-11-26'").first()[0] == 1
