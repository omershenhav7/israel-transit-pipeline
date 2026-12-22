from datetime import date

import pytest

from gold_fixtures import (
    DAY, NOW, put_day, rows_of, s_operator, s_reject, s_route, s_stop, s_stop_time, s_trip,
)
from transit.gold.common import GOLD, SCHEMAS, STAGING, GoldBuildError, write_day
from transit.gold.fact import stage_fact
from transit.gold.gate import run_gate
from transit.gold.snapshots import stage_dims
from transit.lakehouse import table_path

_FACT = "fct_planned_stop_visit"
_COUNTS = ("stop_missing", "route_missing", "operator_missing", "trip_missing",
           "calendar_missing")


def good(n: int, trip_id: str = "T1") -> list[dict]:
    """n visits of one trip at one stop."""
    return [s_stop_time(trip_id=trip_id, stop_sequence=i) for i in range(1, n + 1)]


def stage(spark, root, n: int = 1, extra: list[dict] = (), **overrides) -> None:
    """Stage DAY with n good visits plus `extra` stop times."""
    put_day(spark, root, stop_times=good(n) + list(extra), **overrides)
    stage_dims(spark, root, DAY, NOW)
    stage_fact(spark, root, DAY, NOW)


def staged_result(spark, root) -> dict:
    (row,) = rows_of(spark, root, STAGING, "gate_result", DAY, drop=())
    return row


def unmatched_rows(spark, root) -> list[tuple]:
    return [
        (r["reason"], r["missing_id"], r["visits"])
        for r in rows_of(spark, root, STAGING, "gate_unmatched", DAY)
    ]


def rewrite(spark, root, table, rows) -> None:
    """Replace DAY's staged partition of a table with these rows (Row objects or tuples)."""
    write_day(spark, spark.createDataFrame(rows, SCHEMAS[table]), root, STAGING, table, DAY)


def staged_rows(spark, root, table) -> list:
    df = spark.read.format("delta").load(table_path(root, STAGING, table))
    return df.collect()


def gold_result(spark, root, day: date, visits: int) -> None:
    values = {f.name: None for f in SCHEMAS["gate_result"]}
    values.update(service_date=day, status="passed", visits=visits, _loaded_at=NOW)
    row = tuple(values[f.name] for f in SCHEMAS["gate_result"])
    write_day(
        spark, spark.createDataFrame([row], SCHEMAS["gate_result"]), root, GOLD,
        "gate_result", day,
    )


def test_clean_day_passes(spark, tmp_path):
    root = str(tmp_path)
    stage(spark, root, n=3)

    result = run_gate(spark, root, DAY, NOW)

    assert result["status"] == "passed" and result["failed_checks"] is None
    assert (result["visits"], result["trips"], result["routes"], result["stops"]) == (
        3, 1, 1, 1
    )
    assert all(result[c] == 0 for c in _COUNTS)
    assert result["unmatched_share"] == 0.0 and result["trips_without_start"] == 0
    assert result["count_check"] == "not_enough_history"
    assert result["baseline_visits"] is None and result["baseline_days"] == 0
    assert result["service_date"] == DAY and result["_loaded_at"] == NOW
    assert staged_result(spark, root) == result
    assert unmatched_rows(spark, root) == []


@pytest.mark.parametrize("kind", ["kept", "dropped"])
def test_limit_boundary(spark, tmp_path, kind):
    bad = (
        s_stop_time(trip_id="T1", stop_sequence=5000, stop_id="NOSTOP") if kind == "kept"
        else s_stop_time(trip_id="NOTRIP", stop_sequence=1)
    )
    root = str(tmp_path)
    stage(spark, root, n=999, extra=[bad])
    result = run_gate(spark, root, DAY, NOW)
    assert result["status"] == "passed" and result["unmatched_share"] == 0.001

    root = str(tmp_path / "over")
    stage(spark, root, n=998, extra=[bad])
    with pytest.raises(GoldBuildError, match="unmatched"):
        run_gate(spark, root, DAY, NOW)
    result = staged_result(spark, root)
    assert result["status"] == "failed" and result["failed_checks"] == "unmatched"
    assert result["unmatched_share"] == 1 / 999


# (count column, missing_id, kept in the fact, stop times to add, silver overrides)
_REASONS = {
    "route_missing": (
        "route_missing", "NOROUTE", True, [s_stop_time(trip_id="T2")],
        {"trips": [s_trip(), s_trip(trip_id="T2", route_id="NOROUTE")]},
    ),
    "operator_missing": (
        "operator_missing", "9", True, [s_stop_time(trip_id="T2")],
        {
            "trips": [s_trip(), s_trip(trip_id="T2", route_id="R2")],
            "routes": [s_route(), s_route(route_id="R2", operator_id="9")],
            "operators": [s_operator()],
        },
    ),
    "stop_missing": (
        "stop_missing", "NOSTOP", True,
        [s_stop_time(trip_id="T2", stop_id="NOSTOP")],
        {"trips": [s_trip(), s_trip(trip_id="T2")]},
    ),
    "trip_missing": (
        "trip_missing", "NOTRIP", False, [s_stop_time(trip_id="NOTRIP")], {},
    ),
    "calendar_missing": (
        "calendar_missing", "NOCAL", False, [s_stop_time(trip_id="T2")],
        {"trips": [s_trip(), s_trip(trip_id="T2", service_id="NOCAL")]},
    ),
}


@pytest.mark.parametrize("case", list(_REASONS))
def test_reasons(spark, tmp_path, case):
    column, missing_id, kept, extra, overrides = _REASONS[case]
    root = str(tmp_path)
    stage(spark, root, n=1000, extra=extra, **overrides)

    result = run_gate(spark, root, DAY, NOW)

    assert result["status"] == "passed"
    assert {c: result[c] for c in _COUNTS} == {c: int(c == column) for c in _COUNTS}
    assert result["unmatched_share"] == 1 / 1001
    assert unmatched_rows(spark, root) == [(column, missing_id, 1)]
    trips = {r["trip_id"] for r in rows_of(spark, root, STAGING, _FACT, DAY)}
    added = extra[0]["trip_id"]
    assert (added in trips) is kept
    assert result["visits"] == (1001 if kept else 1000)


def test_two_problems_count_once(spark, tmp_path):
    root = str(tmp_path)
    stage(
        spark, root, n=1000, extra=[s_stop_time(trip_id="T2", stop_id="NOSTOP")],
        trips=[s_trip(), s_trip(trip_id="T2", route_id="NOROUTE")],
    )
    result = run_gate(spark, root, DAY, NOW)
    assert result["route_missing"] == 1 and result["stop_missing"] == 0
    assert result["unmatched_share"] == 1 / 1001
    assert unmatched_rows(spark, root) == [("route_missing", "NOROUTE", 1)]


def test_visit_at_a_station_is_matched(spark, tmp_path):
    root = str(tmp_path)
    stage(
        spark, root, n=2, extra=[s_stop_time(trip_id="T2", stop_id="ST1")],
        trips=[s_trip(), s_trip(trip_id="T2")],
        stops=[s_stop(), s_stop(stop_id="ST1", location_type=1, lat=31.7, lon=35.2)],
    )
    result = run_gate(spark, root, DAY, NOW)
    assert result["status"] == "passed" and result["stop_missing"] == 0
    assert (result["visits"], result["stops"]) == (3, 2)
    assert unmatched_rows(spark, root) == []
    (visit,) = [r for r in rows_of(spark, root, STAGING, _FACT, DAY) if r["stop_id"] == "ST1"]
    assert (visit["stop_lat"], visit["stop_lon"]) == (31.7, 35.2)


def test_missing_station_is_not_unmatched(spark, tmp_path):
    root = str(tmp_path)
    stage(spark, root, n=2, stops=[s_stop(station_id="NOSTATION")])
    result = run_gate(spark, root, DAY, NOW)
    assert result["status"] == "passed" and result["stop_missing"] == 0
    assert unmatched_rows(spark, root) == []


def test_empty_day_fails(spark, tmp_path):
    root = str(tmp_path)
    stage(spark, root, n=2)
    rewrite(spark, root, _FACT, [])
    with pytest.raises(GoldBuildError, match="not_empty"):
        run_gate(spark, root, DAY, NOW)
    result = staged_result(spark, root)
    assert result["failed_checks"] == "not_empty" and result["visits"] == 0
    assert result["unmatched_share"] == 0.0


def test_duplicate_visit_fails(spark, tmp_path):
    root = str(tmp_path)
    stage(spark, root, n=2)
    rows = staged_rows(spark, root, _FACT)
    rewrite(spark, root, _FACT, rows + rows[:1])
    with pytest.raises(GoldBuildError, match="unique_visits"):
        run_gate(spark, root, DAY, NOW)
    assert staged_result(spark, root)["failed_checks"] == "unique_visits"


def test_duplicate_route_and_stop_fail(spark, tmp_path):
    root = str(tmp_path)
    stage(spark, root, n=2)
    (route,) = staged_rows(spark, root, "snapshot_route")
    no_name = {**route.asDict(), "operator_name": None}
    rewrite(spark, root, "snapshot_route", [route, tuple(no_name.values())])
    (stop,) = staged_rows(spark, root, "snapshot_stop")
    rewrite(spark, root, "snapshot_stop", [stop, stop])

    with pytest.raises(GoldBuildError, match="unique_dims"):
        run_gate(spark, root, DAY, NOW)
    result = staged_result(spark, root)
    assert result["failed_checks"] == "unique_dims"
    assert (result["routes"], result["stops"], result["visits"]) == (2, 2, 2)
    assert all(result[c] == 0 for c in _COUNTS)
    assert unmatched_rows(spark, root) == []


@pytest.mark.parametrize("change", [
    {"planned_arrival": None}, {"route_id": None}, {"feed_date": date(2026, 11, 24)},
])
def test_null_arrival_and_wrong_date_fail(spark, tmp_path, change):
    root = str(tmp_path)
    stage(spark, root, n=2)
    first, second = staged_rows(spark, root, _FACT)
    rewrite(spark, root, _FACT, [first, tuple({**second.asDict(), **change}.values())])
    with pytest.raises(GoldBuildError, match="required_values"):
        run_gate(spark, root, DAY, NOW)
    failed = staged_result(spark, root)["failed_checks"]
    # A null route_id is also an unknown route.
    assert failed in ("required_values", "required_values,unmatched")
    if "route_id" not in change:
        assert failed == "required_values"


def test_failed_checks_are_in_table_order(spark, tmp_path):
    root = str(tmp_path)
    stage(spark, root, n=1, extra=[s_stop_time(stop_sequence=2, stop_id="NOSTOP")])
    rows = staged_rows(spark, root, _FACT)
    rewrite(spark, root, _FACT, rows + rows)
    with pytest.raises(GoldBuildError, match="unique_visits, unmatched|unique_visits,unmatched"):
        run_gate(spark, root, DAY, NOW)
    assert staged_result(spark, root)["failed_checks"] == "unique_visits,unmatched"


def test_failed_gate_writes_results_and_leaves_gold(spark, tmp_path):
    from delta.tables import DeltaTable

    root = str(tmp_path)
    stage(spark, root, n=1, extra=[s_stop_time(stop_sequence=2, stop_id="NOSTOP")])
    gold_result(spark, root, date(2026, 11, 18), 100)
    fact = spark.read.format("delta").load(table_path(root, STAGING, _FACT))
    write_day(spark, fact.filter("stop_sequence = 1"), root, GOLD, _FACT, DAY)

    def gold_state():
        return {
            t: (
                DeltaTable.forPath(spark, table_path(root, GOLD, t)).history(1)
                .first()["version"],
                rows_of(spark, root, GOLD, t, drop=()),
            )
            for t in ("gate_result", _FACT)
        }

    before = gold_state()
    with pytest.raises(GoldBuildError, match="unmatched"):
        run_gate(spark, root, DAY, NOW)

    assert gold_state() == before
    assert rows_of(spark, root, GOLD, "gate_unmatched") == []
    result = staged_result(spark, root)
    assert result["status"] == "failed" and result["stop_missing"] == 1
    assert unmatched_rows(spark, root) == [("stop_missing", "NOSTOP", 1)]


def test_count_flag_is_recorded_and_passes(spark, tmp_path):
    root = str(tmp_path)
    gold_result(spark, root, date(2026, 11, 11), 100)
    gold_result(spark, root, date(2026, 11, 18), 100)
    gold_result(spark, root, date(2026, 12, 2), 1000)  # after D: not history
    stage(spark, root, n=1000)

    result = run_gate(spark, root, DAY, NOW)

    assert result["status"] == "passed" and result["count_check"] == "unusual"
    assert result["baseline_visits"] == 100.0 and result["baseline_days"] == 2


def test_trips_without_start(spark, tmp_path):
    root = str(tmp_path)
    stage(
        spark, root, n=3, extra=good(2, trip_id="T2"),
        trips=[s_trip(), s_trip(trip_id="T2")],
        rejects=[s_reject(trip_id="T1", stop_sequence="0")],
    )
    result = run_gate(spark, root, DAY, NOW)
    assert result["trips"] == 2 and result["trips_without_start"] == 1
