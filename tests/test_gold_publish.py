from datetime import date

import pytest

from gold_fixtures import DAY, NOW, put_day, rows_of, run_day, s_stop, s_stop_time
from transit.gold import common, publish
from transit.gold.common import GOLD, SCHEMAS, STAGING, GoldBuildError, write_day
from transit.gold.fact import stage_fact
from transit.gold.gate import run_gate
from transit.gold.snapshots import stage_dims
from transit.lakehouse import table_path

_FACT = "fct_planned_stop_visit"
PARTITIONED = (_FACT, "snapshot_route", "snapshot_stop", "gate_unmatched", "gate_result")
GOLD_TABLES = PARTITIONED + ("dim_route", "dim_stop", "dim_date")


def stage_and_gate(spark, root, day: date = DAY) -> None:
    stage_dims(spark, root, day, NOW)
    stage_fact(spark, root, day, NOW)
    run_gate(spark, root, day, NOW)


def versions(spark, root) -> dict[str, int | None]:
    """The latest Delta version of each gold table, None if it doesn't exist."""
    from delta.tables import DeltaTable

    out = {}
    for table in GOLD_TABLES:
        path = table_path(root, GOLD, table)
        out[table] = (
            DeltaTable.forPath(spark, path).history(1).first()["version"]
            if DeltaTable.isDeltaTable(spark, path) else None
        )
    return out


@pytest.fixture
def no_cleanup(monkeypatch):
    """Skip staging cleanup and gold VACUUM: about 14 VACUUMs a day, for tests about order
    and refusals. test_first_run_with_no_tables and the retention test keep them."""
    monkeypatch.setattr(publish, "cleanup", lambda *args, **kwargs: [])
    monkeypatch.setattr(publish, "_vacuum_gold", lambda *args: None)


@pytest.fixture(scope="module")
def published(spark, tmp_path_factory):
    """A root where DAY was built from nothing: no staging or gold table existed."""
    root = str(tmp_path_factory.mktemp("published"))
    put_day(spark, root)
    run_day(spark, root)
    return root


def test_first_run_with_no_tables(spark, published):
    assert all(v is not None for v in versions(spark, published).values())
    (marker,) = rows_of(spark, published, GOLD, "gate_result", DAY)
    assert marker["status"] == "passed" and marker["visits"] == 1
    assert len(rows_of(spark, published, GOLD, _FACT, DAY)) == 1
    assert [r["route_id"] for r in rows_of(spark, published, GOLD, "dim_route")] == ["R1"]
    assert [r["stop_id"] for r in rows_of(spark, published, GOLD, "dim_stop")] == ["100"]
    assert min(r["date"] for r in rows_of(spark, published, GOLD, "dim_date")) == date(
        2026, 11, 1
    )


def test_copies_are_exact(spark, published):
    for table in PARTITIONED:
        staged = rows_of(spark, published, STAGING, table, DAY, drop=())
        assert rows_of(spark, published, GOLD, table, DAY, drop=()) == staged, table
    assert rows_of(spark, published, GOLD, "gate_result", DAY)  # not trivially equal


def test_refused_without_a_pass(spark, tmp_path, no_cleanup):
    root = str(tmp_path)
    put_day(spark, root)
    run_day(spark, root)
    before = versions(spark, root)
    gold_rows = {t: rows_of(spark, root, GOLD, t, drop=()) for t in GOLD_TABLES}

    def refused():
        with pytest.raises(GoldBuildError):
            publish.publish_dims(spark, root, DAY, DAY)
        with pytest.raises(GoldBuildError):
            publish.publish_fact(spark, root, DAY, DAY)

    # A passed day where stage_fact ran again afterwards: no staged row.
    stage_fact(spark, root, DAY, NOW)
    assert rows_of(spark, root, STAGING, "gate_result", DAY) == []
    refused()

    # A failed row.
    run_gate(spark, root, DAY, NOW)
    (row,) = rows_of(spark, root, STAGING, "gate_result", DAY, drop=())
    failed = tuple({**row, "status": "failed"}[f.name] for f in SCHEMAS["gate_result"])
    write_day(
        spark, spark.createDataFrame([failed], SCHEMAS["gate_result"]), root, STAGING,
        "gate_result", DAY,
    )
    refused()

    assert versions(spark, root) == before
    assert {t: rows_of(spark, root, GOLD, t, drop=()) for t in GOLD_TABLES} == gold_rows


def test_refused_with_no_staging_at_all(spark, tmp_path):
    root = str(tmp_path)
    with pytest.raises(GoldBuildError):
        publish.publish_dims(spark, root, DAY, DAY)
    with pytest.raises(GoldBuildError):
        publish.publish_fact(spark, root, DAY, DAY)
    assert all(v is None for v in versions(spark, root).values())


def test_write_order(spark, tmp_path, monkeypatch, no_cleanup):
    root = str(tmp_path)
    put_day(spark, root)
    stage_and_gate(spark, root)

    calls = []
    real_write_day, real_write_table = common.write_day, common.write_table
    real_delete_day, real_check = common.delete_day, publish.check_periods

    def write_day_(spark, df, root, layer, table, day):
        calls.append(("write_day", layer, table))
        return real_write_day(spark, df, root, layer, table, day)

    def write_table_(spark, df, root, table):
        calls.append(("write_table", table))
        return real_write_table(spark, df, root, table)

    def delete_day_(spark, root, layer, table, day):
        calls.append(("delete_day", layer, table))
        return real_delete_day(spark, root, layer, table, day)

    def check_(dim_df, day_snapshot, key, day):
        calls.append(("check", key))
        return real_check(dim_df, day_snapshot, key, day)

    monkeypatch.setattr(common, "write_day", write_day_)
    monkeypatch.setattr(common, "write_table", write_table_)
    monkeypatch.setattr(common, "delete_day", delete_day_)
    monkeypatch.setattr(publish, "check_periods", check_)

    assert publish.publish_dims(spark, root, DAY, DAY) == {"dim_route": 1, "dim_stop": 1}
    assert publish.publish_fact(spark, root, DAY, DAY) == 1

    assert calls == [
        ("delete_day", GOLD, "gate_result"),
        ("write_day", GOLD, "snapshot_route"),
        ("write_day", GOLD, "snapshot_stop"),
        ("check", "route_id"),
        ("check", "stop_id"),
        ("write_table", "dim_route"),
        ("write_table", "dim_stop"),
        ("write_table", "dim_date"),
        ("write_day", GOLD, _FACT),
        ("write_day", GOLD, "gate_unmatched"),
        ("write_day", GOLD, "gate_result"),
    ]


def test_period_check_failure_stops(spark, tmp_path, monkeypatch, no_cleanup):
    root = str(tmp_path)
    put_day(spark, root)
    run_day(spark, root)
    before = versions(spark, root)
    dims_and_fact = {
        t: rows_of(spark, root, GOLD, t, drop=()) for t in ("dim_route", "dim_stop", _FACT)
    }

    put_day(spark, root, stops=[s_stop(stop_name="Renamed St")])
    stage_and_gate(spark, root)

    def broken(*args):
        raise GoldBuildError("period check failed")

    monkeypatch.setattr(publish, "check_periods", broken)
    with pytest.raises(GoldBuildError, match="period check failed"):
        publish.publish_dims(spark, root, DAY, DAY)

    after = versions(spark, root)
    for table in ("dim_route", "dim_stop", "dim_date", _FACT):
        assert after[table] == before[table], table
    assert {
        t: rows_of(spark, root, GOLD, t, drop=()) for t in ("dim_route", "dim_stop", _FACT)
    } == dims_and_fact
    assert rows_of(spark, root, GOLD, "gate_result", DAY) == []
    # The snapshots of D are already in gold.
    assert rows_of(spark, root, GOLD, "snapshot_stop", DAY)[0]["stop_name"] == "Renamed St"


def test_no_gold_partition_is_ever_removed(spark, tmp_path):
    root = str(tmp_path)
    old, new = date(2026, 11, 1), date(2026, 11, 25)
    # 1000 good visits and one at an unknown stop: within the limit, and gate_unmatched
    # gets a row, so every partitioned table has the day.
    stop_times = [s_stop_time(stop_sequence=i) for i in range(1, 1001)]
    stop_times.append(s_stop_time(trip_id="T1", stop_sequence=1001, stop_id="NOSTOP"))
    for day in (old, new):
        put_day(spark, root, day, stop_times=stop_times)
        run_day(spark, root, day, today=new)

    for table in PARTITIONED:
        assert rows_of(spark, root, STAGING, table, old) == [], table
        assert rows_of(spark, root, STAGING, table, new), table
        assert rows_of(spark, root, GOLD, table, old), table
        assert rows_of(spark, root, GOLD, table, new), table
