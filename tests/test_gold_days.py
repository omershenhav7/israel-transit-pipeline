"""Gold days end to end: reruns, day order, missed and failed days, and crashes.

A built day costs about a minute on the VM, so histories are built once per module and
shared. The module fixtures save copies of a root at the points other tests start from, and
a test that changes a root works on its own copy (Delta logs hold table-relative paths, so a
copied root is a working lakehouse). Staging cleanup and gold VACUUM are patched out for the
whole module (`_no_cleanup`): no test here is about retention, which test_gold_publish covers
with the real ones.
"""

import shutil
from datetime import date
from types import SimpleNamespace

import pytest

from gold_fixtures import NOW, put_day, rows_of, run_day, s_route, s_stop, s_stop_time
from transit.gold import common, publish
from transit.gold.common import DATE_COLUMN, GOLD, STAGING, GoldBuildError
from transit.gold.fact import stage_fact
from transit.gold.gate import run_gate
from transit.gold.snapshots import stage_dims
from transit.lakehouse import table_path

D23, D24, D25, D26, D27 = (date(2026, 11, n) for n in range(23, 28))
IN_ORDER = (D23, D24, D25, D26, D27)
SHUFFLED = (D25, D23, D27, D24, D26)

_FACT = "fct_planned_stop_visit"
PARTITIONED = (_FACT, "snapshot_route", "snapshot_stop", "gate_unmatched", "gate_result")
GOLD_TABLES = PARTITIONED + ("dim_route", "dim_stop", "dim_date")
_PERIOD = ("valid_from", "valid_to", "is_current")
_STAMP = ("feed_date", "_loaded_at")

# Every write of publish_dims, then publish_fact, in order: (function, table).
WRITES = (
    ("delete_day", "gate_result"),
    ("write_day", "snapshot_route"),
    ("write_day", "snapshot_stop"),
    ("write_table", "dim_route"),
    ("write_table", "dim_stop"),
    ("write_table", "dim_date"),
    ("write_day", _FACT),
    ("write_day", "gate_unmatched"),
    ("write_day", "gate_result"),
)
_TABLE_ARG = {"write_day": 4, "delete_day": 3, "write_table": 3}

_MAIN, _RENAMED = "Main St", "Renamed St"


def silver(day: date) -> dict:
    """The day's silver overrides for put_day. Stop 100 is renamed on the 24th; stop 200 is
    missing on the 25th, when route R1 also has another destination."""
    stop_100 = s_stop(stop_name=_RENAMED if day == D24 else _MAIN)
    if day == D25:
        return {
            "routes": [s_route(destination_city="Nahariya")],
            "stops": [stop_100],
            "stop_times": [s_stop_time()],
        }
    return {
        "routes": [s_route()],
        "stops": [
            stop_100,
            s_stop(stop_id="200", stop_public_code="10002", stop_name="Second St", lat=32.81),
        ],
        "stop_times": [
            s_stop_time(),
            s_stop_time(
                stop_sequence=2, stop_id="200", arrival_seconds=29400,
                departure_seconds=29400, dist_from_trip_start_m=500,
            ),
        ],
    }


def rebuilt_23() -> dict:
    """The 23rd with other content: stop 100 renamed as on the 24th, R1 from another city."""
    tables = silver(D23)
    tables["stops"] = [s_stop(stop_name=_RENAMED), tables["stops"][1]]
    tables["routes"] = [s_route(origin_city="Tirat Carmel")]
    return tables


def broken(day: date) -> dict:
    """The day's silver with its only visit at an unknown stop: the gate fails (unmatched)."""
    return {**silver(day), "stop_times": [s_stop_time(stop_id="NOSTOP")]}


def stage_and_gate(spark, root, day: date) -> None:
    stage_dims(spark, root, day, NOW)
    stage_fact(spark, root, day, NOW)
    run_gate(spark, root, day, NOW)


def publish_day(spark, root, day: date) -> None:
    publish.publish_dims(spark, root, day, day)
    publish.publish_fact(spark, root, day, day)


def build(spark, root, day: date, tables: dict | None = None) -> None:
    put_day(spark, root, day, **(tables if tables is not None else silver(day)))
    run_day(spark, root, day)


def copy_root(src: str, dst) -> str:
    shutil.copytree(src, dst, dirs_exist_ok=True)
    return str(dst)


def gold(spark, root) -> dict[str, list[dict]]:
    """Every gold table's rows, without _loaded_at."""
    return {t: rows_of(spark, root, GOLD, t) for t in GOLD_TABLES}


def assert_same_gold(spark, root, expected_root) -> None:
    got, expected = gold(spark, root), gold(spark, expected_root)
    for table in GOLD_TABLES:
        assert got[table] == expected[table], table


def day_files(spark, root, day: date, tables=PARTITIONED) -> dict[str, list[str]]:
    """The files of the day's partition of each gold table (inputFiles()), relative to the
    table, so roots copied from one another compare."""
    out = {}
    for table in tables:
        path = table_path(root, GOLD, table)
        df = spark.read.format("delta").load(path)
        column = DATE_COLUMN[table]
        files = df.filter(df[column] == day).inputFiles()
        partition = f"/{GOLD}/{table}/{column}={day.isoformat()}/"
        out[table] = sorted(f.split(f"/{GOLD}/{table}/", 1)[1] for f in files if partition in f)
    return out


def _content(rows) -> list[dict]:
    """Dimension rows without the period columns, sorted as rows_of sorts."""
    rows = [{k: v for k, v in r.items() if k not in _PERIOD} for r in rows]
    return sorted(rows, key=lambda r: repr(sorted((k, str(v)) for k, v in r.items())))


def valid_on(spark, root, dim: str, day: date) -> list[dict]:
    """The dimension's rows valid on the day, without the period columns."""
    return _content(
        r for r in rows_of(spark, root, GOLD, dim)
        if r["valid_from"] <= day and (r["valid_to"] is None or r["valid_to"] >= day)
    )


def snapshot_content(spark, root, snapshot: str, day: date) -> list[dict]:
    return rows_of(spark, root, GOLD, snapshot, day, drop=_STAMP)


def periods_of(spark, root, dim: str, key: str, id_: str) -> list[tuple]:
    rows = [r for r in rows_of(spark, root, GOLD, dim) if r[key] == id_]
    return sorted((r["valid_from"], r["valid_to"], r["is_current"]) for r in rows)


class Crash(Exception):
    """Raised by Writes right after the write it was told to crash after."""


class Writes:
    """Records publish's writes (common.write_day, write_table, delete_day) as (function,
    table), and raises Crash after the write numbered crash_at (from 0), once."""

    def __init__(self, monkeypatch, crash_at: int | None = None):
        self.calls: list[tuple[str, str]] = []
        self.crash_at = crash_at
        for name, table_arg in _TABLE_ARG.items():
            monkeypatch.setattr(common, name, self._wrap(name, getattr(common, name), table_arg))

    def _wrap(self, name, real, table_arg):
        def wrapped(*args):
            result = real(*args)
            self.calls.append((name, args[table_arg]))
            if self.crash_at is not None and len(self.calls) - 1 == self.crash_at:
                self.crash_at = None
                raise Crash(f"crash after write {len(self.calls) - 1}: {name} {args[table_arg]}")
            return result
        return wrapped


@pytest.fixture(scope="module", autouse=True)
def _no_cleanup():
    """No staging cleanup or gold VACUUM in this module (about 14 VACUUMs a day)."""
    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(publish, "cleanup", lambda *args, **kwargs: [])
        mp.setattr(publish, "_vacuum_gold", lambda *args: None)
        yield


@pytest.fixture(scope="module")
def in_order(spark, tmp_path_factory):
    """The five days built in date order. Saved copies: `after_23` (only the 23rd built),
    `staged_25` (23rd and 24th built, 25th gated but not published), `three_days` (23rd to
    25th built). `files_of_23[d]` is day_files of the 23rd right after day d was built;
    `writes_25` the writes of the 25th's publish."""
    root = str(tmp_path_factory.mktemp("in_order"))
    saved, files_of_23 = {}, {}
    for day in IN_ORDER:
        put_day(spark, root, day, **silver(day))
        stage_and_gate(spark, root, day)
        if day == D25:
            saved["staged_25"] = copy_root(root, tmp_path_factory.mktemp("staged_25"))
            with pytest.MonkeyPatch.context() as mp:
                writes = Writes(mp)
                publish_day(spark, root, day)
            saved["writes_25"] = writes.calls
            saved["three_days"] = copy_root(root, tmp_path_factory.mktemp("three_days"))
        else:
            publish_day(spark, root, day)
        if day == D23:
            saved["after_23"] = copy_root(root, tmp_path_factory.mktemp("after_23"))
        files_of_23[day] = day_files(spark, root, D23, (_FACT, "snapshot_route", "snapshot_stop"))
    return SimpleNamespace(root=root, files_of_23=files_of_23, **saved)


@pytest.fixture(scope="module")
def shuffled(spark, tmp_path_factory):
    """The five days built in the order SHUFFLED. Saved copy: `missed` (25th and 23rd built,
    the 24th not)."""
    root = str(tmp_path_factory.mktemp("shuffled"))
    missed = None
    for day in SHUFFLED:
        build(spark, root, day)
        if day == D23:
            missed = copy_root(root, tmp_path_factory.mktemp("missed"))
    return SimpleNamespace(root=root, missed=missed)


@pytest.fixture(scope="module")
def rebuilt(spark, tmp_path_factory, in_order):
    """three_days with the 23rd rebuilt from rebuilt_23(), uninterrupted. Saved copy:
    `staged` (the new 23rd gated, not published). `writes` are its publish's writes."""
    root = copy_root(in_order.three_days, tmp_path_factory.mktemp("rebuilt"))
    put_day(spark, root, D23, **rebuilt_23())
    stage_and_gate(spark, root, D23)
    staged = copy_root(root, tmp_path_factory.mktemp("rebuild_staged"))
    with pytest.MonkeyPatch.context() as mp:
        writes = Writes(mp)
        publish_day(spark, root, D23)
    return SimpleNamespace(root=root, staged=staged, writes=writes.calls)


def test_same_day_twice(spark, tmp_path, in_order):
    root = copy_root(in_order.three_days, tmp_path / "root")
    run_day(spark, root, D24)
    assert_same_gold(spark, root, in_order.three_days)


def test_second_day_leaves_the_first(spark, in_order):
    files = in_order.files_of_23
    for table, names in files[D23].items():
        assert names, table
    assert files[D24] == files[D23]
    assert files[D27] == files[D23]  # nor do the three after it


def test_rebuild_old_day(spark, in_order, rebuilt):
    before, root = in_order.three_days, rebuilt.root
    for day in (D24, D25):
        files = day_files(spark, root, day)
        assert files[_FACT] and files["gate_result"], day
        assert files == day_files(spark, before, day), day

    # The 23rd changed.
    stops = rows_of(spark, root, GOLD, "snapshot_stop", D23)
    assert {r["stop_id"]: r["stop_name"] for r in stops} == {"100": _RENAMED, "200": "Second St"}
    assert periods_of(spark, root, "dim_stop", "stop_id", "100") == [
        (D23, D24, False), (D25, None, True),
    ]

    for dim, snapshot in (("dim_route", "snapshot_route"), ("dim_stop", "snapshot_stop")):
        for day in (D23, D24, D25):
            expected = snapshot_content(spark, root, snapshot, day)
            assert valid_on(spark, root, dim, day) == expected, (dim, day)
        current = _content(r for r in rows_of(spark, root, GOLD, dim) if r["is_current"])
        assert current == snapshot_content(spark, root, snapshot, D25), dim


def test_any_order(spark, in_order, shuffled):
    assert_same_gold(spark, shuffled.root, in_order.root)


def test_missed_day(spark, shuffled):
    root = shuffled.missed
    for table in PARTITIONED:
        assert rows_of(spark, root, GOLD, table, D24) == [], table
        assert rows_of(spark, root, STAGING, table, D24) == [], table
    for table in (_FACT, "snapshot_route", "snapshot_stop", "gate_result"):
        for day in (D23, D25):
            assert rows_of(spark, root, GOLD, table, day), (table, day)

    # Same on both sides: one period across the 24th.
    assert periods_of(spark, root, "dim_stop", "stop_id", "100") == [(D23, None, True)]
    # Different on both sides: the 24th belongs to neither.
    assert periods_of(spark, root, "dim_route", "route_id", "R1") == [
        (D23, D23, False), (D25, None, True),
    ]
    assert valid_on(spark, root, "dim_route", D24) == []
    # Gone on the 25th.
    assert periods_of(spark, root, "dim_stop", "stop_id", "200") == [(D23, D23, False)]


def test_failed_day_does_not_block(spark, tmp_path, in_order):
    root = copy_root(in_order.after_23, tmp_path / "root")
    put_day(spark, root, D24, **broken(D24))
    with pytest.raises(GoldBuildError, match="unmatched"):
        stage_and_gate(spark, root, D24)

    build(spark, root, D25)
    for table in PARTITIONED:
        assert rows_of(spark, root, GOLD, table, D24) == [], table
    assert [r["status"] for r in rows_of(spark, root, GOLD, "gate_result", D25)] == ["passed"]
    assert [r["status"] for r in rows_of(spark, root, STAGING, "gate_result", D24)] == ["failed"]

    build(spark, root, D24)
    assert_same_gold(spark, root, in_order.three_days)


def test_failed_rebuild_keeps_old_rows(spark, tmp_path, in_order):
    root = copy_root(in_order.after_23, tmp_path / "root")
    before = {t: rows_of(spark, root, GOLD, t, drop=()) for t in GOLD_TABLES}

    put_day(spark, root, D23, **broken(D23))
    with pytest.raises(GoldBuildError, match="unmatched"):
        stage_and_gate(spark, root, D23)

    assert {t: rows_of(spark, root, GOLD, t, drop=()) for t in GOLD_TABLES} == before
    (marker,) = rows_of(spark, root, GOLD, "gate_result", D23)
    assert marker["status"] == "passed"
    assert [r["status"] for r in rows_of(spark, root, STAGING, "gate_result", D23)] == ["failed"]


def test_crash_points_are_every_write(in_order, rebuilt):
    assert in_order.writes_25 == list(WRITES)
    assert rebuilt.writes == list(WRITES)


@pytest.mark.parametrize(
    "index", range(len(WRITES)), ids=[f"{i}-{f}-{t}" for i, (f, t) in enumerate(WRITES)]
)
@pytest.mark.parametrize("scenario", ["new_day", "rebuild"])
def test_crash_after_each_write(spark, tmp_path, monkeypatch, in_order, rebuilt, scenario, index):
    if scenario == "new_day":  # the 25th, after the 23rd and 24th
        base, expected, day = in_order.staged_25, in_order.three_days, D25
    else:  # the 23rd with other content, while the 25th is the newest
        base, expected, day = rebuilt.staged, rebuilt.root, D23
    root = copy_root(base, tmp_path / "root")

    writes = Writes(monkeypatch, crash_at=index)
    with pytest.raises(Crash):
        publish_day(spark, root, day)
    assert writes.calls == list(WRITES[: index + 1])
    marker = [r["status"] for r in rows_of(spark, root, GOLD, "gate_result", day)]
    assert marker == (["passed"] if index == len(WRITES) - 1 else [])

    run_day(spark, root, day)  # silver for the day is in the copied root
    assert_same_gold(spark, root, expected)
