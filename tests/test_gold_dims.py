import random
from datetime import date

import pytest

from transit.gold.common import SCHEMAS, GoldBuildError
from transit.gold.dims import check_periods, dim_date, periods

_PERIOD = ("valid_from", "valid_to", "is_current")
_STAMP = ("feed_date", "_loaded_at")
_NOW = date(2026, 11, 25)

_STOP = {
    "stop_public_code": "10001", "stop_name": "Main St", "street": "Main", "city": "Haifa",
    "lat": 32.8, "lon": 35.0, "station_id": "900", "station_name": "Central",
    "platform": "2", "floor": "1",
}
_ROUTE = {
    "route_direction": "1", "route_variant": "a", "line_id": "100",
    "line_public_number": "10", "operator_id": "5", "operator_name": "Operator Five",
    "mode": "bus", "origin_name": "Origin", "origin_city": "Haifa",
    "destination_name": "Destination", "destination_city": "Acre",
}
_TABLES = {
    "snapshot_stop": ("stop_id", _STOP, "dim_stop"),
    "snapshot_route": ("route_id", _ROUTE, "dim_route"),
}


def d(n: int) -> date:
    return date(2026, 11, n)


def snaps(spark, rows, table: str = "snapshot_stop"):
    """Snapshot rows from (feed_date, id, changes); changes override the default columns."""
    from datetime import datetime

    key, base, _ = _TABLES[table]
    schema = SCHEMAS[table]
    data = []
    for day, ident, changes in rows:
        r = {**base, **changes, key: ident, "feed_date": day,
             "_loaded_at": datetime(2026, 11, 25, 6)}
        data.append(tuple(r[f.name] for f in schema))
    return spark.createDataFrame(data, schema)


def dims(spark, rows, table: str = "snapshot_stop") -> list[dict]:
    key, _, dim = _TABLES[table]
    df = periods(snaps(spark, rows, table), key, dim)
    assert df.columns == [f.name for f in SCHEMAS[dim]]
    return sorted((r.asDict() for r in df.collect()), key=lambda r: (r[key], r["valid_from"]))


def spans(rows, column: str = "stop_name"):
    return [(r["stop_id"], r[column], r["valid_from"], r["valid_to"], r["is_current"])
            for r in rows]


def test_a_b_a(spark):
    rows = dims(spark, [
        (d(19), "100", {"stop_name": "A"}), (d(20), "100", {"stop_name": "B"}),
        (d(21), "100", {"stop_name": "A"}),
    ])
    assert spans(rows) == [
        ("100", "A", d(19), d(19), False), ("100", "B", d(20), d(20), False),
        ("100", "A", d(21), None, True),
    ]


def test_missed_day_same_sides(spark):
    rows = dims(spark, [(d(19), "100", {"stop_name": "A"}), (d(21), "100", {"stop_name": "A"})])
    assert spans(rows) == [("100", "A", d(19), None, True)]


def test_missed_day_different_sides(spark):
    rows = dims(spark, [(d(19), "100", {"stop_name": "A"}), (d(21), "100", {"stop_name": "B"})])
    assert spans(rows) == [("100", "A", d(19), d(19), False), ("100", "B", d(21), None, True)]
    assert not valid_on(rows, d(20))


def test_id_missing_then_back(spark):
    rows = dims(spark, [
        (d(19), "100", {}), (d(19), "200", {}), (d(20), "200", {}),
        (d(21), "100", {}), (d(21), "200", {}),
    ])
    assert [(r["stop_id"], r["valid_from"], r["valid_to"], r["is_current"]) for r in rows] == [
        ("100", d(19), d(19), False), ("100", d(21), None, True), ("200", d(19), None, True),
    ]


def test_id_gone_from_newest_day(spark):
    rows = dims(spark, [
        (d(19), "100", {}), (d(20), "100", {}), (d(19), "200", {}), (d(20), "200", {}),
        (d(21), "200", {}),
    ])
    assert [(r["stop_id"], r["valid_from"], r["valid_to"], r["is_current"]) for r in rows] == [
        ("100", d(19), d(20), False), ("200", d(19), None, True),
    ]


def test_nulls_compare(spark):
    same = dims(spark, [(d(19), "100", {"floor": None}), (d(20), "100", {"floor": None})])
    assert spans(same, "floor") == [("100", None, d(19), None, True)]
    changed = dims(spark, [(d(19), "100", {"floor": None}), (d(20), "100", {"floor": "3"})])
    assert spans(changed, "floor") == [
        ("100", None, d(19), d(19), False), ("100", "3", d(20), None, True),
    ]
    back = dims(spark, [(d(19), "100", {"floor": "3"}), (d(20), "100", {"floor": None})])
    assert len(back) == 2


def _tracked(table: str) -> list[str]:
    key = _TABLES[table][0]
    return [f.name for f in SCHEMAS[table] if f.name not in (key, *_STAMP)]


_COLUMNS = [(t, c) for t in _TABLES for c in _tracked(t)]


@pytest.mark.parametrize(("table", "column"), _COLUMNS, ids=[c for _, c in _COLUMNS])
def test_each_column_makes_a_version(spark, table, column):
    key, base, _ = _TABLES[table]
    value = base[column]
    changed = value + 1e-6 if isinstance(value, float) else value + "x"
    rows = dims(spark, [(d(19), "1", {}), (d(20), "1", {column: changed})], table)
    assert [(r[column], r["valid_from"], r["valid_to"]) for r in rows] == [
        (value, d(19), d(19)), (changed, d(20), None),
    ]


def _five_days() -> list:
    return [
        (d(19), "100", {"stop_name": "A"}), (d(19), "200", {}),
        (d(20), "100", {"stop_name": "B"}), (d(20), "200", {"floor": None}),
        (d(22), "100", {"stop_name": "B"}), (d(22), "200", {}), (d(22), "300", {}),
        (d(23), "100", {"stop_name": "A"}), (d(23), "300", {}),
        (d(24), "100", {"stop_name": "A"}), (d(24), "200", {}), (d(24), "300", {}),
    ]


def test_shuffled_order(spark):
    expected = dims(spark, _five_days())
    rng = random.Random(7)
    for _ in range(3):
        rows = _five_days()
        rng.shuffle(rows)
        assert dims(spark, rows) == expected


def valid_on(rows: list[dict], day: date, key: str = "stop_id") -> set[tuple]:
    """Tracked content of the dimension rows valid on day, as a set of tuples."""
    return {
        tuple(v for k, v in r.items() if k not in _PERIOD)
        for r in rows
        if r["valid_from"] <= day and (r["valid_to"] is None or r["valid_to"] >= day)
    }


def snapshot_of(spark, rows, day: date) -> set[tuple]:
    df = snaps(spark, [r for r in rows if r[0] == day]).drop(*_STAMP)
    return {tuple(r) for r in df.collect()}


def test_late_old_day_does_not_move_others(spark):
    first = [(d(19), "100", {"stop_name": "A"}), (d(21), "100", {"stop_name": "A"})]
    before = dims(spark, first)
    after = dims(spark, first + [(d(20), "100", {"stop_name": "B"})])
    assert spans(after) == [
        ("100", "A", d(19), d(19), False), ("100", "B", d(20), d(20), False),
        ("100", "A", d(21), None, True),
    ]
    for day in (d(19), d(21)):
        assert valid_on(after, day) == valid_on(before, day)
    assert [r["valid_from"] for r in after if r["is_current"]] == [d(21)]


def _generated(seed: int) -> list:
    rng = random.Random(seed)
    days = [d(n) for n in (2, 3, 5, 6, 9, 10)]  # gaps between 3-5, 6-9
    rows = []
    for day in days:
        for ident in ("1", "2", "3", "4"):
            if rng.random() < 0.8:
                rows.append((day, ident, {
                    "stop_name": rng.choice(["A", "B"]), "floor": rng.choice([None, "1"]),
                }))
    return days, rows


def _assert_every_day(spark, days, rows):
    out = dims(spark, rows)
    dim_df = periods(snaps(spark, rows), "stop_id", "dim_stop")
    for day in days:
        assert valid_on(out, day) == snapshot_of(spark, rows, day), day
        day_df = snaps(spark, [r for r in rows if r[0] == day])
        check_periods(dim_df, day_df, "stop_id", day)
    return out


def test_every_built_day_equals_its_snapshot(spark):
    days, rows = _generated(42)
    before = _assert_every_day(spark, days, rows)
    assert len(before) > 4  # the seed gives changes, not one period per ID
    replaced_day = days[2]
    _, other = _generated(43)
    replaced = [r for r in rows if r[0] != replaced_day] + [
        (day, i, c) for day, i, c in other if day == replaced_day
    ]
    after = _assert_every_day(spark, days, replaced)
    for day in days:
        if day != replaced_day:
            assert valid_on(after, day) == valid_on(before, day)


def _good(spark):
    rows = [(d(19), "100", {"stop_name": "A"}), (d(20), "100", {"stop_name": "B"})]
    return periods(snaps(spark, rows), "stop_id", "dim_stop"), rows


def test_check_periods_passes(spark):
    dim_df, rows = _good(spark)
    check_periods(dim_df, snaps(spark, [rows[0]]), "stop_id", d(19))
    check_periods(dim_df, snaps(spark, [rows[1]]), "stop_id", d(20))


def test_check_periods_catches(spark):
    from pyspark.sql import functions as F

    dim_df, rows = _good(spark)
    day19 = snaps(spark, [rows[0]])
    overlap = dim_df.unionByName(
        dim_df.filter(F.col("is_current")).withColumn("valid_from", F.lit(d(18)))
    )
    with pytest.raises(GoldBuildError, match="overlap"):
        check_periods(overlap, day19, "stop_id", d(19))
    null_from = dim_df.unionByName(
        dim_df.filter(F.col("is_current")).withColumn("valid_from", F.lit(None).cast("date"))
    )
    with pytest.raises(GoldBuildError, match="valid_from"):
        check_periods(null_from, day19, "stop_id", d(19))
    changed = snaps(spark, [(d(19), "100", {"stop_name": "A", "city": "Acre"})])
    with pytest.raises(GoldBuildError, match="differ"):
        check_periods(dim_df, changed, "stop_id", d(19))
    extra = snaps(spark, [rows[0], (d(19), "200", {})])
    with pytest.raises(GoldBuildError, match="differ"):
        check_periods(dim_df, extra, "stop_id", d(19))


def test_dim_date(spark):
    df = dim_date(spark, _NOW)
    assert df.schema == SCHEMAS["dim_date"]
    rows = {r["date"]: r for r in df.collect()}
    assert min(rows) == date(2026, 11, 1) and max(rows) == date(2027, 12, 31)
    assert len(rows) == (date(2027, 12, 31) - date(2026, 11, 1)).days + 1
    first = rows[date(2026, 11, 1)]
    assert (first["day_of_week"], first["day_name"], first["is_weekend"]) == (0, "Sunday", False)
    assert first["month"] == 11 and first["year"] == 2026
    assert rows[date(2026, 11, 27)]["day_name"] == "Friday"
    assert rows[date(2026, 11, 27)]["is_weekend"] and rows[date(2026, 11, 28)]["is_weekend"]
    assert rows[date(2026, 11, 28)]["day_of_week"] == 6
    assert rows[date(2026, 11, 25)]["week_start"] == date(2026, 11, 22)
    eve = rows[date(2027, 4, 21)]
    assert eve["is_holiday"] is True and eve["holiday_name"] == "Passover eve"
    plain = rows[date(2027, 4, 20)]
    assert plain["is_holiday"] is False and plain["holiday_name"] is None
    later = {r["date"]: r for r in dim_date(spark, date(2028, 3, 1)).collect()}
    assert max(later) == date(2029, 12, 31)
    assert later[date(2029, 6, 1)]["is_holiday"] is None
    assert later[date(2028, 12, 31)]["is_holiday"] is not None
