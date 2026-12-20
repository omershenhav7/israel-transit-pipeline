"""Silver and gold row builders shared by the gold tests.

Builders return dicts with valid defaults that refer to each other: route R1 of operator 5,
trip T1 of service S1, stop 100, and a calendar running on Wednesdays from DAY for 30 days.
"""

import json
from datetime import date, datetime, timedelta

from pyspark.sql.types import (
    BooleanType, DateType, DoubleType, IntegerType, StringType, StructField, StructType,
    TimestampType,
)

from transit.bronze import TABLES
from transit.gold.common import DATE_COLUMN
from transit.lakehouse import table_path

DAY = date(2026, 11, 25)  # a Wednesday
NOW = datetime(2026, 11, 25, 6)

_S, _I, _DBL, _B, _D = (
    StringType(), IntegerType(), DoubleType(), BooleanType(), DateType(),
)


def _schema(*fields) -> StructType:
    stamp = (("feed_date", _D), ("_loaded_at", TimestampType()))
    return StructType([StructField(n, k, True) for n, k in (*fields, *stamp)])


_DAYS = ("sunday", "monday", "tuesday", "wednesday", "thursday", "friday", "saturday")

SILVER_SCHEMAS: dict[str, StructType] = {
    "routes": _schema(
        ("route_id", _S), ("operator_id", _S), ("line_public_number", _S), ("line_id", _S),
        ("route_direction", _S), ("route_variant", _S), ("origin_name", _S),
        ("origin_city", _S), ("destination_name", _S), ("destination_city", _S),
        ("route_color", _S),
    ),
    "trips": _schema(
        ("trip_id", _S), ("route_id", _S), ("service_id", _S), ("trip_headsign", _S),
        ("direction_id", _I), ("shape_id", _S), ("wheelchair_accessible", _I),
    ),
    "stop_times": _schema(
        ("trip_id", _S), ("stop_sequence", _I), ("stop_id", _S), ("arrival_seconds", _I),
        ("departure_seconds", _I), ("boarding_allowed", _B), ("alighting_allowed", _B),
        ("dist_from_trip_start_m", _I),
    ),
    "stops": _schema(
        ("stop_id", _S), ("stop_public_code", _S), ("stop_name", _S), ("street", _S),
        ("city", _S), ("platform", _S), ("floor", _S), ("lat", _DBL), ("lon", _DBL),
        ("location_type", _I), ("station_id", _S),
    ),
    "operators": _schema(
        ("operator_id", _S), ("operator_name", _S), ("operator_url", _S),
        ("operator_phone", _S),
    ),
    "calendar": _schema(
        ("service_id", _S), *[(d, _B) for d in _DAYS], ("start_date", _D), ("end_date", _D),
    ),
    "_rejects": StructType([
        StructField("table", _S, True), StructField("reason", _S, True),
        StructField("row", _S, True), StructField("feed_date", _D, True),
        StructField("_loaded_at", TimestampType(), True),
    ]),
}


def s_route(**kw) -> dict:
    return {
        "route_id": "R1", "operator_id": "5", "line_public_number": "10", "line_id": "100",
        "route_direction": "1", "route_variant": "a", "origin_name": "Origin",
        "origin_city": "Haifa", "destination_name": "Destination", "destination_city": "Acre",
        "route_color": None, **kw,
    }


def s_operator(**kw) -> dict:
    return {
        "operator_id": "5", "operator_name": "Operator Five", "operator_url": None,
        "operator_phone": None, **kw,
    }


def s_stop(**kw) -> dict:
    return {
        "stop_id": "100", "stop_public_code": "10001", "stop_name": "Main St", "street": "Main",
        "city": "Haifa", "platform": None, "floor": None, "lat": 32.8, "lon": 35.0,
        "location_type": 0, "station_id": None, **kw,
    }


def s_trip(**kw) -> dict:
    return {
        "trip_id": "T1", "route_id": "R1", "service_id": "S1", "trip_headsign": "Acre",
        "direction_id": 0, "shape_id": None, "wheelchair_accessible": 0, **kw,
    }


def s_stop_time(**kw) -> dict:
    return {
        "trip_id": "T1", "stop_sequence": 1, "stop_id": "100", "arrival_seconds": 28800,
        "departure_seconds": 28800, "boarding_allowed": True, "alighting_allowed": True,
        "dist_from_trip_start_m": 0, **kw,
    }


def s_calendar(**kw) -> dict:
    return {
        "service_id": "S1", **{d: d == "wednesday" for d in _DAYS},
        "start_date": date(2026, 11, 25), "end_date": date(2026, 12, 25), **kw,
    }


def s_reject(trip_id: str = "T1", stop_sequence: str = "1") -> dict:
    """A stop_times reject; its row is the bronze row as JSON, as silver writes it."""
    bronze = {c: "" for c in TABLES["stop_times"]}
    bronze.update(
        trip_id=trip_id, arrival_time="08:00:00", departure_time="08:00:00", stop_id="100",
        stop_sequence=stop_sequence,
    )
    return {
        "table": "stop_times", "reason": "bad_stop_sequence", "row": json.dumps(bronze),
    }


def silver_df(spark, table: str, rows: list[dict], day: date = DAY):
    """Rows of builder dicts as a DataFrame with silver's schema; stamps feed_date, _loaded_at."""
    schema = SILVER_SCHEMAS[table]
    data = [
        tuple({**r, "feed_date": day, "_loaded_at": NOW}[f.name] for f in schema) for r in rows
    ]
    return spark.createDataFrame(data, schema)


def put_silver(spark, root: str, table: str, rows: list[dict], day: date = DAY) -> None:
    """Replace the day's partition of a silver table with the rows."""
    (
        silver_df(spark, table, rows, day).write.format("delta").mode("overwrite")
        .partitionBy("feed_date").option("replaceWhere", f"feed_date = '{day.isoformat()}'")
        .save(table_path(root, "silver", table))
    )


def put_day(spark, root: str, day: date = DAY, **overrides) -> None:
    """All six silver tables and an empty _rejects for the day, from the defaults.

    The default calendar runs on the day's weekday for 30 days from it. `overrides` maps a
    table name (or `rejects`) to its rows.
    """
    weekday = _DAYS[(day.weekday() + 1) % 7]
    calendar = s_calendar(
        **{d: d == weekday for d in _DAYS},
        start_date=day, end_date=day + timedelta(days=30),
    )
    tables = {
        "routes": [s_route()], "trips": [s_trip()], "stop_times": [s_stop_time()],
        "stops": [s_stop()], "operators": [s_operator()], "calendar": [calendar],
        "_rejects": [],
    }
    for name, rows in overrides.items():
        tables["_rejects" if name == "rejects" else name] = rows
    for name, rows in tables.items():
        put_silver(spark, root, name, rows, day)


def rows_of(
    spark, root: str, layer: str, table: str, day: date | None = None,
    drop: tuple[str, ...] = ("_loaded_at",),
) -> list[dict]:
    """The table's rows (one day's if given) as sorted dicts without `drop`; [] if no table."""
    from delta.tables import DeltaTable

    path = table_path(root, layer, table)
    if not DeltaTable.isDeltaTable(spark, path):
        return []
    df = spark.read.format("delta").load(path)
    if day is not None:
        column = DATE_COLUMN.get(table, "feed_date")
        df = df.filter(df[column] == day)
    rows = [{k: v for k, v in r.asDict().items() if k not in drop} for r in df.collect()]
    return sorted(rows, key=lambda r: repr(sorted((k, str(v)) for k, v in r.items())))


def run_day(spark, root: str, day: date = DAY, today: date | None = None) -> None:
    """The five gold steps for a day whose silver is already in place. `today` defaults to day."""
    from transit.gold.fact import stage_fact
    from transit.gold.gate import run_gate
    from transit.gold.publish import publish_dims, publish_fact
    from transit.gold.snapshots import stage_dims

    today = today or day
    stage_dims(spark, root, day, NOW)
    stage_fact(spark, root, day, NOW)
    run_gate(spark, root, day, NOW)
    publish_dims(spark, root, day, today)
    publish_fact(spark, root, day, today)
