"""Gold layer basics: table schemas, and reading and writing one day of a table."""

from datetime import date

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType, ByteType, DateType, DoubleType, IntegerType, LongType, ShortType,
    StringType, StructField, StructType, TimestampType,
)

from transit.lakehouse import table_path

GOLD = "gold"
STAGING = "gold_staging"


class GoldBuildError(Exception):
    """A gold build can't continue, or wrote something other than it meant to."""


def _schema(*fields: tuple[str, object]) -> StructType:
    return StructType([StructField(name, kind, True) for name, kind in fields])


_S, _D, _TS, _B = StringType(), DateType(), TimestampType(), BooleanType()
_DBL, _I, _L = DoubleType(), IntegerType(), LongType()

_ROUTE = (
    ("route_id", _S), ("route_direction", _S), ("route_variant", _S), ("line_id", _S),
    ("line_public_number", _S), ("operator_id", _S), ("operator_name", _S), ("mode", _S),
    ("origin_name", _S), ("origin_city", _S), ("destination_name", _S),
    ("destination_city", _S),
)
_STOP = (
    ("stop_id", _S), ("stop_public_code", _S), ("stop_name", _S), ("street", _S),
    ("city", _S), ("lat", _DBL), ("lon", _DBL), ("station_id", _S), ("station_name", _S),
    ("platform", _S), ("floor", _S),
)
_STAMP = (("feed_date", _D), ("_loaded_at", _TS))
_PERIOD = (("valid_from", _D), ("valid_to", _D), ("is_current", _B))
_UNMATCHED = (
    ("service_date", _D), ("reason", _S), ("missing_id", _S), ("visits", _L),
    ("_loaded_at", _TS),
)

# All fields are nullable: Delta stores no keys, and the gate checks for nulls.
SCHEMAS: dict[str, StructType] = {
    "fct_planned_stop_visit": _schema(
        ("service_date", _D), ("trip_id", _S), ("stop_sequence", _I), ("route_id", _S),
        ("stop_id", _S), ("line_id", _S), ("operator_id", _S), ("stop_lat", _DBL),
        ("stop_lon", _DBL), ("trip_headsign", _S), ("trip_start_time", _TS),
        ("planned_arrival", _TS), ("planned_departure", _TS), ("boarding_allowed", _B),
        ("alighting_allowed", _B), ("dist_from_trip_start_m", _I), ("is_first_stop", _B),
        ("is_last_stop", _B), ("feed_date", _D), ("_loaded_at", _TS),
    ),
    "snapshot_route": _schema(*_ROUTE, *_STAMP),
    "snapshot_stop": _schema(*_STOP, *_STAMP),
    "dim_route": _schema(*_ROUTE, *_PERIOD),
    "dim_stop": _schema(*_STOP, *_PERIOD),
    "dim_date": _schema(
        ("date", _D), ("day_of_week", ByteType()), ("day_name", _S), ("is_weekend", _B),
        ("is_holiday", _B), ("holiday_name", _S), ("week_start", _D), ("month", ByteType()),
        ("year", ShortType()),
    ),
    "dropped_stop_times": _schema(*_UNMATCHED),
    "gate_unmatched": _schema(*_UNMATCHED),
    "gate_result": _schema(
        ("service_date", _D), ("status", _S), ("failed_checks", _S), ("visits", _L),
        ("trips", _L), ("routes", _L), ("stops", _L), ("stop_missing", _L),
        ("route_missing", _L), ("operator_missing", _L), ("trip_missing", _L),
        ("calendar_missing", _L), ("unmatched_share", _DBL), ("trips_without_start", _L),
        ("count_check", _S), ("baseline_visits", _DBL), ("baseline_days", _I),
        ("_loaded_at", _TS),
    ),
}

# The partition column of each partitioned table. The dimensions aren't partitioned.
DATE_COLUMN: dict[str, str] = {
    "fct_planned_stop_visit": "service_date",
    "snapshot_route": "feed_date",
    "snapshot_stop": "feed_date",
    "dropped_stop_times": "service_date",
    "gate_unmatched": "service_date",
    "gate_result": "service_date",
}

# The fact's not-null columns.
REQUIRED: tuple[str, ...] = (
    "service_date", "trip_id", "stop_sequence", "route_id", "stop_id",
    "planned_arrival", "planned_departure", "feed_date", "_loaded_at",
)

_FACT = "fct_planned_stop_visit"


def table_exists(spark, root: str, layer: str, table: str) -> bool:
    from delta.tables import DeltaTable

    return DeltaTable.isDeltaTable(spark, table_path(root, layer, table))


def read_day(
    spark, root: str, layer: str, table: str, day: date, required: bool = True,
    date_column: str | None = None,
) -> DataFrame:
    """One day's partition of a table. Silver callers pass date_column="feed_date".

    When required, a missing table or a day with no rows raises GoldBuildError. When not
    required and the table doesn't exist, returns an empty frame with the table's schema.
    """
    column = date_column or DATE_COLUMN[table]
    iso = day.isoformat()
    path = table_path(root, layer, table)
    if not table_exists(spark, root, layer, table):
        if required:
            raise GoldBuildError(f"{layer} {table} does not exist at {path}, needed for {iso}")
        return spark.createDataFrame([], SCHEMAS[table])
    df = spark.read.format("delta").load(path).filter(F.col(column) == F.lit(day))
    if required and df.isEmpty():
        raise GoldBuildError(f"{layer} {table} has no rows for {iso}")
    return df


def _count_day(spark, path: str, column: str, day: date) -> int:
    df = spark.read.format("delta").load(path)
    return df.filter(F.col(column) == F.lit(day)).count()


def write_day(spark, df: DataFrame, root: str, layer: str, table: str, day: date) -> int:
    """Replace one day's partition with df's rows, and check the rows written. Returns them."""
    column = DATE_COLUMN[table]
    path = table_path(root, layer, table)
    rows = df.select(*[f.name for f in SCHEMAS[table]])
    if table == _FACT:
        rows = rows.sortWithinPartitions("route_id", "trip_id", "stop_sequence")
    else:
        rows = rows.coalesce(1)
    rows = rows.persist()
    try:
        expected = rows.count()
        (
            rows.write.format("delta")
            .mode("overwrite")
            .partitionBy(column)
            .option("replaceWhere", f"{column} = '{day.isoformat()}'")
            .save(path)
        )
        written = _count_day(spark, path, column, day)
        if written != expected:
            raise GoldBuildError(
                f"{layer} {table}: wrote {written} rows for {day.isoformat()} but meant {expected}"
            )
    finally:
        rows.unpersist()
    return expected


def write_table(spark, df: DataFrame, root: str, table: str) -> int:
    """Replace an unpartitioned gold table with df's rows, as one file. Returns the rows."""
    path = table_path(root, GOLD, table)
    rows = df.select(*[f.name for f in SCHEMAS[table]]).coalesce(1).persist()
    try:
        expected = rows.count()
        rows.write.format("delta").mode("overwrite").save(path)
        written = spark.read.format("delta").load(path).count()
        if written != expected:
            raise GoldBuildError(f"gold {table}: wrote {written} rows but meant {expected}")
    finally:
        rows.unpersist()
    return expected


def delete_day(spark, root: str, layer: str, table: str, day: date) -> None:
    """Delete one day's partition. Does nothing if the table doesn't exist."""
    from delta.tables import DeltaTable

    if not table_exists(spark, root, layer, table):
        return
    column = DATE_COLUMN[table]
    path = table_path(root, layer, table)
    DeltaTable.forPath(spark, path).delete(f"{column} = '{day.isoformat()}'")
