"""Step stage_dims: D's route and stop snapshots, from silver, into staging."""

from datetime import date, datetime

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from transit.gold.common import STAGING, delete_day, read_day, write_day

_SILVER = "silver"


def snapshot_route(
    routes: DataFrame, operators: DataFrame, day: date, staged_at: datetime
) -> DataFrame:
    """D's routes with the operator's name (null if the operator is missing) and mode bus."""
    names = operators.select("operator_id", "operator_name")
    return routes.join(names, "operator_id", "left").select(
        "route_id", "route_direction", "route_variant", "line_id", "line_public_number",
        "operator_id", "operator_name", F.lit("bus").alias("mode"),
        "origin_name", "origin_city", "destination_name", "destination_city",
        F.lit(day).alias("feed_date"), F.lit(staged_at).cast("timestamp").alias("_loaded_at"),
    )


def snapshot_stop(stops: DataFrame, day: date, staged_at: datetime) -> DataFrame:
    """D's stops and stations with the name of their station, null if there is none.

    Stations are rows because some trips stop at the station itself. A station is in its own
    station, so grouping by station_id covers those visits too.
    """
    is_station = F.col("location_type") == 1
    stations = stops.filter(is_station).select(
        F.col("stop_id").alias("station_id"), F.col("stop_name").alias("station_name")
    )
    return (
        stops.withColumn(
            "station_id", F.when(is_station, F.col("stop_id")).otherwise(F.col("station_id"))
        )
        .join(stations, "station_id", "left")
        .select(
            "stop_id", "stop_public_code", "stop_name", "street", "city", "lat", "lon",
            "station_id", "station_name", "platform", "floor",
            F.lit(day).alias("feed_date"), F.lit(staged_at).cast("timestamp").alias("_loaded_at"),
        )
    )


def stage_dims(spark, root: str, day: date, now: datetime) -> dict[str, int]:
    """Spec step 1. Fails before writing anything if a silver input has no rows for D."""
    def silver(table: str) -> DataFrame:
        return read_day(spark, root, _SILVER, table, day, date_column="feed_date")

    routes, operators, stops = silver("routes"), silver("operators"), silver("stops")
    delete_day(spark, root, STAGING, "gate_result", day)
    return {
        "routes": write_day(
            spark, snapshot_route(routes, operators, day, now), root, STAGING,
            "snapshot_route", day,
        ),
        "stops": write_day(
            spark, snapshot_stop(stops, day, now), root, STAGING, "snapshot_stop", day
        ),
    }
