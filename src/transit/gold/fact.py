"""The planned stop visit rules: which stop times run on D, their times, and trip ends."""

from datetime import date, datetime, time
from zoneinfo import ZoneInfo

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from transit.gold.common import (
    SCHEMAS, STAGING, delete_day, read_day, table_exists, write_day,
)
from transit.lakehouse import table_path
from transit.silver import REJECTS

_ZONE = ZoneInfo("Asia/Jerusalem")
_DAYS = ("sunday", "monday", "tuesday", "wednesday", "thursday", "friday", "saturday")
_FACT = "fct_planned_stop_visit"
_SILVER = "silver"


def service_instant(seconds: Column, day: date) -> Column:
    """GTFS time: noon on D in Asia/Jerusalem, minus 12 hours, plus `seconds`, as an instant."""
    base = int(datetime.combine(day, time(12), _ZONE).timestamp()) - 43200
    return F.timestamp_seconds(F.lit(base) + seconds)


def runs_on(day: date) -> Column:
    """True for a silver calendar row whose service runs on D: weekday flag on, D in its dates."""
    flag = _DAYS[(day.weekday() + 1) % 7]  # Python's Monday is 0; _DAYS starts on Sunday
    d = F.lit(day)
    rule = F.col(flag) & (F.col("start_date") <= d) & (F.col("end_date") >= d)
    return F.coalesce(rule, F.lit(False))


def split_stop_times(
    stop_times: DataFrame, trips: DataFrame, calendar: DataFrame, day: date
) -> tuple[DataFrame, DataFrame]:
    """(running, dropped).

    running: the stop times of trips that run on D, with the trip's route_id and headsign.
    dropped: stop times whose trip isn't in trips (trip_missing, by trip_id), or whose trip's
    service isn't in calendar (calendar_missing, by service_id), counted as visits.
    Trips with a calendar row that doesn't run on D are in neither.
    """
    trip_cols = trips.select(
        "trip_id", "route_id", "service_id", "trip_headsign", F.lit(True).alias("_has_trip")
    )
    services = calendar.select(
        "service_id", runs_on(day).alias("_runs"), F.lit(True).alias("_has_calendar")
    )
    joined = (
        stop_times.join(F.broadcast(trip_cols), "trip_id", "left")
        .join(F.broadcast(services), "service_id", "left")
    )
    reason = (
        F.when(F.col("_has_trip").isNull(), F.lit("trip_missing"))
        .when(F.col("_has_calendar").isNull(), F.lit("calendar_missing"))
    )
    missing_id = F.when(F.col("_has_trip").isNull(), F.col("trip_id")).otherwise(
        F.col("service_id")
    )
    dropped = (
        joined.select(reason.alias("reason"), missing_id.alias("missing_id"))
        .filter(F.col("reason").isNotNull())
        .groupBy("reason", "missing_id")
        .agg(F.count(F.lit(1)).cast("long").alias("visits"))
    )
    running = joined.filter(F.col("_runs")).select(
        *stop_times.columns, "route_id", "trip_headsign"
    )
    return running, dropped


def trip_ends(stop_times: DataFrame, rejects: DataFrame) -> DataFrame:
    """Per trip with a kept stop time: first_sequence, last_sequence, ends_known, start_seconds.

    The ends are judged on every sequence the feed gave the trip: kept rows plus silver's
    stop_times rejects. A reject whose sequence can't be read makes the ends unknown.
    """
    kept = stop_times.groupBy("trip_id").agg(
        F.min("stop_sequence").alias("_kept_first"),
        F.max("stop_sequence").alias("_kept_last"),
        # The lowest kept sequence and its departure, deterministically.
        F.min(F.struct("stop_sequence", "departure_seconds")).alias("_first_row"),
    )
    raw = F.trim(F.get_json_object(F.col("row"), "$.stop_sequence"))
    sequence = F.when(raw.rlike(r"^\d+$"), raw.try_cast("int"))
    rejected = (
        rejects.filter(F.col("table") == "stop_times")
        .select(
            F.trim(F.get_json_object(F.col("row"), "$.trip_id")).alias("trip_id"),
            sequence.alias("_seq"),
        )
        .groupBy("trip_id")
        .agg(
            F.min("_seq").alias("_rej_first"),
            F.max("_seq").alias("_rej_last"),
            F.bool_and(F.col("_seq").isNotNull()).alias("_rej_readable"),
        )
    )
    ends = kept.join(rejected, "trip_id", "left").select(
        "trip_id",
        F.least("_kept_first", "_rej_first").alias("first_sequence"),  # least skips nulls
        F.greatest("_kept_last", "_rej_last").alias("last_sequence"),
        F.coalesce(F.col("_rej_readable"), F.lit(True)).alias("ends_known"),
        "_first_row",
    )
    start = F.when(
        F.col("ends_known") & (F.col("_first_row.stop_sequence") == F.col("first_sequence")),
        F.col("_first_row.departure_seconds"),
    )
    return ends.select(
        "trip_id", "first_sequence", "last_sequence", "ends_known", start.alias("start_seconds")
    )


def build_fact(
    running: DataFrame, ends: DataFrame, snap_route: DataFrame, snap_stop: DataFrame,
    day: date, staged_at: datetime,
) -> DataFrame:
    """D's planned stop visits, with the fact's columns. Unmatched routes and stops stay."""
    routes = snap_route.select("route_id", "line_id", "operator_id")
    stops = snap_stop.select(
        "stop_id", F.col("lat").alias("stop_lat"), F.col("lon").alias("stop_lon")
    )
    joined = (
        running.drop("feed_date", "_loaded_at")
        .join(ends, "trip_id", "left")
        .join(F.broadcast(routes), "route_id", "left")
        .join(F.broadcast(stops), "stop_id", "left")
    )
    known = F.col("ends_known")
    values = {
        "service_date": F.lit(day),
        "trip_start_time": service_instant(F.col("start_seconds"), day),
        "planned_arrival": service_instant(F.col("arrival_seconds"), day),
        "planned_departure": service_instant(F.col("departure_seconds"), day),
        "is_first_stop": F.when(known, F.col("stop_sequence") == F.col("first_sequence")),
        "is_last_stop": F.when(known, F.col("stop_sequence") == F.col("last_sequence")),
        "feed_date": F.lit(day),
        "_loaded_at": F.lit(staged_at).cast("timestamp"),
    }
    return joined.select(*[
        values.get(f.name, F.col(f.name)).cast(f.dataType).alias(f.name)
        for f in SCHEMAS[_FACT]
    ])


def stage_fact(spark, root: str, day: date, now: datetime) -> dict[str, int]:
    """Spec step 2. Returns {"visits": fact rows written, "dropped": dropped stop times}.

    "dropped" is the sum of `visits` over dropped_stop_times, not that table's row count.
    Fails before writing anything if a silver table (except _rejects) or a staged snapshot
    has no rows for D.
    """
    def silver(table: str):
        return read_day(spark, root, _SILVER, table, day, date_column="feed_date")

    stop_times, trips, calendar = silver("stop_times"), silver("trips"), silver("calendar")
    snap_route = read_day(spark, root, STAGING, "snapshot_route", day)
    snap_stop = read_day(spark, root, STAGING, "snapshot_stop", day)
    if table_exists(spark, root, _SILVER, REJECTS):
        rejects = read_day(
            spark, root, _SILVER, REJECTS, day, required=False, date_column="feed_date"
        )
    else:
        rejects = spark.createDataFrame([], "table string, row string")

    delete_day(spark, root, STAGING, "gate_result", day)
    # split_stop_times uses the joined stop times twice, and trip_ends reads them again.
    stop_times = stop_times.persist()
    try:
        running, dropped = split_stop_times(stop_times, trips, calendar, day)
        ends = trip_ends(stop_times, rejects)
        unmatched = dropped.select(
            F.lit(day).alias("service_date"), "reason", "missing_id", "visits",
            F.lit(now).cast("timestamp").alias("_loaded_at"),
        )
        write_day(spark, unmatched, root, STAGING, "dropped_stop_times", day)
        dropped_count = (
            spark.read.format("delta").load(table_path(root, STAGING, "dropped_stop_times"))
            .filter(F.col("service_date") == F.lit(day))
            .agg(F.coalesce(F.sum("visits"), F.lit(0)).cast("long")).first()[0]
        )
        fact = build_fact(running, ends, snap_route, snap_stop, day, now)
        visits = write_day(spark, fact, root, STAGING, _FACT, day)
    finally:
        stop_times.unpersist()
    return {"visits": visits, "dropped": int(dropped_count)}
