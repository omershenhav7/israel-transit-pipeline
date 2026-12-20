"""The quality gate: judge one staged day before anything is published."""

from datetime import date, datetime

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from transit.gold.common import (
    GOLD, REQUIRED, SCHEMAS, STAGING, GoldBuildError, read_day, table_exists, write_day,
)
from transit.gold.row_count import count_check
from transit.lakehouse import table_path

_FACT = "fct_planned_stop_visit"
# In the spec's table order: failed_checks lists them in this order.
CHECKS = ("not_empty", "unique_visits", "unique_dims", "required_values", "unmatched")
KEPT_REASONS = ("route_missing", "operator_missing", "stop_missing")
DROPPED_REASONS = ("trip_missing", "calendar_missing")


def unmatched_visits(fact: DataFrame, snap_route: DataFrame, snap_stop: DataFrame) -> DataFrame:
    """Kept unmatched visits: `reason`, `missing_id`, `visits`, one reason per visit.

    The reason is the first of route_missing, operator_missing, stop_missing. The snapshots
    are reduced to one row per ID first, so a duplicate ID (unique_dims' business) can't
    multiply visits. A route counts as having an operator if any of its rows names one.
    """
    routes = snap_route.groupBy("route_id").agg(
        F.max(F.col("operator_name").isNotNull()).alias("_has_operator"),
    ).withColumn("_route_found", F.lit(True))
    stops = snap_stop.select("stop_id").distinct().withColumn("_stop_found", F.lit(True))
    joined = (
        fact.select("route_id", "operator_id", "stop_id")
        .join(F.broadcast(routes), "route_id", "left")
        .join(F.broadcast(stops), "stop_id", "left")
    )
    reason = (
        F.when(F.col("_route_found").isNull(), F.lit("route_missing"))
        .when(~F.col("_has_operator"), F.lit("operator_missing"))
        .when(F.col("_stop_found").isNull(), F.lit("stop_missing"))
    )
    missing_id = (
        F.when(F.col("_route_found").isNull(), F.col("route_id"))
        .when(~F.col("_has_operator"), F.col("operator_id"))
        .otherwise(F.col("stop_id"))
    )
    return (
        joined.select(reason.alias("reason"), missing_id.alias("missing_id"))
        .filter(F.col("reason").isNotNull())
        .groupBy("reason", "missing_id")
        .agg(F.count(F.lit(1)).cast("long").alias("visits"))
    )


def _has_duplicates(df: DataFrame, *keys: str) -> bool:
    return not df.groupBy(*keys).count().filter(F.col("count") > 1).isEmpty()


def _history(spark, root: str, day: date) -> list[tuple[date, int]]:
    """(service_date, visits) of gold gate_result, dates before D, one per date."""
    if not table_exists(spark, root, GOLD, "gate_result"):
        return []
    rows = (
        spark.read.format("delta").load(table_path(root, GOLD, "gate_result"))
        .filter((F.col("service_date") < F.lit(day)) & F.col("visits").isNotNull())
        .groupBy("service_date").agg(F.max("visits").alias("visits"))
        .collect()
    )
    return [(r["service_date"], int(r["visits"])) for r in rows]


def run_gate(spark, root: str, day: date, now: datetime) -> dict:
    """Spec step 3. Writes staging gate_unmatched and gate_result, then raises GoldBuildError
    if any check failed. Returns the gate_result row as a dict otherwise.
    """
    def staged(table: str) -> DataFrame:
        return read_day(spark, root, STAGING, table, day, required=False)

    fact = staged(_FACT).persist()
    try:
        snap_route, snap_stop = staged("snapshot_route"), staged("snapshot_stop")
        dropped = staged("dropped_stop_times").select("reason", "missing_id", "visits")

        visits = fact.count()
        trips = fact.select("trip_id").distinct().count()
        routes, stops = snap_route.count(), snap_stop.count()
        trips_without_start = (
            fact.filter(F.col("trip_start_time").isNull()).select("trip_id").distinct().count()
        )

        d = F.lit(day)
        broken = F.lit(False)
        for column in REQUIRED:
            broken = broken | F.col(column).isNull()
        broken = (
            broken
            | ~F.coalesce(F.col("service_date") == d, F.lit(False))
            | ~F.coalesce(F.col("feed_date") == d, F.lit(False))
        )

        kept = unmatched_visits(fact, snap_route, snap_stop).collect()
        dropped_rows = dropped.collect()
        unmatched = [(r["reason"], r["missing_id"], int(r["visits"])) for r in kept]
        unmatched += [(r["reason"], r["missing_id"], int(r["visits"])) for r in dropped_rows]

        failed = {
            "not_empty": visits == 0 or routes == 0 or stops == 0,
            "unique_visits": _has_duplicates(fact, "trip_id", "stop_sequence"),
            "unique_dims": (
                _has_duplicates(snap_route, "route_id") or _has_duplicates(snap_stop, "stop_id")
            ),
            "required_values": not fact.filter(broken).isEmpty(),
        }
    finally:
        fact.unpersist()

    counts = {
        reason: sum(n for r, _, n in unmatched if r == reason)
        for reason in KEPT_REASONS + DROPPED_REASONS
    }
    bad = sum(counts.values())
    total = visits + sum(counts[r] for r in DROPPED_REASONS)
    failed["unmatched"] = bad * 1000 > total  # exactly 0.1% passes
    failed_checks = [name for name in CHECKS if failed[name]]

    flag = count_check(visits, day, _history(spark, root, day))
    result = {
        "service_date": day,
        "status": "failed" if failed_checks else "passed",
        "failed_checks": ",".join(failed_checks) or None,
        "visits": visits, "trips": trips, "routes": routes, "stops": stops,
        **counts,
        "unmatched_share": bad / total if total else 0.0,
        "trips_without_start": trips_without_start,
        "count_check": flag.status,
        "baseline_visits": flag.baseline_visits,
        "baseline_days": flag.baseline_days,
        "_loaded_at": now,
    }
    result = {f.name: result[f.name] for f in SCHEMAS["gate_result"]}

    unmatched_df = spark.createDataFrame(
        [(day, reason, missing_id, n, now) for reason, missing_id, n in unmatched],
        SCHEMAS["gate_unmatched"],
    )
    write_day(spark, unmatched_df, root, STAGING, "gate_unmatched", day)
    write_day(
        spark, spark.createDataFrame([tuple(result.values())], SCHEMAS["gate_result"]),
        root, STAGING, "gate_result", day,
    )

    if failed_checks:
        raise GoldBuildError(
            f"gold gate failed for {day.isoformat()}: {', '.join(failed_checks)}"
            f" (visits {visits}, routes {routes}, stops {stops},"
            f" unmatched {bad} of {total}: {result['unmatched_share']:.4%},"
            f" {', '.join(f'{r} {n}' for r, n in counts.items())})"
        )
    return result
