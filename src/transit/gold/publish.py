"""Steps publish_dims and publish_fact: copy a gated day from staging into gold.

Every write goes through common.write_day, common.write_table and common.delete_day, looked
up on the module when called, so a test can record or break them.
"""

from datetime import date

from pyspark.sql import DataFrame

from transit.gold import common
from transit.gold.common import DATE_COLUMN, GOLD, STAGING, GoldBuildError, read_day, table_exists
from transit.gold.dims import check_periods, dim_date, periods
from transit.lakehouse import cleanup, table_path

_FACT = "fct_planned_stop_visit"
_STAGED = (
    "snapshot_route", "snapshot_stop", _FACT, "dropped_stop_times", "gate_unmatched",
    "gate_result",
)
_GOLD_TABLES = (
    _FACT, "snapshot_route", "snapshot_stop", "dim_route", "dim_stop", "dim_date",
    "gate_unmatched", "gate_result",
)
# (dimension, its snapshot, the key)
_DIMS = (("dim_route", "snapshot_route", "route_id"), ("dim_stop", "snapshot_stop", "stop_id"))


def require_pass(spark, root: str, day: date) -> None:
    """GoldBuildError unless staging gate_result has exactly one row for D, status passed."""
    rows = (
        read_day(spark, root, STAGING, "gate_result", day, required=False)
        .select("status").collect()
    )
    statuses = [r["status"] for r in rows]
    if statuses != ["passed"]:
        found = ", ".join(str(s) for s in statuses) or "no row"
        raise GoldBuildError(
            f"no staged pass for {day.isoformat()} (staging gate_result: {found}); "
            "run the whole day again"
        )


def _copy(spark, root: str, table: str, day: date, required: bool = True) -> int:
    """Replace D's gold partition of a table with D's staged rows, as they are."""
    staged = read_day(spark, root, STAGING, table, day, required=required)
    return common.write_day(spark, staged, root, GOLD, table, day)


def publish_dims(spark, root: str, day: date, today: date) -> dict[str, int]:
    """Spec step 4. Returns {"dim_route": rows, "dim_stop": rows}."""
    require_pass(spark, root, day)
    common.delete_day(spark, root, GOLD, "gate_result", day)
    for _, snapshot, _ in _DIMS:
        _copy(spark, root, snapshot, day)

    built: dict[str, DataFrame] = {}
    try:
        for dim, snapshot, key in _DIMS:
            snapshots = spark.read.format("delta").load(table_path(root, GOLD, snapshot))
            built[dim] = periods(snapshots, key, dim).persist()
        for dim, snapshot, key in _DIMS:
            day_snapshot = read_day(spark, root, GOLD, snapshot, day)
            check_periods(built[dim], day_snapshot, key, day)
        counts = {dim: common.write_table(spark, built[dim], root, dim) for dim, _, _ in _DIMS}
    finally:
        for df in built.values():
            df.unpersist()
    common.write_table(spark, dim_date(spark, today), root, "dim_date")
    return counts


def publish_fact(spark, root: str, day: date, today: date) -> int:
    """Spec step 5. Returns the visits copied to gold."""
    require_pass(spark, root, day)
    visits = _copy(spark, root, _FACT, day)
    _copy(spark, root, "gate_unmatched", day, required=False)
    _copy(spark, root, "gate_result", day)  # the marker, last

    for table in _STAGED:
        if table_exists(spark, root, STAGING, table):
            cleanup(
                spark, table_path(root, STAGING, table), today, day,
                date_column=DATE_COLUMN[table],
            )
    _vacuum_gold(spark, root)
    return visits


def _vacuum_gold(spark, root: str) -> None:
    """VACUUM the gold tables that exist, with Delta's default retention. Deletes no rows."""
    from delta.tables import DeltaTable

    for table in _GOLD_TABLES:
        if table_exists(spark, root, GOLD, table):
            DeltaTable.forPath(spark, table_path(root, GOLD, table)).vacuum()
