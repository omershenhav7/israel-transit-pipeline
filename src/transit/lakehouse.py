"""Lakehouse helpers shared by the bronze, silver and gold layers. Imports no pyspark, so the DAG can use it."""

from datetime import date, timedelta

RETENTION_DAYS = 7

# The bronze tables each silver job reads, its own table first.
SOURCES: dict[str, tuple[str, ...]] = {
    "routes": ("routes",),
    "trips": ("trips", "routes"),
    "stop_times": ("stop_times", "trips", "routes"),
    "stops": ("stops", "stop_times", "trips", "routes"),
    "operators": ("agency", "routes"),
    "calendar": ("calendar", "trips", "routes"),
}

# Each gold step and the task IDs it waits for in gtfs_build (besides feed_date).
GOLD_STEPS: dict[str, tuple[str, ...]] = {
    "stage_dims": ("silver_routes", "silver_operators", "silver_stops"),
    "stage_fact": ("gold_stage_dims", "silver_stop_times", "silver_trips", "silver_calendar"),
    "gate": ("gold_stage_fact",),
    "publish_dims": ("gold_gate",),
    "publish_fact": ("gold_publish_dims",),
}


def table_path(root: str, layer: str, table: str) -> str:
    """The Delta table location for a layer's table under the lakehouse root."""
    return f"{root}/{layer}/{table}"


def cleanup(
    spark, table_path: str, today: date, keep_date: date, date_column: str = "feed_date"
) -> list[date]:
    """Delete partitions older than the retention window, then VACUUM.

    Removes date_column < today - RETENTION_DAYS, except keep_date (the day
    just loaded). Returns the deleted dates, oldest first.
    """
    from delta.tables import DeltaTable

    cutoff = (today - timedelta(days=RETENTION_DAYS)).isoformat()
    condition = f"{date_column} < '{cutoff}' AND {date_column} != '{keep_date.isoformat()}'"
    table = DeltaTable.forPath(spark, table_path)
    rows = table.toDF().filter(condition).select(date_column).distinct().collect()
    deleted = sorted(r[date_column] for r in rows)
    if deleted:
        table.delete(condition)
    table.vacuum()
    return deleted
