"""The date join: each planned visit with the route and stop versions valid on its date.

There is no metastore, so no persistent view: planned_visits returns a DataFrame, and
register_views registers it and the tables it joins as temporary views for SQL.
"""

from datetime import date

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from transit.gold.common import GOLD, SCHEMAS
from transit.lakehouse import table_path

_FACT = "fct_planned_stop_visit"

# The dimension columns added after the fact's, in order; the stop's as (column, output name).
_ROUTE_COLUMNS = (
    "route_direction", "route_variant", "line_public_number", "operator_name", "mode",
    "origin_name", "origin_city", "destination_name", "destination_city",
)
_STOP_COLUMNS = (
    ("stop_public_code", "stop_public_code"), ("stop_name", "stop_name"),
    ("street", "street"), ("city", "stop_city"), ("platform", "platform"),
    ("floor", "floor"), ("station_id", "station_id"), ("station_name", "station_name"),
)


def _load(spark, root: str, table: str) -> DataFrame:
    return spark.read.format("delta").load(table_path(root, GOLD, table))


def _valid_on(prefix: str, day: F.Column) -> F.Column:
    return (F.col(f"{prefix}.valid_from") <= day) & (
        F.col(f"{prefix}.valid_to").isNull() | (F.col(f"{prefix}.valid_to") >= day)
    )


def planned_visits(
    spark, root: str, date_from: date | None = None, date_to: date | None = None
) -> DataFrame:
    """The gold fact between date_from and date_to (both inclusive; None means no bound),
    left joined to the dim_route and dim_stop rows valid on each visit's service_date."""
    fact = _load(spark, root, _FACT)
    if date_from is not None:
        fact = fact.filter(F.col("service_date") >= F.lit(date_from))
    if date_to is not None:
        fact = fact.filter(F.col("service_date") <= F.lit(date_to))
    fact = fact.alias("f")
    route = F.broadcast(_load(spark, root, "dim_route").alias("r"))
    stop = F.broadcast(_load(spark, root, "dim_stop").alias("s"))
    day = F.col("f.service_date")

    joined = fact.join(
        route, (F.col("f.route_id") == F.col("r.route_id")) & _valid_on("r", day), "left"
    ).join(
        stop, (F.col("f.stop_id") == F.col("s.stop_id")) & _valid_on("s", day), "left"
    )
    return joined.select(
        *[F.col(f"f.{f.name}") for f in SCHEMAS[_FACT]],
        *[F.col(f"r.{c}") for c in _ROUTE_COLUMNS],
        *[F.col(f"s.{c}").alias(name) for c, name in _STOP_COLUMNS],
        F.col("r.route_id").isNotNull().alias("route_matched"),
        F.col("s.stop_id").isNotNull().alias("stop_matched"),
    )


def register_views(spark, root: str) -> None:
    """Temporary views of the fact, the three dimensions, and planned_visits (all dates)."""
    for table in (_FACT, "dim_route", "dim_stop", "dim_date"):
        _load(spark, root, table).createOrReplaceTempView(table)
    planned_visits(spark, root).createOrReplaceTempView("planned_visits")
