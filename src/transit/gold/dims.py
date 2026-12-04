"""SCD2 dimension periods from daily snapshots, their checks, and dim_date."""

from datetime import date, timedelta

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql.types import DateType, IntegerType, StructField, StructType

from transit.gold.common import SCHEMAS, GoldBuildError
from transit.holidays import holidays, is_holiday

_PERIOD = ("valid_from", "valid_to", "is_current")
_DIM_DATE_FROM = date(2026, 11, 1)
_DAY_NAMES = ("Sunday", "Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday")


def _content(dim: str) -> list[str]:
    """The dimension's columns before the period ones: the key and the tracked columns."""
    return [f.name for f in SCHEMAS[dim] if f.name not in _PERIOD]


def periods(snapshots: DataFrame, key: str, dim: str) -> DataFrame:
    """The SCD2 rows of `dim` built from all snapshot days, with SCHEMAS[dim]'s columns.

    Built days are numbered 1..N by date. Per ID, a row starts a new period when there is no
    previous row, when the previous row is not on the previous built day, or when its tracked
    columns differ from the previous row's (null equal to null). A period reaching day N is
    current, with a null valid_to.
    """
    spark = snapshots.sparkSession
    names = [f.name for f in SCHEMAS[dim]]
    days = sorted(r[0] for r in snapshots.select("feed_date").distinct().collect())
    if not days:
        return spark.createDataFrame([], SCHEMAS[dim])
    numbers = spark.createDataFrame(
        list(zip(days, range(1, len(days) + 1))),
        StructType([StructField("feed_date", DateType()), StructField("day_no", IntegerType())]),
    )
    tracked = [c for c in _content(dim) if c != key]
    by_day = Window.partitionBy(key).orderBy("feed_date")
    version, prev_no = F.struct(*tracked), F.lag("day_no").over(by_day)
    # Never null: isNull is true when there is no previous row, `!=` then has two non-null
    # numbers, and <=> is never null.
    new_period = (
        prev_no.isNull()
        | (prev_no != F.col("day_no") - 1)
        | ~version.eqNullSafe(F.lag(version).over(by_day))
    )
    numbered = (
        snapshots.join(F.broadcast(numbers), "feed_date")
        .withColumn("_new", new_period.cast("int"))
        .withColumn("_period", F.sum("_new").over(by_day.rowsBetween(Window.unboundedPreceding, 0)))
    )
    newest = len(days)
    grouped = numbered.groupBy(key, "_period").agg(
        F.min_by(version, F.col("feed_date")).alias("_v"),
        F.min("feed_date").alias("valid_from"),
        F.max("feed_date").alias("_last"),
        F.max("day_no").alias("_last_no"),
    )
    current = F.col("_last_no") == newest
    return grouped.select(
        key, "_v.*", "valid_from",
        F.when(current, F.lit(None).cast("date")).otherwise(F.col("_last")).alias("valid_to"),
        current.alias("is_current"),
    ).select(*names)


def _sample(df: DataFrame, key: str) -> str:
    return ", ".join(sorted({str(r[0]) for r in df.select(key).limit(5).collect()}))


def check_periods(dim_df: DataFrame, day_snapshot: DataFrame, key: str, day: date) -> None:
    """Raise GoldBuildError if any valid_from is null, if two periods of an ID overlap, or if
    the rows valid on `day` differ from `day_snapshot` (key and tracked columns, both ways)."""
    iso = day.isoformat()
    null_from = dim_df.filter(F.col("valid_from").isNull())
    if not null_from.isEmpty():
        raise GoldBuildError(
            f"{null_from.count()} dimension rows have a null valid_from (IDs: {_sample(null_from, key)})"
        )
    by_start = Window.partitionBy(key).orderBy("valid_from")
    next_from = F.lead("valid_from").over(by_start)
    overlaps = dim_df.withColumn("_next", next_from).filter(
        F.col("_next").isNotNull()
        & (F.col("valid_to").isNull() | (F.col("valid_to") >= F.col("_next")))
    )
    if not overlaps.isEmpty():
        raise GoldBuildError(
            f"{overlaps.count()} dimension periods overlap the next period of their ID "
            f"(IDs: {_sample(overlaps, key)})"
        )
    content = [c for c in dim_df.columns if c not in _PERIOD]
    valid = dim_df.filter(
        (F.col("valid_from") <= F.lit(day))
        & (F.col("valid_to").isNull() | (F.col("valid_to") >= F.lit(day)))
    ).select(*content)
    snap = day_snapshot.select(*content)
    only_dim, only_snap = valid.exceptAll(snap), snap.exceptAll(valid)
    if not only_dim.isEmpty() or not only_snap.isEmpty():
        raise GoldBuildError(
            f"dimension rows valid on {iso} differ from the {iso} snapshot: "
            f"{only_dim.count()} only in the dimension (IDs: {_sample(only_dim, key)}), "
            f"{only_snap.count()} only in the snapshot (IDs: {_sample(only_snap, key)})"
        )


def dim_date(spark, today: date) -> DataFrame:
    """One row per day from 2026-11-01 to December 31 of the year after `today`."""
    names = holidays()
    last = date(today.year + 1, 12, 31)
    rows = []
    for n in range((last - _DIM_DATE_FROM).days + 1):
        d = _DIM_DATE_FROM + timedelta(days=n)
        dow = (d.weekday() + 1) % 7  # 0 = Sunday
        rows.append((
            d, dow, _DAY_NAMES[dow], dow in (5, 6), is_holiday(d), names.get(d),
            d - timedelta(days=dow), d.month, d.year,
        ))
    return spark.createDataFrame(rows, SCHEMAS["dim_date"])
