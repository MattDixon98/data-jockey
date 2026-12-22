"""Shared building blocks for the table modules: de-duplication, conforming to
a table's schema, picking each race's most trusted snapshot, flattening the
raw racecard and race DataFrames, and point-in-time aggregates (`as_of`)."""

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql.functions import coalesce, col, datediff, explode, last, lit, row_number, to_date, when
from pyspark.sql.functions import min as spark_min
from pyspark.sql.types import StructType

from data_jockey import conversions as conv


def fill(name: str, value: float = 0) -> Column:
  """The column, or `value` where it is NULL (a model input is never NULL)."""
  return coalesce(col(name), lit(value))


def latest(df: DataFrame, keys: list[str], order_by: list[Column]) -> DataFrame:
  """One row per key: the first row by `order_by` (pass descending columns)."""
  window = Window.partitionBy(*keys).orderBy(*order_by)
  return (
    df.withColumn("_rank", row_number().over(window))
    .where(col("_rank") == 1)
    .drop("_rank")
  )


def conform(df: DataFrame, schema: StructType) -> DataFrame:
  """Select the table's columns, in its order, cast to its types; fail if any are missing."""
  missing = [field.name for field in schema.fields if field.name not in df.columns]
  if missing:
    raise ValueError(f"missing columns: {missing}")

  columns = []
  for field in schema.fields:
    column = col(field.name).cast(field.dataType).alias(field.name)
    columns.append(column)

  return df.select(columns)


# --- Snapshots --------------------------------------------------------------


def with_snapshot(raw: DataFrame) -> DataFrame:
  """Adds `snapshot` (past, today, t-N) and `snapshot_rank` from source_file."""
  snapshot = conv.snapshot(col("source_file"))
  rank = conv.snapshot_rank(col("snapshot"))
  df = raw.withColumn("snapshot", snapshot)
  return df.withColumn("snapshot_rank", rank)


def most_trusted(df: DataFrame, keys: list[str]) -> DataFrame:
  """Every row from the most trusted snapshot of each key (lowest snapshot_rank), so all of one file's rows are kept together."""
  window = Window.partitionBy(*keys)
  best_rank = spark_min("snapshot_rank").over(window)
  return (
    df.withColumn("_best_rank", best_rank)
    .where(col("snapshot_rank") == col("_best_rank"))
    .drop("_best_rank")
  )


def race_files(races_raw: DataFrame) -> DataFrame:
  """One raw race file per race: its most trusted snapshot."""
  df = with_snapshot(races_raw)
  df = df.withColumn("race_id", col("race_summary.race_summary_reference.id"))
  df = most_trusted(df, ["race_id"])
  return df.drop("race_id")


def racecard_files(racecards: DataFrame) -> DataFrame:
  """Each date's meetings from its most trusted racecard file."""
  df = with_snapshot(racecards)
  df = df.withColumn("card_date", to_date(col("meeting_summary.date")))
  df = most_trusted(df, ["card_date"])
  return df.drop("card_date")


def from_past(value: Column) -> Column:
  """`value` if the row comes from past/, else NULL: results only come from past."""
  is_past = col("snapshot") == "past"

  return (
    when(is_past, value)
    .otherwise(lit(None))
  )


# --- Flattening -------------------------------------------------------------


def meetings_flat(racecards: DataFrame) -> DataFrame:
  """One row per meeting, with its course struct and its races array."""
  ms = col("meeting_summary")
  return racecards.select(
    ms.meeting_reference.id.alias("meeting_id"),
    to_date(ms.date).alias("meeting_date"),
    ms.course.alias("course"),
    conv.empty_to_null(ms.going).alias("going"),
    conv.empty_to_null(ms.surface_summary).alias("surface_summary"),
    conv.empty_to_null(ms.weather).alias("weather"),
    col("races"),
  )


def card_races(racecards: DataFrame) -> DataFrame:
  """Racecard-only race fields, keyed by race id, plus course and country."""
  meetings = meetings_flat(racecards)
  races = meetings.select(
    "meeting_date",
    col("course.course_reference.id").alias("course_id"),
    col("course.country.short_name").alias("country_code"),
    explode("races").alias("r"),
  )
  races = races.select(
    col("r.race_summary_reference.id").alias("race_id"),
    "course_id",
    "country_code",
    "meeting_date",
    conv.empty_to_null(col("r.course_shortcode")).alias("course_shortcode"),
    conv.empty_to_null(col("r.going_shortcode")).alias("going_shortcode"),
    col("r.course_surface.surface").alias("card_surface"),
    col("r.verdict").alias("card_verdict"),
  )
  return latest(races, ["race_id"], [col("meeting_date").desc()]).drop("meeting_date")


def rides(races: DataFrame, *race_columns: Column) -> DataFrame:
  """One row per ride, with its race id, date and snapshot, plus any extra
  `race_columns` (race-level expressions, e.g. the race_summary's going)."""
  return races.select(
    col("race_summary.race_summary_reference.id").alias("race_id"),
    to_date("race_summary.date").alias("race_date"),
    col("snapshot"),
    *race_columns,
    explode("rides").alias("ride"),
  )


def complete_runs(runners: DataFrame, races: DataFrame, *race_columns: Column | str) -> DataFrame:
  """Each past RUNNER of a complete race in a modelled region (our own
  results), with race_columns from its race."""
  is_modelled = conv.model_region(col("country_code"), col("race_type")).isNotNull()
  is_complete = col("result_status") == "complete"
  is_past_runner = (col("snapshot") == "past") & (col("status") == "RUNNER")
  complete_races = races.where(is_modelled & is_complete).select("race_id", *race_columns)
  return runners.where(is_past_runner).join(complete_races, "race_id")


# --- Point in time ----------------------------------------------------------


def as_of(
  history: DataFrame,
  targets: DataFrame,
  keys: list[str],
  aggregates: dict[str, Column],
  days: int | None = None,
) -> DataFrame:
  """Aggregates over history known before each target's race day (only the
  last `days` days before it, if given: 14 = the two weeks up to the day before).

  For every distinct (keys, race_date) in `targets`, each aggregate (e.g.
  `spark_sum("is_win")`, `last("rating", ignorenulls=True)`) is evaluated over
  the `history` rows with the same keys and an earlier race_date; same-day
  rows never count, since the crawl only sees a day's results the next
  morning. Returns keys, race_date and one column per aggregate (NULL, or 0
  for counts, when there is no earlier history).

  Works by stacking the targets in among the history rows and using a window
  that ends the day before each row. Aggregates must only read history
  columns other than race_date: the stacked target rows have NULL there, so
  they never count, but they do carry a race_date.
  """
  history_rows = history.withColumn("_is_target", lit(False))
  target_rows = targets.select(*keys, "race_date").distinct().withColumn("_is_target", lit(True))
  stacked = history_rows.unionByName(target_rows, allowMissingColumns=True)

  day_number = datediff(col("race_date"), lit("1970-01-01").cast("date"))
  stacked = stacked.withColumn("_day", day_number)
  first_day = Window.unboundedPreceding if days is None else -days
  earlier_days = (
    Window.partitionBy(*keys)
    .orderBy("_day")
    .rangeBetween(first_day, -1)
  )

  columns = [aggregate.over(earlier_days).alias(name) for name, aggregate in aggregates.items()]
  result = stacked.select(*keys, "race_date", "_is_target", *columns)
  return result.where(col("_is_target")).drop("_is_target")


def lasts(*names: str, **renamed: str) -> dict[str, Column]:
  """as_of aggregates for the latest non-null value: each name of `names`
  from the history column of that name, each key of `renamed` from its value."""
  sources = {**{name: name for name in names}, **renamed}
  return {name: last(source, ignorenulls=True) for name, source in sources.items()}
