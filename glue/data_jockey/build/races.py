from pyspark.sql import Column, DataFrame
from pyspark.sql.functions import coalesce, col, countDistinct, lit, to_date, when
from pyspark.sql.functions import min as spark_min

from data_jockey import conversions as conv
from data_jockey.build.utilities import card_races, from_past, latest, most_trusted, with_snapshot


def forecast_text() -> Column:
  """The file's betting forecast line, NULL when empty or "No Forecast Available."."""
  betting_forecast = conv.empty_to_null(col("betting_forecast"))
  has_forecast = betting_forecast != "No Forecast Available."
  return (
    when(has_forecast, betting_forecast)
    .otherwise(lit(None))
  )


def race_morning_forecasts(all_race_files: DataFrame) -> DataFrame:
  """race_id, betting_forecast: from the most trusted pre-race file that has one
  (today > t-1 > t-2 > t-3). Never from past: once a race is run the source
  replaces the forecast with the SPs. Races with only a past file (the
  backfill) have none."""
  df = with_snapshot(all_race_files)
  is_pre_race = col("snapshot") != "past"
  df = df.select(
    col("race_summary.race_summary_reference.id").alias("race_id"),
    forecast_text().alias("betting_forecast"),
    col("snapshot_rank"),
  )
  df = df.where(is_pre_race & col("betting_forecast").isNotNull())
  df = most_trusted(df, ["race_id"])
  return df.select("race_id", "betting_forecast").dropDuplicates(["race_id"])


SOURCE_RUN_TYPES = ["FLAT", "HURDLE", "CHASE", "N_H_FLAT"]


def source_run_types(form: DataFrame) -> DataFrame:
  """race_id, source_run_type: the source's own race type, which it only gives
  in runners' previous_results (horse_form.run_type), so only for races already
  run. Only when every form row of the race agrees on one of the usual values
  (one stray "JUMP" seen)."""
  is_usual = col("run_type").isin(SOURCE_RUN_TYPES)
  df = form.where(is_usual).groupBy("race_id").agg(
    countDistinct("run_type").alias("_types"),
    spark_min("run_type").alias("source_run_type"),
  )
  return df.where(col("_types") == 1).select("race_id", "source_run_type")


def with_race_type(df: DataFrame, run_types: DataFrame) -> DataFrame:
  """Adds race_type: the source's run_type once the race is run, else the name
  rule (conversions.race_type). The name misses some: Gold Cups that are chases
  without the word, flat races with a sponsor's "Chase" ("Chase Distillery EBF
  Fillies' Handicap"). Upcoming races still get the name rule's answer.
  `run_types` = source_run_types()."""
  df = df.join(run_types, "race_id", "left")
  race_type = coalesce(col("source_run_type"), conv.race_type(col("name")))
  return df.withColumn("race_type", race_type).drop("source_run_type")


def select_race_columns() -> list[Column]:
  # A result is only trusted from past/; a later crawl can still show an
  # upcoming race as abandoned.
  stage_status = conv.result_status(col("race_summary.race_stage"))
  is_past = col("snapshot") == "past"
  is_early_complete = (stage_status == "complete") & ~is_past
  result_status = (
    when(is_early_complete, lit("incomplete"))
    .otherwise(stage_status)
  )
  winning_time = conv.empty_to_null(col("race_summary.winning_time"))
  winning_time_seconds = conv.time_seconds(col("race_summary.winning_time"))

  return [
    col("race_summary.race_summary_reference.id").alias("race_id"),
    col("race_summary.meeting_summary_reference.id").alias("meeting_id"),
    to_date(col("race_summary.date")).alias("race_date"),
    col("race_summary.time").alias("race_time"),
    conv.empty_to_null(col("race_summary.off_time")).alias("off_time"),
    col("race_summary.name").alias("name"),
    conv.race_class(col("race_summary.race_class")).alias("race_class"),
    conv.empty_to_null(col("race_summary.age")).alias("age_band"),
    col("race_summary.course_surface.surface").alias("race_surface"),
    col("race_summary.distance").alias("distance"),
    conv.distance_yards(col("race_summary.distance")).alias("distance_yards"),
    conv.empty_to_null(col("race_summary.going")).alias("going"),
    col("race_summary.has_handicap").alias("has_handicap"),
    col("race_summary.race_stage").alias("race_stage"),
    result_status.alias("result_status"),
    col("race_summary.ride_count").alias("ride_count"),
    col("number_of_placed_rides").alias("placed_count"),
    from_past(winning_time).alias("winning_time"),
    from_past(winning_time_seconds).alias("winning_time_seconds"),
    col("on_course_book_percentage").alias("book_percentage"),
    col("snapshot"),
  ]


def races(
  racecards: DataFrame,
  races_raw: DataFrame,
  all_race_files: DataFrame,
  run_types: DataFrame,
) -> DataFrame:
  """`races_raw` = each race's most trusted file (race_files); `all_race_files`
  = every snapshot, for the race-morning forecast; `run_types` =
  source_run_types(), the source's race types."""
  df = races_raw.select(select_race_columns())
  df = latest(df, ["race_id"], [col("race_date").desc()])
  df = df.join(race_morning_forecasts(all_race_files), "race_id", "left")

  # The racecard adds course, country, going shortcode, surface and verdict.
  df = df.join(card_races(racecards), "race_id", "left")
  df = df.withColumn("surface", coalesce("race_surface", "card_surface"))
  df = with_race_type(df, run_types)
  return df.withColumn("verdict", conv.strip_html(col("card_verdict")))
