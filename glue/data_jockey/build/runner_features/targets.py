"""The runners being scored: every RUNNER in a modelled region at every
snapshot, with the source's lifetime counts as of the race."""

from pyspark.sql import Column, DataFrame
from pyspark.sql.functions import array_max, coalesce, col, count, greatest, lit, to_date, transform, when
from pyspark.sql.functions import sum as spark_sum

from data_jockey import conversions as conv
from data_jockey.build.utilities import from_past, latest, rides, with_snapshot


def select_target_columns() -> list[Column]:
  ride = col("ride")
  position = conv.official_position(ride.finish_position, ride.amended_position)
  finish_position = conv.finish_position(ride.ride_status, position)
  distance_yards = conv.distance_yards(col("race_distance"))

  # The file's career counts, as of its crawl (with_lifetime_counts takes off
  # what came after the race), and how far they go: the latest run its
  # previous_results lists (the horse's latest runs when it was crawled).
  stats = ride.horse_lifetime_stats
  listed_dates = transform(ride.horse.previous_results, lambda run: to_date(run.getField("date")))
  is_past = col("snapshot") == "past"
  won_this_race = is_past & coalesce(position == 1, lit(False))

  return [
    ride.ride_reference.id.alias("ride_id"),
    col("snapshot"),
    conv.snapshot_rank(col("snapshot")).alias("snapshot_rank"),
    col("race_id"),
    col("race_date"),
    ride.horse.horse_reference.id.alias("horse_id"),
    ride.jockey.person_reference.id.alias("jockey_id"),
    ride.trainer.business_reference.id.alias("trainer_id"),
    ride.ride_status.alias("status"),
    conv.empty_to_null(col("course_shortcode")).alias("course_shortcode"),
    conv.distance_band(distance_yards).alias("distance_band"),
    col("snapshot_going_shortcode"),
    ride.official_rating.cast("int").alias("official_rating"),
    conv.weight_lbs(ride.handicap).alias("weight_lbs"),
    ride.draw_number.cast("int").alias("draw"),
    transform(ride.insights, lambda insight: insight.type).alias("insight_types"),
    conv.headgear_symbols(ride.headgear).alias("headgear"),
    conv.lifetime_stat(stats, "run_count").alias("_file_runs"),
    conv.lifetime_stat(stats, "win_count").alias("_file_wins"),
    array_max(listed_dates).alias("_counted_to"),
    is_past.cast("int").alias("_this_race"),
    won_this_race.cast("int").alias("_won_this_race"),
    from_past(finish_position).alias("finish_position"),
  ]


def targets(all_race_files: DataFrame, races: DataFrame) -> DataFrame:
  """Every runner in a modelled region at every snapshot, with its race's region, type and going."""
  race_columns = [
    col("race_summary.course_shortcode").alias("course_shortcode"),
    col("race_summary.distance").alias("race_distance"),
    col("race_summary.going_shortcode").alias("snapshot_going_shortcode"),
  ]
  df = rides(with_snapshot(all_race_files), *race_columns).select(select_target_columns())
  df = df.where(col("status") == "RUNNER")
  df = latest(df, ["ride_id", "snapshot"], [col("race_date").desc()])

  # Country and race type from the races table; going from the snapshot's own
  # file when it has one (future files usually don't), else the racecard's.
  race_info = races.select(
    "race_id",
    "country_code",
    "race_type",
    "has_handicap",
    "course_id",
    "surface",
    "race_class",
    col("going_shortcode").alias("card_going_shortcode"),
  )
  df = df.join(race_info, "race_id")
  df = df.withColumn("region", conv.model_region(col("country_code"), col("race_type")))
  df = df.where(col("region").isNotNull())
  df = df.withColumn("race_code", conv.race_code(col("race_type")))
  going_shortcode = coalesce(conv.empty_to_null(col("snapshot_going_shortcode")), col("card_going_shortcode"))
  return df.withColumn("going_group", conv.going_group(going_shortcode))


def with_lifetime_counts(targets: DataFrame, horse_runs: DataFrame) -> DataFrame:
  """lifetime_runs and lifetime_wins before each race, from the source's own
  career counts (horse_runs only knows the runs we've seen).

  Those are as of the crawl, which reaches to the latest run its
  previous_results lists: a past file's include the race itself (taken off
  for past rows: runs exact for 98.5% against race-morning files, wins exact),
  and a file crawled long after its race (a backfill) every run since. Those
  later runs come off too: every run we know of (horse_runs, our own results
  plus every file's listings) after the race and up to that latest listed run.
  Next-day and race-morning files have none. A foreign run nobody listed would
  be missed, leaving the count a little high. Places are left out: the source
  counts each-way places, whose terms depend on the field.
  """
  window = targets.where(col("_counted_to") > col("race_date")).select(
    "ride_id",
    "snapshot",
    "horse_id",
    col("race_date").alias("_from"),
    "_counted_to",
  )
  runs = horse_runs.select(col("horse_id").alias("_horse_id"), "run_date", "is_win")
  is_same_horse = col("horse_id") == col("_horse_id")
  is_after_race = col("run_date") > col("_from")
  is_counted = col("run_date") <= col("_counted_to")
  later = window.join(runs, is_same_horse & is_after_race & is_counted).groupBy("ride_id", "snapshot").agg(
    count(lit(1)).alias("_later_runs"),
    spark_sum("is_win").alias("_later_wins"),
  )
  df = targets.join(later, ["ride_id", "snapshot"], "left")
  later_runs = coalesce(col("_later_runs"), lit(0))
  later_wins = coalesce(col("_later_wins"), lit(0))
  # greatest() skips NULLs: no counts from the source must stay NULL (known runs stand in).
  has_counts = col("_file_runs").isNotNull() & col("_file_wins").isNotNull()
  lifetime_runs = (
    when(has_counts, greatest(col("_file_runs") - later_runs - col("_this_race"), lit(0)))
    .otherwise(lit(None))
  )
  lifetime_wins = (
    when(has_counts, greatest(col("_file_wins") - later_wins - col("_won_this_race"), lit(0)))
    .otherwise(lit(None))
  )
  df = df.withColumn("lifetime_runs", lifetime_runs).withColumn("lifetime_wins", lifetime_wins)
  helpers = ["_file_runs", "_file_wins", "_counted_to", "_this_race", "_won_this_race", "_later_runs", "_later_wins"]
  return df.drop(*helpers)
