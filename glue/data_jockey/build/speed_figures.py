"""Speed figures: how well each runner ran, from the clock, in pounds.

1. Standard time for each course, surface, race type and exact distance: the
   median winning time of earlier months' races there (`as_of`, targets on the
   1st of the month), once there are STANDARD_MIN_RACES of them. Earlier months
   only, so a figure never uses later races. Only plausible times count
   (MIN/MAX_SECONDS_PER_FURLONG: a few results have a wrong distance or time).
2. Going allowance for each meeting and surface: how much slower (or faster,
   < 0) than standard that day's races were per furlong, the median over its
   races with a standard (at least ALLOWANCE_MIN_RACES). A winning time more
   than MAX_TIME_GAP away from its standard is left out of it and gets no
   figure: most likely a wrong distance (a rail move, a fence left out).
3. The winner's time behind standard after the allowance, in lengths
   (LENGTHS_PER_SECOND) then pounds (lbs_per_length: a length matters more
   over a shorter trip). Each runner: that, plus its beaten lengths in pounds
   (capped at MAX_BEATEN_LENGTHS), taken off the weight it carried.

speed_figure = weight carried - pounds slower than standard - pounds beaten:
higher is better. The scale differs between flat and jumps (jumpers carry
more), so the model compares runners within a race (runner_features).

The allowance uses the figure's own day: a run's figure is only ever history
for later races, never an input to its own. No class pars: the median
standard mixes classes, and a card of low-grade races reads as slower ground.
"""

from pyspark.sql import Column, DataFrame
from pyspark.sql.functions import abs as spark_abs
from pyspark.sql.functions import col, count, least, lit, percentile_approx, trunc, when

from data_jockey import conversions as conv
from data_jockey.build.utilities import as_of

YARDS_PER_FURLONG = 220.0
MIN_SECONDS_PER_FURLONG = 10.0
MAX_SECONDS_PER_FURLONG = 22.0
STANDARD_MIN_RACES = 10
ALLOWANCE_MIN_RACES = 3
MAX_TIME_GAP = 0.2
# Lengths per second at racing pace.
FLAT_LENGTHS_PER_SECOND = 5.0
JUMPS_LENGTHS_PER_SECOND = 4.0
# Pounds per length = this / furlongs: 5f 3.2, 1m 2.0, 1m 4f 1.3, 2m 1.0, 3m 0.7.
LBS_PER_LENGTH_FURLONGS = 16.0
MAX_BEATEN_LENGTHS = 30.0

STANDARD_KEYS = ["course_id", "surface", "race_type", "distance_yards"]


def furlongs() -> Column:
  return col("distance_yards") / lit(YARDS_PER_FURLONG)


def lbs_per_length() -> Column:
  return lit(LBS_PER_LENGTH_FURLONGS) / furlongs()


def lengths_per_second() -> Column:
  is_flat = conv.race_code(col("race_type")) == "FLAT"
  return (
    when(is_flat, lit(FLAT_LENGTHS_PER_SECOND))
    .otherwise(lit(JUMPS_LENGTHS_PER_SECOND))
  )


def timed_races(races: DataFrame) -> DataFrame:
  """Complete races with a plausible winning time, the history standards come from."""
  seconds_per_furlong = col("winning_time_seconds") / furlongs()
  is_complete = (col("result_status") == "complete") & (col("snapshot") == "past")
  is_plausible = seconds_per_furlong.between(MIN_SECONDS_PER_FURLONG, MAX_SECONDS_PER_FURLONG)
  has_keys = col("course_id").isNotNull() & col("surface").isNotNull() & col("race_type").isNotNull()
  return races.where(is_complete & is_plausible & has_keys & (col("distance_yards") > 0)).select(
    *STANDARD_KEYS,
    "race_date",
    "winning_time_seconds",
  )


def standard_times(races: DataFrame) -> DataFrame:
  """STANDARD_KEYS + race_date (the 1st of each month) -> standard_time_seconds
  from earlier months' races, NULL with fewer than STANDARD_MIN_RACES."""
  months = races.select(*STANDARD_KEYS, trunc("race_date", "month").alias("race_date"))
  months = months.where(col("race_date").isNotNull())
  df = as_of(
    timed_races(races),
    months,
    STANDARD_KEYS,
    {
      "_standard": percentile_approx("winning_time_seconds", 0.5),
      "_standard_races": count("winning_time_seconds"),
    },
  )
  has_enough = col("_standard_races") >= STANDARD_MIN_RACES
  standard = (
    when(has_enough, col("_standard"))
    .otherwise(lit(None))
  )
  return df.select(*STANDARD_KEYS, "race_date", standard.alias("standard_time_seconds"))


def with_standard_times(races: DataFrame) -> DataFrame:
  """Adds standard_time_seconds and going_allowance (seconds per furlong) to the races table."""
  standards = standard_times(races).withColumnRenamed("race_date", "_month")
  df = races.withColumn("_month", trunc("race_date", "month"))
  df = df.join(standards, [*STANDARD_KEYS, "_month"], "left").drop("_month")

  time_gap = col("winning_time_seconds") / col("standard_time_seconds") - lit(1.0)
  is_timed = (col("result_status") == "complete") & (col("snapshot") == "past")
  is_comparable = is_timed & (spark_abs(time_gap) <= MAX_TIME_GAP)
  slower_per_furlong = (col("winning_time_seconds") - col("standard_time_seconds")) / furlongs()
  comparable = df.where(is_comparable & col("meeting_id").isNotNull())
  allowances = comparable.groupBy("meeting_id", "surface").agg(
    percentile_approx(slower_per_furlong, 0.5).alias("_allowance"),
    count(lit(1)).alias("_allowance_races"),
  )
  df = df.join(allowances, ["meeting_id", "surface"], "left")

  has_allowance = is_comparable & (col("_allowance_races") >= ALLOWANCE_MIN_RACES)
  going_allowance = (
    when(has_allowance, col("_allowance"))
    .otherwise(lit(None))
  )
  return df.withColumn("going_allowance", going_allowance).drop("_allowance", "_allowance_races")


def with_speed_figures(runners: DataFrame, races: DataFrame) -> DataFrame:
  """Adds speed_figure to the runners table (NULL without a race figure, a
  beaten distance or a weight, so for every non-finisher)."""
  race_info = races.select(
    "race_id",
    "race_type",
    "distance_yards",
    "winning_time_seconds",
    "standard_time_seconds",
    "going_allowance",
  )
  df = runners.join(race_info, "race_id", "left")

  seconds_slow = (
    col("winning_time_seconds")
    - col("standard_time_seconds")
    - col("going_allowance") * furlongs()
  )
  race_lbs = seconds_slow * lengths_per_second() * lbs_per_length()
  # least() skips NULLs: a missing beaten distance needs its own case, or it
  # would read as MAX_BEATEN_LENGTHS.
  has_lengths = col("beaten_lengths").isNotNull()
  beaten_lengths = (
    when(has_lengths, least(col("beaten_lengths"), lit(MAX_BEATEN_LENGTHS)))
    .otherwise(lit(None))
  )
  beaten_lbs = beaten_lengths * lbs_per_length()
  speed_figure = col("weight_lbs") - race_lbs - beaten_lbs
  helpers = [name for name in race_info.columns if name != "race_id"]
  return df.withColumn("speed_figure", speed_figure).drop(*helpers)
