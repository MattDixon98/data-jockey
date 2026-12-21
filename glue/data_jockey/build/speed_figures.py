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

speed_figure = weight carried - pounds slower than standard - pounds beaten,
plus the weight-for-age allowance on the flat (WFA_SCALE: what a younger horse
is deemed to fall short of maturity, so 2-, 3- and 4-year-olds' figures are on
the same scale as older horses'): higher is better. The scale differs between flat and jumps (jumpers carry
more), so the model compares runners within a race (runner_features).

The allowance uses the figure's own day: a run's figure is only ever history
for later races, never an input to its own. No class pars: the median
standard mixes classes, and a card of low-grade races reads as slower ground.
"""

from pyspark.sql import Column, DataFrame
from pyspark.sql.functions import abs as spark_abs
from pyspark.sql.functions import array, col, coalesce, concat, count, create_map, dayofmonth, element_at, greatest, least, lit
from pyspark.sql.functions import month, percentile_approx, round as spark_round, trunc, when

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

# BHA scale of weight for age for flat races (Northern Hemisphere), from the
# 2017 British Flat Pattern book: lb by age and distance (furlongs), one value
# per half-month from 1-15 Jan to 16-31 Dec (February splits at the 15th).
# None = no allowance on the scale then: 0 at the end of a year; before a
# 2-year-old's first value, that first value. The BHA revised the 13f+ rows for
# 3-year-olds again in 2025 (that table is only published as an image): this is
# a close stand-in for 2023-2026, not exact.
_ = None
WFA_SCALE = {
  2: {
    5: [_, _, _, _, _, 47, 44, 41, 38, 36, 34, 32, 30, 28, 26, 24, 22, 20, 19, 18, 17, 17, 16, 16],
    6: [_, _, _, _, _, _, _, _, 44, 41, 38, 36, 33, 31, 28, 26, 24, 22, 21, 20, 19, 18, 17, 17],
    7: [_, _, _, _, _, _, _, _, _, _, _, _, 38, 35, 32, 30, 27, 25, 23, 22, 21, 20, 19, 19],
    8: [_, _, _, _, _, _, _, _, _, _, _, _, _, _, 37, 34, 31, 28, 26, 24, 23, 22, 21, 20],
  },
  3: {
    5: [15, 15, 14, 14, 13, 12, 11, 10, 9, 8, 7, 6, 5, 4, 3, 2, 1, 1, _, _, _, _, _, _],
    6: [16, 16, 15, 15, 14, 13, 12, 11, 10, 9, 8, 7, 6, 5, 4, 3, 2, 2, 1, 1, _, _, _, _],
    7: [18, 18, 17, 17, 16, 15, 14, 13, 12, 11, 10, 9, 8, 7, 6, 5, 4, 3, 2, 2, 1, 1, _, _],
    8: [20, 20, 19, 19, 18, 17, 15, 14, 13, 12, 11, 10, 9, 8, 7, 6, 5, 4, 3, 3, 2, 2, 1, 1],
    9: [22, 22, 21, 21, 20, 19, 17, 15, 14, 13, 12, 11, 10, 9, 8, 7, 6, 5, 4, 4, 3, 3, 2, 2],
    10: [23, 23, 22, 22, 21, 20, 19, 17, 15, 14, 13, 12, 10, 9, 8, 7, 6, 5, 4, 4, 3, 3, 2, 2],
    11: [24, 24, 23, 23, 22, 21, 20, 19, 17, 15, 14, 13, 11, 10, 9, 8, 7, 6, 5, 5, 4, 4, 3, 3],
    12: [25, 25, 24, 24, 23, 22, 21, 20, 19, 17, 15, 14, 12, 11, 10, 9, 8, 7, 6, 6, 5, 5, 4, 4],
    13: [26, 26, 25, 25, 24, 23, 22, 21, 20, 19, 17, 15, 13, 11, 10, 9, 8, 7, 6, 6, 5, 5, 4, 4],
    14: [27, 27, 26, 26, 25, 24, 23, 22, 21, 20, 18, 16, 14, 12, 11, 10, 9, 8, 7, 7, 6, 6, 5, 5],
    15: [28, 28, 27, 27, 26, 25, 24, 23, 22, 21, 19, 17, 15, 13, 12, 11, 10, 9, 8, 7, 6, 6, 5, 5],
    16: [29, 29, 28, 28, 27, 26, 25, 24, 23, 22, 21, 19, 17, 15, 13, 12, 11, 10, 9, 8, 7, 7, 6, 6],
    18: [31, 31, 30, 30, 29, 28, 27, 26, 25, 24, 23, 21, 19, 17, 15, 13, 12, 11, 10, 9, 8, 7, 6, 6],
    20: [33, 33, 32, 32, 31, 30, 29, 28, 27, 26, 25, 23, 21, 19, 17, 15, 13, 12, 11, 10, 9, 8, 7, 7],
  },
  4: {
    9: [1, 1] + [_] * 22,
    10: [2, 2, 1, 1] + [_] * 20,
    11: [3, 3, 2, 2, 1, 1] + [_] * 18,
    12: [4, 4, 3, 3, 2, 2, 1, 1] + [_] * 16,
    13: [5, 5, 4, 4, 3, 3, 2, 1] + [_] * 16,
    14: [6, 6, 5, 5, 4, 4, 3, 2, 1] + [_] * 15,
    15: [6, 6, 5, 5, 4, 4, 3, 3, 2, 1] + [_] * 14,
    16: [7, 7, 6, 6, 5, 5, 4, 4, 3, 2, 1] + [_] * 13,
    18: [8, 8, 7, 7, 6, 6, 5, 5, 4, 3, 2, 1] + [_] * 12,
    20: [9, 9, 8, 8, 7, 7, 6, 6, 5, 4, 3, 2, 1] + [_] * 11,
  },
}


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


def _filled(age: int, values: list) -> list[int]:
  """The scale's gaps filled: a 2-year-old's leading ones with its first value, the rest 0."""
  first = next(value for value in values if value is not None)
  filled = []
  for i, value in enumerate(values):
    is_leading = all(earlier is None for earlier in values[:i + 1])
    if value is not None:
      filled.append(value)
    elif age == 2 and is_leading:
      filled.append(first)
    else:
      filled.append(0)
  return filled


def _scale_row(age: int, furlongs: int) -> int | None:
  """The scale row for a whole number of furlongs (5-20; 17 and 19 round up to 18 and 20); 2-year-olds' longest row is 8f."""
  rows = sorted(WFA_SCALE[age])
  candidates = [row for row in rows if row >= furlongs]
  if age == 4 and furlongs < rows[0]:
    return None
  return candidates[0] if candidates else rows[-1]


def weight_for_age() -> Column:
  """lb a horse of `horse_age` is deemed short of maturity on this race's date
  and distance (WFA_SCALE); 0 at 5 and up, outside the scale and over jumps."""
  scale = []
  for age in WFA_SCALE:
    for furlong in range(5, 21):
      row = _scale_row(age, furlong)
      if row is None:
        continue
      scale.append(lit(f"{age}/{furlong}"))
      scale.append(array(*[lit(value) for value in _filled(age, WFA_SCALE[age][row])]))
  scale_map = create_map(*scale)

  furlongs_rounded = least(greatest(spark_round(furlongs()), lit(5)), lit(20)).cast("int")
  second_half_from = (
    when(month("race_date") == 2, lit(15))
    .otherwise(lit(16))
  )
  is_second_half = (dayofmonth("race_date") >= second_half_from).cast("int")
  half_month = (month("race_date") - 1) * 2 + is_second_half + 1
  key = concat(col("horse_age").cast("string"), lit("/"), furlongs_rounded.cast("string"))
  allowance = element_at(element_at(scale_map, key), half_month)
  is_flat = col("race_type") == "FLAT"
  return (
    when(is_flat, coalesce(allowance, lit(0)))
    .otherwise(lit(0))
  )


def timed_races(races: DataFrame) -> DataFrame:
  """Complete races with a plausible winning time, the history standards come from."""
  seconds_per_furlong = col("winning_time_seconds") / furlongs()
  is_complete = (col("result_status") == "complete") & (col("snapshot") == "past")
  is_plausible = seconds_per_furlong.between(MIN_SECONDS_PER_FURLONG, MAX_SECONDS_PER_FURLONG)
  is_galloping = conv.race_code(col("race_type")).isNotNull()  # not trotting
  has_keys = col("course_id").isNotNull() & col("surface").isNotNull() & is_galloping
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
  beaten distance or a weight, so for every non-finisher). Reads the runners'
  horse_age and race_date for weight for age."""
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
  speed_figure = col("weight_lbs") - race_lbs - beaten_lbs + weight_for_age()
  helpers = [name for name in race_info.columns if name != "race_id"]
  return df.withColumn("speed_figure", speed_figure).drop(*helpers)
