"""Draw bias (flat only): for each course, surface and distance band, how much
a higher stall has gone with a worse finish in earlier races there."""

from pyspark.sql import DataFrame, Window
from pyspark.sql.functions import col, count, lit, row_number, when
from pyspark.sql.functions import max as spark_max
from pyspark.sql.functions import sum as spark_sum

from data_jockey import conversions as conv
from data_jockey.build.utilities import as_of, complete_runs

DRAW_KEYS = ["course_id", "surface", "distance_band"]


def draw_history(runners: DataFrame, races: DataFrame) -> DataFrame:
  """Each drawn runner in a complete flat race in a modelled region (draw bias
  is per course, so regions don't mix): where it was drawn
  (draw_x: -0.5 = lowest stall, +0.5 = highest) and how it finished
  (conversions.form_score), with the sums a least-squares slope of form on
  draw needs. One row per race also carries race_start = 1."""
  df = complete_runs(
    runners.where(col("draw").isNotNull()),
    races.where(col("race_type") == "FLAT"),
    "course_id",
    "surface",
    conv.distance_band(col("distance_yards")).alias("distance_band"),
  )
  has_keys = col("course_id").isNotNull() & col("surface").isNotNull() & col("distance_band").isNotNull()
  df = df.where(has_keys)

  race = Window.partitionBy("race_id")
  field = count(lit(1)).over(race)
  highest_draw = spark_max("draw").over(race)
  draw_x = (col("draw") - 1) / (highest_draw - 1) - lit(0.5)
  form_score = conv.form_score(col("finish_position"), field, col("non_finisher_reason"))
  first_in_race = row_number().over(race.orderBy("ride_id")) == 1

  df = (
    df.withColumn("_field", field)
    .withColumn("_highest_draw", highest_draw)
    .withColumn("draw_x", draw_x)
    .withColumn("form_score", form_score)
    .withColumn("race_start", first_in_race.cast("int"))
  )
  # A race needs two drawn runners for "high vs low" to mean anything.
  df = df.where((col("_field") > 1) & (col("_highest_draw") > 1) & col("form_score").isNotNull())
  return df.select(
    "course_id",
    "surface",
    "distance_band",
    "race_date",
    "race_start",
    lit(1).alias("run"),
    col("draw_x").alias("x"),
    col("form_score").alias("y"),
    (col("draw_x") * col("form_score")).alias("xy"),
    (col("draw_x") * col("draw_x")).alias("xx"),
  )


def draw_bias(history: DataFrame, rides: DataFrame) -> DataFrame:
  """Per (course, surface, distance band) and race day: the earlier races and
  the least-squares slope of form score on draw, before shrinking."""
  sums = as_of(
    history,
    rides,
    DRAW_KEYS,
    {
      "draw_races": spark_sum("race_start"),
      "_n": spark_sum("run"),
      "_sx": spark_sum("x"),
      "_sy": spark_sum("y"),
      "_sxy": spark_sum("xy"),
      "_sxx": spark_sum("xx"),
    },
  )
  covariance = col("_n") * col("_sxy") - col("_sx") * col("_sy")
  spread = col("_n") * col("_sxx") - col("_sx") * col("_sx")
  slope = (
    when(spread > 0, covariance / spread)
    .otherwise(lit(None))
  )
  return sums.select(*DRAW_KEYS, "race_date", "draw_races", slope.alias("draw_slope"))
