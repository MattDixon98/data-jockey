from pyspark.sql import Column, DataFrame, Window
from pyspark.sql.functions import col, lit, transform, when
from pyspark.sql.functions import filter as spark_filter
from pyspark.sql.functions import sum as spark_sum

from data_jockey import conversions as conv
from data_jockey.build.utilities import from_past, latest, rides


def select_runner_columns() -> list[Column]:
  stats = col("ride.horse_lifetime_stats")
  insight_types = transform(col("ride.insights"), lambda insight: insight.type)
  known_insight_types = spark_filter(insight_types, lambda insight_type: insight_type.isNotNull())
  position = conv.official_position(col("ride.finish_position"), col("ride.amended_position"))
  finish_position = conv.finish_position(col("ride.ride_status"), position)
  # Before any stewards' amendment: the order they crossed the line, which
  # the beaten distances follow.
  line_position = conv.finish_position(col("ride.ride_status"), col("ride.finish_position"))
  non_finisher_reason = conv.non_finisher_reason(col("ride.casualty"))

  return [
    col("ride.ride_reference.id").alias("ride_id"),
    col("race_id"),
    col("race_date"),
    col("ride.horse.horse_reference.id").alias("horse_id"),
    col("ride.jockey.person_reference.id").alias("jockey_id"),
    col("ride.trainer.business_reference.id").alias("trainer_id"),
    conv.empty_to_null(col("ride.owner.name")).alias("owner_name"),
    col("ride.cloth_number").alias("cloth_number"),
    col("ride.draw_number").alias("draw"),
    col("ride.ride_status").alias("status"),
    from_past(finish_position).alias("finish_position"),
    from_past(non_finisher_reason).alias("non_finisher_reason"),
    from_past(conv.empty_to_null(col("ride.finish_distance"))).alias("finish_distance"),
    from_past(conv.empty_to_null(col("ride.ride_description"))).alias("ride_description"),
    col("ride.horse.age").alias("horse_age"),
    conv.empty_to_null(col("ride.handicap")).alias("weight"),
    conv.weight_lbs(col("ride.handicap")).alias("weight_lbs"),
    col("ride.official_rating").alias("official_rating"),
    conv.empty_to_null(col("ride.betting.current_odds")).alias("odds"),
    conv.odds_decimal(col("ride.betting.current_odds")).alias("odds_decimal"),
    conv.empty_to_null(col("ride.betting.favourite.betting_favourite")).alias("favourite"),
    conv.headgear_symbols(col("ride.headgear")).alias("headgear"),
    col("ride.horse.last_ran_days").alias("days_since_last_run"),
    conv.lifetime_stat(stats, "run_count").alias("lifetime_runs"),
    conv.lifetime_stat(stats, "win_count").alias("lifetime_wins"),
    conv.lifetime_stat(stats, "place_count").alias("lifetime_places"),
    known_insight_types.alias("insights"),
    col("snapshot"),
    from_past(line_position).alias("_line_position"),
  ]


def with_beaten_lengths(df: DataFrame) -> DataFrame:
  """beaten_lengths: how far behind the first past the post each finisher was.
  The source gives each finisher's distance to the one in front
  (finish_distance), in the order they crossed the line (before any stewards'
  amendment: 948004's awarded winner was beaten a neck), so it's the running
  total down that order: 0 for the first past the post, NULL for a
  non-finisher, and NULL from the first gap the source left out."""
  is_finisher = col("_line_position").isNotNull()
  is_winner = col("_line_position") == 1
  gap = when(is_winner, lit(0.0)).otherwise(conv.lengths(col("finish_distance")))
  is_missing_gap = (is_finisher & gap.isNull()).cast("int")

  finishing_order = (
    Window.partitionBy("race_id")
    .orderBy("_line_position")
    .rowsBetween(Window.unboundedPreceding, Window.currentRow)
  )
  total_lengths = spark_sum(gap).over(finishing_order)
  missing_gaps = spark_sum(is_missing_gap).over(finishing_order)
  beaten_lengths = (
    when(is_finisher & (missing_gaps == 0), total_lengths)
    .otherwise(lit(None))
  )
  return df.withColumn("beaten_lengths", beaten_lengths).drop("_line_position")


def runners(races_raw: DataFrame) -> DataFrame:
  df = rides(races_raw).select(select_runner_columns())
  df = latest(df, ["ride_id"], [col("race_date").desc()])
  return with_beaten_lengths(df)
