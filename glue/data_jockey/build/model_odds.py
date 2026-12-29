"""Our own fair win odds for every runner at every snapshot.

For each runner_features row:
  input       = the model's SQL expression (e.g. rating_diff * CASE WHEN has_handicap THEN 1 ELSE 0 END)
  standardised = (input - mean) / std, with the model's own mean and spread
  score       = sum of weight x standardised input
  probability = e^score / sum of e^score over the race's runners at that snapshot
  odds        = 1 / probability (and the nearest bookmaker price, for display)

Each runner's chance of a place (place_prob) comes from the race's win
chances by Harville's method: once some runners have finished, each one left
takes the next place with its win chance shared out over what's left. A
place is the bookmakers' standard UK/IRE each-way terms (conv.each_way_places).

That is a linear model. A CatBoost model (models.CATBOOST) gets its score
from its trees instead (build/catboost_scoring.py); the softmax is the same.

The SQL expressions come from the model JSON, written so Athena (training)
and Spark (here) run them the same way. Each region's runners are priced by
that region's models only (models.by_region; a region with no model yet isn't
priced), each race by the one models.date_ranges() picks: the newest one
trained only on earlier races.
"""

from functools import reduce
from operator import add, and_

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql.functions import aggregate, col, collect_list, count, exp, expr, lit, rank, struct, when
from pyspark.sql.functions import filter as spark_filter
from pyspark.sql.functions import max as spark_max
from pyspark.sql.functions import sum as spark_sum

from data_jockey import conversions as conv
from data_jockey.build.catboost_scoring import catboost_priced, in_range
from data_jockey.models import CATBOOST, by_region, date_ranges, model_type


def model_score(model: dict) -> Column:
  terms = []
  for item in model["inputs"]:
    value = expr(f"CAST({item['sql']} AS DOUBLE)")
    standardised = (value - lit(item["mean"])) / lit(item["std"])
    terms.append(standardised * lit(item["weight"]))
  return reduce(add, terms)


def model_priced_by(features: DataFrame, model: dict, after: str | None, up_to: str | None) -> DataFrame:
  trained_on_race = col("race_date") <= lit(model["trained_on"]["to"]).cast("date")

  return features.where(in_range(after, up_to)).select(
    "ride_id",
    "snapshot",
    "snapshot_rank",
    "race_id",
    "race_date",
    "horse_id",
    lit(model["version"]).alias("model_version"),
    trained_on_race.alias("in_sample"),
    model_score(model).alias("score"),
    "region",
    "has_handicap",
  )


def harville_place_prob(field: Column, ride_id: Column, prob: Column, places: Column) -> Column:
  """The chance a runner finishes in the first `places` (NULL when NULL), by
  Harville's method: with runners A, B... already home, the runner takes the
  next place with chance prob / (1 - their win chances). `field` is the race's
  array of (ride_id, prob) structs. It sums every order of the runners that
  could finish ahead of it: field size ^ (places - 1) terms per runner."""

  def from_place(place: int, ahead: list[Column], ahead_prob: Column, chance: Column) -> Column:
    # `chance`: the runners in `ahead` took the places before `place`, in that order.
    here = chance * prob / (lit(1.0) - ahead_prob)
    if place == conv.MAX_EACH_WAY_PLACES:
      return here
    taken = [ride_id, *ahead]

    def is_left(runner: Column) -> Column:
      return reduce(and_, [runner["ride_id"] != ride for ride in taken])

    def runner_next(total: Column, runner: Column) -> Column:
      runner_chance = chance * runner["prob"] / (lit(1.0) - ahead_prob)
      later = from_place(place + 1, [*ahead, runner["ride_id"]], ahead_prob + runner["prob"], runner_chance)
      return total + later

    after = aggregate(spark_filter(field, is_left), lit(0.0), runner_next)
    # CASE WHEN only works out `after` for the rows that need it.
    return here + (
      when(lit(place) < places, after)
      .otherwise(lit(0.0))
    )

  place_prob = from_place(1, [], lit(0.0), lit(1.0))
  return (
    when(places.isNotNull(), place_prob)
    .otherwise(lit(None))
  )


def select_model_odds_columns() -> list[Column]:
  field = Window.partitionBy("race_id", "snapshot")
  by_probability = Window.partitionBy("race_id", "snapshot").orderBy(col("model_prob").desc())
  model_odds_decimal = lit(1.0) / col("model_prob")
  field_size = count(lit(1)).over(field)
  places = conv.each_way_places(field_size, col("has_handicap"))
  place_prob = harville_place_prob(col("_field"), col("ride_id"), col("model_prob"), places)

  return [
    col("ride_id"),
    col("snapshot"),
    col("snapshot_rank"),
    col("race_id"),
    col("race_date"),
    col("horse_id"),
    col("model_version"),
    col("in_sample"),
    col("score"),
    col("model_prob"),
    model_odds_decimal.alias("model_odds_decimal"),
    conv.fractional_odds(model_odds_decimal).alias("model_odds"),
    rank().over(by_probability).alias("model_rank"),
    field_size.alias("field_size"),
    col("region"),
    places.alias("places"),
    place_prob.alias("place_prob"),
  ]


def normalise_odds(df: DataFrame) -> DataFrame:
  """Normalising all odds to add up to 100% in each race and snapshot."""
  field = Window.partitionBy("race_id", "snapshot")
  # Minus the race's top score so exp() can't overflow; it cancels out in the division.
  shifted = exp(col("score") - spark_max("score").over(field))
  df = df.withColumn("_shifted", shifted)
  model_prob = col("_shifted") / spark_sum("_shifted").over(field)
  return df.withColumn("model_prob", model_prob)


def add_field(df: DataFrame) -> DataFrame:
  """Every runner's win chance in its race and snapshot, as an array of
  (ride_id, prob) on each row, for the place chances."""
  field = Window.partitionBy("race_id", "snapshot")
  runners = collect_list(struct(col("ride_id"), col("model_prob").alias("prob"))).over(field)
  return df.withColumn("_field", runners)


def model_odds(runner_features: DataFrame, models: list[dict]) -> DataFrame:
  priced = []
  for region, region_models in by_region(models).items():
    features = runner_features.where(col("region") == region)
    ranges = date_ranges(region_models)
    for model, after, up_to in ranges:
      if model_type(model) != CATBOOST:
        priced.append(model_priced_by(features, model, after, up_to))
    # Every CatBoost model of the region in one scoring step.
    catboost_ranges = [entry for entry in ranges if model_type(entry[0]) == CATBOOST]
    if catboost_ranges:
      priced.append(catboost_priced(features, catboost_ranges))
  df = reduce(DataFrame.unionByName, priced)

  df = normalise_odds(df)
  df = add_field(df)
  return df.select(select_model_odds_columns())
