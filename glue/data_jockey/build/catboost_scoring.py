"""CatBoost models' scores for model_odds: the one step where Python, not
Spark, computes values (mapInPandas). Agreed 24 Dec 2026 as the only exception
to "native Spark functions only": the trees are applied by CatBoost itself, so
the prices are exactly the trained model's (categories included), and the
plan stays one branch per region however many models are promoted.

For each region:
1. Each runner_features row gets the version of the CatBoost model that
   prices its race (models.date_ranges, the same hand-over as linear models;
   a native Spark CASE).
2. Every feature any of those models uses is computed in Spark from its SQL:
   numbers as CAST(sql AS DOUBLE) (NULL stays missing, as in training),
   categories as text with NULL as 'none' (as the training query does).
3. mapInPandas: each batch's rows, grouped by version, go to that model's
   predict() (raw score). The models travel as one broadcast of their .cbm
   bytes and are loaded once per Python worker.
The softmax per race and snapshot is model_odds' normalise_odds, as for linear.

catboost is installed on the Glue workers (template.yaml
--additional-python-modules) and imported inside the worker function only.
"""

from pyspark.sql import Column, DataFrame
from pyspark.sql.functions import coalesce, col, expr, lit, when
from pyspark.sql.types import DoubleType, StructField, StructType

from data_jockey.models import ModelError

NUMBER, CATEGORY = "number", "category"
PASSTHROUGH = ["ride_id", "snapshot", "snapshot_rank", "race_id", "race_date", "horse_id", "region", "has_handicap"]


def in_range(after: str | None, up_to: str | None) -> Column:
  """race_date after `after` and up to `up_to` (None = open)."""
  condition = lit(True)
  if after is not None:
    condition = condition & (col("race_date") > lit(after).cast("date"))
  if up_to is not None:
    condition = condition & (col("race_date") <= lit(up_to).cast("date"))
  return condition


def by_range(ranges: list[tuple[dict, str | None, str | None]], value) -> Column:
  """A CASE over the date ranges: `value(model)` for the model pricing each row."""
  chain = None
  for model, after, up_to in ranges:
    condition = in_range(after, up_to)
    chain = when(condition, value(model)) if chain is None else chain.when(condition, value(model))
  return chain.otherwise(lit(None))


def feature_column(item: dict) -> Column:
  value = expr(item["sql"])
  if item["kind"] == CATEGORY:
    return coalesce(value.cast("string"), lit("none"))
  return value.cast("double")


def feature_aliases(models: list[dict]) -> dict[tuple[str, str], str]:
  """(kind, SQL) -> column alias (_feature_0, _feature_1...), for every feature of `models`."""
  aliases: dict[tuple[str, str], str] = {}
  for model in models:
    for item in model["features"]:
      key = (item["kind"], item["sql"])
      if key not in aliases:
        aliases[key] = f"_feature_{len(aliases)}"
  return aliases


def score_batches(blobs, columns: dict[str, list[tuple[str, str, str]]], feature_columns: list[str]):
  """The mapInPandas function. `blobs`: a broadcast of version -> .cbm bytes;
  `columns`: version -> [(feature name, kind, alias)], in the model's order."""
  loaded = {}

  def model_for(version: str):
    if version not in loaded:
      from catboost import CatBoost

      loaded[version] = CatBoost().load_model(blob=blobs.value[version])
    return loaded[version]

  def score(batches):
    import numpy as np
    import pandas as pd

    for batch in batches:
      scores = np.full(len(batch), np.nan)
      for version, rows in batch.groupby("model_version").indices.items():
        frame = pd.DataFrame(index=range(len(rows)))
        for name, kind, alias in columns[version]:
          values = batch[alias].iloc[rows].reset_index(drop=True)
          frame[name] = values.astype(str) if kind == CATEGORY else values.astype(float)
        scores[rows] = model_for(version).predict(frame, prediction_type="RawFormulaVal")
      yield batch.drop(columns=feature_columns).assign(score=scores)

  return score


def catboost_priced(features: DataFrame, ranges: list[tuple[dict, str | None, str | None]]) -> DataFrame:
  """One region's runners priced by its CatBoost models (`ranges`: each model
  with the race dates it prices, models.date_ranges). Columns as model_odds'
  model_priced_by: the passthrough ones, model_version, in_sample, score."""
  models = [model for model, _, _ in ranges]
  missing = [model["version"] for model in models if not model.get("model_bytes")]
  if missing:
    raise ModelError(f"catboost models {missing} have no model_bytes (the job reads them from model_file)")

  aliases = feature_aliases(models)
  version = by_range(ranges, lambda model: lit(model["version"]))
  trained_to = by_range(ranges, lambda model: lit(model["trained_on"]["to"]).cast("date"))
  rows = features.withColumn("model_version", version).where(col("model_version").isNotNull())
  feature_columns = [feature_column({"kind": kind, "sql": sql}).alias(alias) for (kind, sql), alias in aliases.items()]
  rows = rows.select(
    *PASSTHROUGH,
    "model_version",
    (col("race_date") <= trained_to).alias("in_sample"),
    *feature_columns,
  )

  columns = {
    model["version"]: [(item["name"], item["kind"], aliases[(item["kind"], item["sql"])]) for item in model["features"]]
    for model in models
  }
  blobs = rows.sparkSession.sparkContext.broadcast({model["version"]: model["model_bytes"] for model in models})
  feature_names = list(aliases.values())
  kept = [field for field in rows.schema.fields if field.name not in feature_names]
  schema = StructType(kept + [StructField("score", DoubleType())])
  return rows.mapInPandas(score_batches(blobs, columns, feature_names), schema)
