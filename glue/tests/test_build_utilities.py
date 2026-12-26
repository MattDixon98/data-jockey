"""The building blocks the table modules share (build/utilities.py) and
build_all's wiring, on small hand-made frames: none of the fixture tables
are built."""

import pytest
from pyspark.sql.functions import col, count, to_date
from pyspark.sql.functions import sum as spark_sum

from conftest import CARD_FILES, MODEL, RACE_FILES
from data_jockey import build, raw_schemas


def _dated(spark, rows, schema):
  """A frame of rows whose last field is a 'YYYY-MM-DD' string, as race_date."""
  df = spark.createDataFrame(rows, f"{schema}, d STRING")
  return df.withColumn("race_date", to_date("d")).drop("d")


def test_latest_keeps_most_recent_copy(spark):
  df = spark.createDataFrame(
    [(1, "old", "2026-01-01"), (1, "new", "2026-02-01"), (2, "only", "2026-01-01")],
    "id INT, name STRING, d STRING",
  )
  result = {r.id: r.name for r in build.latest(df, ["id"], [col("d").desc()]).collect()}
  assert result == {1: "new", 2: "only"}


def _runs_and_wins():
  return {"runs": count("is_win"), "wins": spark_sum("is_win")}


def test_as_of_only_counts_earlier_days(spark):
  history = _dated(
    spark,
    [("a", 1, "2026-01-01"), ("a", 0, "2026-01-02"), ("a", 1, "2026-01-03"), ("b", 1, "2026-01-05")],
    "k STRING, is_win INT",
  )
  targets = _dated(
    spark,
    [("a", "2026-01-01"), ("a", "2026-01-03"), ("a", "2026-01-10"), ("b", "2026-01-05"), ("c", "2026-01-05")],
    "k STRING",
  )
  result = build.as_of(history, targets, ["k"], _runs_and_wins()).collect()
  totals = {(r.k, str(r.race_date)): (r.runs, r.wins) for r in result}
  assert totals == {
    ("a", "2026-01-01"): (0, None),  # nothing earlier
    ("a", "2026-01-03"): (2, 1),  # the 3rd itself doesn't count
    ("a", "2026-01-10"): (3, 2),  # earlier target rows don't count as runs
    ("b", "2026-01-05"): (0, None),  # same day only
    ("c", "2026-01-05"): (0, None),  # no history at all
  }


def test_as_of_with_days_counts_only_that_window(spark):
  history = _dated(spark, [("a", 1, "2026-01-01"), ("a", 1, "2026-01-08"), ("a", 0, "2026-01-09")], "k STRING, is_win INT")
  targets = _dated(spark, [("a", "2026-01-10")], "k STRING")
  (row,) = build.as_of(history, targets, ["k"], _runs_and_wins(), days=2).collect()
  assert (row.runs, row.wins) == (2, 1)  # the 8th and 9th; the 1st is outside the 2 days
  (row,) = build.as_of(history, targets, ["k"], _runs_and_wins()).collect()
  assert (row.runs, row.wins) == (3, 2)


def test_conform_rejects_missing_columns(spark, target_schemas):
  df = spark.createDataFrame([(1,)], "jockey_id BIGINT")
  with pytest.raises(ValueError, match="name"):
    build.conform(df, target_schemas["jockeys"])


# --- build_all -----------------------------------------------------------


def _build_without_running(spark, models=None):
  """build_all on the 2026-11-10 fixtures with a keep that runs nothing, and
  the frames it kept. Like a checkpoint it cuts the plan (an empty table with
  the same columns): uncut, every table carries the whole chain and analysing
  runner_features ran the 2 GB driver out of memory."""
  kept = []

  def keep(df):
    cut = spark.createDataFrame([], df.schema)
    kept.append(cut)
    return cut

  cards = raw_schemas.read_raw(spark, raw_schemas.RACECARD_MEETING, CARD_FILES)
  races = raw_schemas.read_raw(spark, raw_schemas.RACE, RACE_FILES)
  built = build.build_all(cards, races, models, keep=keep)
  spark.catalog.clearCache()  # build_all registers caches even though nothing ran
  return built, kept


def test_no_models_means_no_model_odds(spark):
  built, _ = _build_without_running(spark)
  assert "model_odds" not in built
  assert "runner_features" in built


def test_build_all_keeps_every_table_others_are_built_from(spark):
  built, kept = _build_without_running(spark, [MODEL])
  tables = ["horse_form", "races", "runners", "odds_snapshots", "odds_history", "runner_features", "model_odds", "model_value"]
  for name in tables:
    assert any(df is built[name] for df in kept), name
  # Plus the source run types races are built from, the prize levels
  # runner_features is built from, and the graded rows the scorecard and
  # calibration share.
  assert len(kept) == 11
