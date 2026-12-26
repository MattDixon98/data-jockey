import numpy as np
import pandas as pd
import pytest

from conftest import FAST, TRUE_WEIGHTS, interaction_winners, make_rows, redraw_winners
from data_jockey_model import pipeline
from data_jockey_model.data import category_aliases, input_aliases, snapshot_query, training_query

pytest.importorskip("catboost")

from data_jockey_model import boosted  # noqa: E402


def _trial(small_inputs, rows, aliases, categories=None, sets=None):
  split = pipeline.prepare(rows)
  linear, races = pipeline.fit_and_test(split, small_inputs, aliases)
  results = boosted.trial(split, linear, races, aliases, categories or {}, FAST, sets)
  return split, linear, results


def test_category_columns_in_the_query():
  sql = training_query("db", {"rating_diff": "x0"}, categories=category_aliases({"jockey": "jockey_id"}))
  assert "COALESCE(CAST(jockey_id AS VARCHAR), 'none') AS c0" in sql
  assert "CAST(rating_diff AS DOUBLE) AS x0" in sql


def test_feature_frame_names_columns_and_keeps_missing_values():
  rows = pd.DataFrame({"x0": [1.0, np.nan], "c0": [123, np.nan]})
  features = boosted.FeatureSet("t", {"a": "col_a"}, {"jockey": "jockey_id"})
  frame = boosted.feature_frame(rows, features, {"col_a": "x0"}, {"jockey_id": "c0"})
  assert list(frame.columns) == ["a", "jockey"]
  assert np.isnan(frame["a"].iloc[1])
  assert frame["jockey"].tolist() == ["123", "none"]


def test_extended_set_adds_no_duplicate_inputs():
  inputs, extended = boosted.feature_sets()
  assert set(inputs.numeric) < set(extended.numeric)
  assert len(set(extended.numeric.values())) == len(extended.numeric)
  assert extended.categories == boosted.CATEGORIES


def test_probabilities_add_up_per_race_and_beat_random(small_inputs):
  aliases = input_aliases(small_inputs)
  rows = make_rows(small_inputs, TRUE_WEIGHTS, aliases)
  _, linear, [result] = _trial(small_inputs, rows, aliases, sets=[boosted.FeatureSet("inputs", small_inputs)])

  starts = np.flatnonzero(np.r_[True, np.diff(pipeline.prepare(rows).test["race_id"].to_numpy()) != 0])
  assert np.allclose(np.add.reduceat(result.boosted.probs, starts), 1.0)
  scores = result.boosted.scores
  assert scores["log_loss"] < scores["random_log_loss"] - 0.05
  # On a truly linear world the linear model should be at least as good.
  assert result.difference["mean"] > -2 * result.difference["se"]
  assert result.boosted.trees >= 1
  assert {name for name, _ in result.boosted.importance} == set(small_inputs)


def test_trees_beat_the_linear_model_on_an_interaction(small_inputs):
  aliases = input_aliases(small_inputs)
  rows = make_rows(small_inputs, TRUE_WEIGHTS, aliases)
  rows = interaction_winners(rows, aliases)

  split, linear, [result] = _trial(small_inputs, rows, aliases, sets=[boosted.FeatureSet("inputs", small_inputs)])
  assert result.difference["mean"] < -3 * result.difference["se"]
  report = boosted.render_trial(split, linear, [result], FAST)
  assert "better, beyond noise" in report
  assert "CatBoost, inputs" in report


def test_categories_are_learnt(small_inputs):
  aliases = input_aliases(small_inputs)
  rows = make_rows(small_inputs, TRUE_WEIGHTS, aliases)
  # Ten jockeys; two of them win far more than their inputs say.
  rng = np.random.default_rng(3)
  jockey = rng.integers(0, 10, size=len(rows))
  rows["c0"] = np.where(jockey == 9, "none", jockey.astype(str))
  rows = redraw_winners(rows, np.where(np.isin(jockey, [1, 2]), 1.5, 0.0))
  categories = category_aliases({"jockey": "jockey_id"})

  sets = [boosted.FeatureSet("with jockey", small_inputs, {"jockey": "jockey_id"})]
  _, _, [result] = _trial(small_inputs, rows, aliases, categories, sets)
  assert result.boosted.importance[0][0] == "jockey"
  assert result.difference["mean"] < -3 * result.difference["se"]


def test_test_end_moves_the_test_weeks_earlier(small_inputs):
  aliases = input_aliases(small_inputs)
  rows = make_rows(small_inputs, TRUE_WEIGHTS, aliases)
  split = pipeline.prepare(rows, test_days=28, test_end=pd.Timestamp("2026-12-01").date())
  assert split.test["race_date"].max() == pd.Timestamp("2026-12-01")
  assert split.test["race_date"].min() == pd.Timestamp("2026-11-04")


def test_snapshot_query_reads_one_snapshot_of_the_test_weeks():
  sql = snapshot_query(
    "db", {"rating_diff": "x0"}, category_aliases({"jockey": "jockey_id"}), "t-1",
    pd.Timestamp("2026-10-01"), pd.Timestamp("2026-12-23"),
  )
  assert "snapshot = 't-1'" in sql
  assert "BETWEEN DATE '2026-10-01' AND DATE '2026-12-23'" in sql
  assert "COALESCE(CAST(jockey_id AS VARCHAR), 'none') AS c0" in sql


def test_snapshot_check_scores_the_same_models_on_the_snapshot_rows(small_inputs):
  aliases = input_aliases(small_inputs)
  rows = make_rows(small_inputs, TRUE_WEIGHTS, aliases)
  split, linear, results = _trial(small_inputs, rows, aliases, sets=[boosted.FeatureSet("inputs", small_inputs)])

  # The snapshot: every test runner, plus a non-runner (dropped: no past row),
  # one race missing a runner (left out), and one input a bit off.
  snapshot = split.test.drop(columns=["finish_position", "is_winner", "sp_decimal"]).copy()
  snapshot["race_date"] = snapshot["race_date"].dt.strftime("%Y-%m-%d")
  missing_race = snapshot["race_id"].iloc[0]
  snapshot = snapshot.iloc[1:]
  extra = snapshot.iloc[[0]].assign(ride_id=-1)
  snapshot = pd.concat([snapshot, extra], ignore_index=True)
  column = aliases["col_a"]
  noise = np.random.default_rng(9).normal(scale=0.5, size=len(snapshot))
  snapshot[column] = snapshot[column] + noise

  check = boosted.snapshot_check(split, linear, results, snapshot, "t-1", aliases, {})
  assert check.test_races == split.test["race_id"].nunique()
  assert check.races == check.test_races - 1
  assert [item.label for item in check.scores] == ["Linear", "CatBoost, inputs"]
  # Noisier inputs: both models do worse than on the finished race's rows.
  assert all(item.snapshot > item.past for item in check.scores)
  assert len(check.differences) == len(results)

  report = boosted.render_trial(split, linear, results, FAST, [check])
  assert "## Scored from the t-1 snapshot" in report
  assert missing_race not in boosted.snapshot_rows(split, snapshot)[0]["race_id"].to_numpy()
