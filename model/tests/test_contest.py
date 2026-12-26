"""The training job's contest (contest.py): linear vs CatBoost on synthetic
races, the winner against the current model."""

import json

import numpy as np
import pytest

from conftest import FAST, TRUE_WEIGHTS, interaction_winners, make_rows
from data_jockey_model import boosted, contest, pipeline
from data_jockey_model.boosted import FeatureSet
from data_jockey_model.data import clean_races, input_aliases

pytest.importorskip("catboost")

VERSION, CREATED_AT = "2026-12-01", "2026-12-01T08:30:00+00:00"


def _rows(small_inputs, aliases, seed=2, interaction=False):
  rows = make_rows(small_inputs, TRUE_WEIGHTS, aliases, seed=seed)
  return interaction_winners(rows, aliases) if interaction else rows


def _train(small_inputs, rows, aliases, current=None, features=None, inputs=None):
  features = features or FeatureSet("small", small_inputs)
  return contest.train(
    rows, inputs or small_inputs, features, aliases, {}, current, VERSION, CREATED_AT, settings=FAST,
  )


def test_first_model_is_the_better_candidate(small_inputs):
  aliases = input_aliases(small_inputs)
  result = _train(small_inputs, _rows(small_inputs, aliases), aliases)
  assert result.promote
  assert "Promoted" in result.report and "first model" in result.report
  # The winner is the candidate with the lower test log-loss, both listed.
  assert "## Contest" in result.report and "| Linear |" in result.report and "| CatBoost |" in result.report
  assert result.model["type"] == result.winner.kind
  test = result.model["test"]
  assert test["log_loss"] < test["random_log_loss"]


def test_linear_wins_a_linear_world(small_inputs):
  aliases = input_aliases(small_inputs)
  result = _train(small_inputs, _rows(small_inputs, aliases), aliases)
  assert result.winner.kind == contest.LINEAR
  assert result.model_file is None
  assert [i["name"] for i in result.model["inputs"]] == list(small_inputs)
  for item in result.model["inputs"]:
    assert set(item) == {"name", "sql", "mean", "std", "weight"}
  assert "## Weights (published)" in result.report


def test_catboost_wins_an_interaction_and_publishes_its_trees(small_inputs):
  aliases = input_aliases(small_inputs)
  rows = _rows(small_inputs, aliases, interaction=True)
  result = _train(small_inputs, rows, aliases)
  assert result.winner.kind == contest.CATBOOST
  model = result.model
  assert json.loads(json.dumps(model)) == model
  assert model["type"] == "catboost"
  assert model["model_file"] == f"models/{VERSION}.cbm"
  assert model["features"] == [{"name": n, "sql": s, "kind": "number"} for n, s in small_inputs.items()]
  assert model["trees"] == result.winner.boosted.trees
  assert "inputs" not in model

  # The published trees load and price the races (refitted on every race, so
  # they score the test weeks at least as well as the train + validate fit).
  loaded = boosted.load_model(result.model_file)
  test = pipeline.prepare(rows).test
  features = boosted.features_from_json(model["features"])
  probs = boosted.predict_probabilities(loaded, test, features, aliases, {})
  races = boosted.races_of(test, aliases)
  assert np.allclose(np.add.reduceat(probs, races.starts), 1.0)
  assert -np.log(probs[races.winner_rows]).mean() <= result.winner.scores["log_loss"] + 1e-9


def test_better_current_model_is_kept(small_inputs):
  aliases = input_aliases(small_inputs)
  current = _train(small_inputs, _rows(small_inputs, aliases), aliases).model
  # Candidates that can't learn anything useful: their inputs are pure noise.
  noise = {"n1": "noise_1", "n2": "noise_2", "n3": "noise_3"}
  aliases = input_aliases(noise, small_inputs)
  rows = make_rows(small_inputs, TRUE_WEIGHTS, aliases, seed=3)
  rng = np.random.default_rng(0)
  for sql in noise.values():
    rows[aliases[sql]] = rng.normal(size=len(rows))
  result = _train(small_inputs, rows, aliases, current, FeatureSet("noise", noise), inputs=noise)
  assert not result.promote
  assert "Not promoted" in result.report
  assert "Current model, refitted" in result.report


def test_same_kind_and_inputs_as_current_tie_and_promote(small_inputs):
  # The current model is refitted on the same weeks, not scored with its stored
  # weights: the same kind and inputs are the same entry, which the newer data wins.
  aliases = input_aliases(small_inputs)
  for interaction in (False, True):
    rows = _rows(small_inputs, aliases, interaction=interaction)
    current = _train(small_inputs, rows, aliases).model
    result = _train(small_inputs, _rows(small_inputs, aliases, seed=3, interaction=interaction), aliases, current)
    assert result.model["type"] == current["type"]
    assert result.promote
    assert "same kind and inputs as the current model" in result.report


def test_catboost_beats_a_linear_current_model(small_inputs):
  aliases = input_aliases(small_inputs)
  current = _train(small_inputs, _rows(small_inputs, aliases), aliases).model
  assert current["type"] == "linear"
  result = _train(small_inputs, _rows(small_inputs, aliases, seed=3, interaction=True), aliases, current)
  assert result.winner.kind == contest.CATBOOST
  assert result.promote
  assert "better, beyond noise" in result.report


def test_a_current_catboost_model_with_other_features_is_refitted(small_inputs):
  aliases = input_aliases(small_inputs)
  rows = _rows(small_inputs, aliases, interaction=True)
  current = _train(small_inputs, rows, aliases).model
  # The current model only had col_a: it's refitted as it was, and loses.
  current["features"] = current["features"][:1]
  result = _train(small_inputs, _rows(small_inputs, aliases, seed=3, interaction=True), aliases, current)
  assert result.promote
  assert "Current model, refitted" in result.report


def test_spec_and_columns_of_saved_models():
  linear = {"inputs": [{"name": "a", "sql": "col_a", "mean": 0, "std": 1, "weight": 1}]}
  assert contest.spec_of(linear) == ("linear", {"inputs": {"a": "col_a"}})
  assert contest.numeric_and_categories(linear) == ({"a": "col_a"}, {})
  catboost = {
    "type": "catboost",
    "features": [{"name": "a", "sql": "col_a", "kind": "number"}, {"name": "j", "sql": "jockey_id", "kind": "category"}],
  }
  assert contest.spec_of(catboost) == ("catboost", {"features": catboost["features"]})
  assert contest.numeric_and_categories(catboost) == ({"a": "col_a"}, {"j": "jockey_id"})
  assert contest.numeric_and_categories(None) == ({}, {})


def test_clean_rows_have_winners(small_inputs):
  aliases = input_aliases(small_inputs)
  rows = clean_races(_rows(small_inputs, aliases, interaction=True))
  assert (rows.groupby("race_id")["is_winner"].sum() == 1).all()
