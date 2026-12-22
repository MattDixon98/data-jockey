import json

import numpy as np
import pandas as pd
import pytest

from conftest import TRUE_WEIGHTS, make_rows
from data_jockey_model import pipeline
from data_jockey_model.data import clean_races, input_aliases
from data_jockey_model.inputs import with_region_interactions
from data_jockey_model.run import changed_inputs


def _train(small_inputs, current=None, seed=2):
  aliases = input_aliases(small_inputs, {} if current is None else {i["name"]: i["sql"] for i in current["inputs"]})
  rows = make_rows(small_inputs, TRUE_WEIGHTS, aliases, seed=seed)
  return pipeline.train(rows, small_inputs, aliases, current, "2026-12-01", "2026-12-01T08:30:00+00:00")


def test_split_is_in_date_order_after_the_warm_up(small_inputs):
  aliases = input_aliases(small_inputs)
  rows = make_rows(small_inputs, TRUE_WEIGHTS, aliases)
  from data_jockey_model.data import clean_races
  split = pipeline.split_by_date(clean_races(rows))
  first = clean_races(rows)["race_date"].min()
  assert split.train["race_date"].min() >= first + np.timedelta64(pipeline.WARMUP_DAYS, "D")
  assert split.train["race_date"].max() < split.validate["race_date"].min()
  assert split.validate["race_date"].max() < split.test["race_date"].min()
  assert split.test["race_date"].nunique() == pipeline.TEST_DAYS


def test_first_model_is_promoted_and_learns_the_weights(small_inputs):
  result = _train(small_inputs)
  assert result.promote
  weights = {i["name"]: i["weight"] / i["std"] for i in result.model["inputs"]}
  assert abs(weights["a"] - 0.8) < 0.1
  assert abs(weights["b"] + 0.5) < 0.1
  assert abs(weights["c"]) < 0.1
  test = result.model["test"]
  assert test["log_loss"] < test["random_log_loss"]
  assert "Promoted" in result.report


def test_worse_current_model_is_replaced(small_inputs):
  current = _train(small_inputs).model
  for item in current["inputs"]:
    item["weight"] = -item["weight"]  # backwards
  result = _train(small_inputs, current=current, seed=3)
  assert result.promote


def test_better_current_model_is_kept(small_inputs):
  current = _train(small_inputs).model
  # A "candidate" that can't learn anything useful: inputs are pure noise.
  noise_inputs = {"n1": "noise_1", "n2": "noise_2", "n3": "noise_3"}
  aliases = input_aliases(noise_inputs, {i["name"]: i["sql"] for i in current["inputs"]})
  rows = make_rows(small_inputs, TRUE_WEIGHTS, aliases, seed=3)
  rng = np.random.default_rng(0)
  for sql in noise_inputs.values():
    rows[aliases[sql]] = rng.normal(size=len(rows))
  result = pipeline.train(rows, noise_inputs, aliases, current, "2027-01-01", "2027-01-01T08:30:00+00:00")
  assert not result.promote
  assert "Not promoted" in result.report


def test_model_json_round_trips(small_inputs):
  model = _train(small_inputs).model
  assert json.loads(json.dumps(model)) == model
  assert [i["name"] for i in model["inputs"]] == list(small_inputs)
  for item in model["inputs"]:
    assert set(item) == {"name", "sql", "mean", "std", "weight"}


def test_same_inputs_as_current_tie_and_promote(small_inputs):
  # The current model is refitted on the same weeks, not scored with its stored
  # weights, so identical inputs give identical test scores: a tie, which the
  # newer candidate wins.
  current = _train(small_inputs).model
  result = _train(small_inputs, current=current, seed=3)
  assert result.promote
  assert "+0.0000 ± 0.0000" in result.report
  assert "identical" in result.report
  assert "Current inputs, refitted" in result.report


def test_compare_finds_a_dropped_input_hurts(small_inputs):
  aliases = input_aliases(small_inputs)
  rows = make_rows(small_inputs, TRUE_WEIGHTS, aliases)
  variant = changed_inputs(small_inputs, {}, ["a"])
  comparison, report = pipeline.compare(rows, small_inputs, variant, aliases)
  difference = comparison.difference
  assert difference["mean"] > 2 * difference["se"]
  assert "worse, beyond noise" in report
  assert "- dropped `a`" in report


def test_compare_calls_a_useless_input_noise(small_inputs):
  # c's true weight is 0: dropping it changes nothing measurable.
  aliases = input_aliases(small_inputs)
  rows = make_rows(small_inputs, TRUE_WEIGHTS, aliases)
  variant = changed_inputs(small_inputs, {}, ["c"])
  comparison, report = pipeline.compare(rows, small_inputs, variant, aliases)
  assert abs(comparison.difference["mean"]) < 2 * comparison.difference["se"]
  assert "within noise" in report


def test_changed_inputs_adds_replaces_and_drops(small_inputs):
  variant = changed_inputs(small_inputs, {"b": "col_b * 2", "d": "col_d"}, ["c"])
  assert variant == {"a": "col_a", "b": "col_b * 2", "d": "col_d"}
  try:
    changed_inputs(small_inputs, {}, ["nope"])
  except ValueError as error:
    assert "nope" in str(error)
  else:
    raise AssertionError("dropping an unknown input should fail")


def _two_regions(small_inputs, aliases, other_weights):
  """UK_IRE rows from TRUE_WEIGHTS and USA rows, starting 60 days later, from
  `other_weights`; ids kept apart."""
  uk = make_rows(small_inputs, TRUE_WEIGHTS, aliases, seed=2)
  usa = make_rows(small_inputs, other_weights, aliases, days=120, seed=5)
  usa["race_date"] = (pd.to_datetime(usa["race_date"]) + pd.Timedelta(days=60)).dt.strftime("%Y-%m-%d")
  usa["race_id"] += 1_000_000
  usa["ride_id"] += 10_000_000
  uk["region"] = "UK_IRE"
  usa["region"] = "USA"
  return pd.concat([uk, usa], ignore_index=True)


def test_each_region_gets_its_own_warm_up(small_inputs):
  aliases = input_aliases(small_inputs)
  rows = clean_races(_two_regions(small_inputs, aliases, TRUE_WEIGHTS))
  split = pipeline.split_by_date(rows, test_days=42)
  for region in ("UK_IRE", "USA"):
    first = rows.loc[rows["region"] == region, "race_date"].min()
    train = split.only(region).train
    assert train["race_date"].min() == first + pd.Timedelta(days=pipeline.WARMUP_DAYS)
  assert split.test["race_date"].nunique() == 42


def split_races(rows, region):
  test = pipeline.prepare(rows, test_days=42).only(region).test
  return test["race_id"].nunique()


def test_region_trial_scores_each_region_with_both_models(small_inputs):
  # The US weighs `a` differently: the pooled model needs its interaction.
  pooled_inputs = with_region_interactions(small_inputs, ["a"], "USA")
  assert pooled_inputs["a_x_usa"] == "(col_a) * CASE WHEN region = 'USA' THEN 1 ELSE 0 END"
  aliases = input_aliases(small_inputs, pooled_inputs)
  rows = _two_regions(small_inputs, aliases, [0.2, -0.5, 0.0])
  usa = rows["region"] == "USA"
  rows[aliases[pooled_inputs["a_x_usa"]]] = rows[aliases["col_a"]] * usa

  results, pooled, report = pipeline.region_trial(rows, small_inputs, pooled_inputs, aliases, test_days=42)
  assert [r.region for r in results] == ["UK_IRE", "USA"]
  for r in results:
    assert r.difference["races"] == r.separate.scores["races"] == r.pooled_scores["races"]
    assert r.separate.scores["races"] == split_races(rows, r.region)
  # The interaction carries the US's smaller slope for `a`.
  weights = {i["name"]: i["weight"] / i["std"] for i in pooled.model["inputs"]}
  assert weights["a"] > 0.4
  assert weights["a_x_usa"] < -0.2
  assert "**USA**" in report and "`a_x_usa`" in report


def test_region_interactions_reject_unknown_inputs(small_inputs):
  with pytest.raises(ValueError, match="unknown inputs: z"):
    with_region_interactions(small_inputs, ["z"], "USA")
