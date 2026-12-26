import numpy as np
import pandas as pd
import pytest

from conftest import TRUE_WEIGHTS, make_rows
from data_jockey_model import pipeline
from data_jockey_model.data import clean_races, input_aliases
from data_jockey_model.inputs import with_region_interactions
from data_jockey_model.run import changed_inputs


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
