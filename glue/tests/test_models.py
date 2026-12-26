"""Checking model files and choosing which model prices which race."""

import copy
import json

import pytest

from conftest import FIXTURES, LIVE_MODEL_FOLDERS, LIVE_MODEL_REGIONS
from data_jockey.conversions import MODEL_REGIONS
from data_jockey.models import (
  MODEL_FOLDERS,
  ModelError,
  by_region,
  check_blend,
  check_model,
  date_ranges,
  model_type,
  model_region,
  usable_models,
)

MODEL = json.loads((FIXTURES / "model" / "2026-11-13.json").read_text())


def _model(version, trained_to):
  model = copy.deepcopy(MODEL)
  model["version"] = version
  model["trained_on"]["to"] = trained_to
  return model


def test_real_model_passes():
  assert check_model(MODEL, "fixture") is MODEL


@pytest.mark.parametrize(
  "break_it, message",
  [
    (lambda m: m.pop("inputs"), "missing ['inputs']"),
    (lambda m: m["trained_on"].pop("to"), "no 'to' date"),
    (lambda m: m.update(inputs=[]), "no inputs"),
    (lambda m: m["inputs"][0].pop("weight"), "missing ['weight']"),
    (lambda m: m["inputs"][0].update(std=0.0), "std 0.0"),
    (lambda m: m.update(region="HK"), "unknown region 'HK'"),
  ],
)
def test_broken_models_say_what_is_wrong(break_it, message):
  model = copy.deepcopy(MODEL)
  break_it(model)
  with pytest.raises(ModelError, match="s3://bucket/model/x.json") as error:
    check_model(model, "s3://bucket/model/x.json")
  assert message in str(error.value)


CATBOOST_MODEL = {
  "version": "2026-12-28",
  "type": "catboost",
  "trained_on": {"from": "2023-08-11", "to": "2026-12-27"},
  "features": [
    {"name": "rating_diff", "sql": "rating_diff", "kind": "number"},
    {"name": "jockey", "sql": "jockey_id", "kind": "category"},
  ],
  "model_file": "models/2026-12-28.cbm",
}


def test_catboost_model_passes_and_old_models_are_linear():
  assert check_model(CATBOOST_MODEL, "fixture") is CATBOOST_MODEL
  assert model_type(CATBOOST_MODEL) == "catboost"
  assert model_type(MODEL) == "linear"


@pytest.mark.parametrize(
  "break_it, message",
  [
    (lambda m: m.pop("model_file"), "needs 'model_file'"),
    (lambda m: m.update(features=[]), "needs 'features'"),
    (lambda m: m["features"][0].pop("sql"), "missing ['sql']"),
    (lambda m: m["features"][1].update(kind="text"), "kind 'text'"),
    (lambda m: m.update(type="forest"), "unknown type 'forest'"),
  ],
)
def test_broken_catboost_models_say_what_is_wrong(break_it, message):
  model = copy.deepcopy(CATBOOST_MODEL)
  break_it(model)
  with pytest.raises(ModelError, match="s3://bucket/model/x.json") as error:
    check_model(model, "s3://bucket/model/x.json")
  assert message in str(error.value)


def test_no_models_points_at_the_training_job():
  with pytest.raises(ModelError, match="data-jockey-train-model"):
    usable_models({})


def test_current_json_and_its_promoted_copy_count_once():
  latest = _model("2026-12-01", "2026-11-30")
  models = usable_models({
    "model/current.json": latest,
    "model/promoted/2026-12-01.json": latest,
    "model/promoted/2026-11-13.json": MODEL,
  })
  assert [m["version"] for m in models] == ["2026-11-13", "2026-12-01"]


def test_regions_trained_the_same_day_are_both_kept():
  uk = _model("2026-12-21", "2026-12-20")
  usa = {**_model("2026-12-21", "2026-12-21"), "region": "USA"}
  models = usable_models({
    "model/current.json": uk,
    "model/usa/current.json": usa,
    "model/usa/promoted/2026-12-21.json": usa,
    "model/promoted/2026-11-13.json": MODEL,
  })
  assert [(model_region(m), m["version"]) for m in models] == [
    ("UK_IRE", "2026-11-13"), ("UK_IRE", "2026-12-21"), ("USA", "2026-12-21"),
  ]
  grouped = by_region(models)
  assert [m["version"] for m in grouped["UK_IRE"]] == ["2026-11-13", "2026-12-21"]
  assert [m["version"] for m in grouped["USA"]] == ["2026-12-21"]


def test_a_model_without_a_region_is_uk_ire():
  assert "region" not in MODEL
  assert model_region(MODEL) == "UK_IRE"


def test_every_modelled_region_has_a_model_folder():
  assert set(MODEL_FOLDERS) == set(MODEL_REGIONS)


def test_only_uk_ire_is_live():
  assert set(LIVE_MODEL_REGIONS) == set(LIVE_MODEL_FOLDERS) == {"UK_IRE"}


def test_date_ranges_hand_over_when_training_ends():
  first, second, third = _model("a", "2026-11-12"), _model("b", "2026-11-30"), _model("c", "2026-12-31")
  ranges = [(m["version"], after, up_to) for m, after, up_to in date_ranges([first, second, third])]
  assert ranges == [
    ("a", None, "2026-11-30"),  # everything up to the day b's training ends
    ("b", "2026-11-30", "2026-12-31"),
    ("c", "2026-12-31", None),
  ]


def test_single_model_prices_everything():
  assert [(after, up_to) for _, after, up_to in date_ranges([MODEL])] == [(None, None)]


BLEND = {
  "version": "2026-12-15",
  "markets": {
    "forecast": {"model_weight": 0.48, "market_weight": 0.61},
    "SP": {"model_weight": 0.0, "market_weight": 1.0},
  },
}


def test_blend_passes():
  assert check_blend(copy.deepcopy(BLEND), "s3://bucket/model/blend.json") == BLEND


@pytest.mark.parametrize(
  "break_it, message",
  [
    (lambda b: b.pop("version"), "missing 'version'"),
    (lambda b: b.update(markets={}), "no markets"),
    (lambda b: b["markets"].update(tote={"model_weight": 1, "market_weight": 1}), "unknown market 'tote'"),
    (lambda b: b["markets"]["SP"].pop("market_weight"), "SP has no number for 'market_weight'"),
    (lambda b: b["markets"]["forecast"].update(model_weight="0.5"), "forecast has no number for 'model_weight'"),
  ],
)
def test_broken_blend_says_what_is_wrong(break_it, message):
  blend = copy.deepcopy(BLEND)
  break_it(blend)
  with pytest.raises(ModelError, match="blend.json") as error:
    check_blend(blend, "s3://bucket/model/blend.json")
  assert message in str(error.value)
