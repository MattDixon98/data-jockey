"""The training job's contest: the linear model against CatBoost, and both
against the current model.

1. Clean and split the rows (pipeline.prepare: warm-up, train, validate,
   test by date).
2. Each candidate is fitted on train (+ validate for its setting: the linear
   model's L2, CatBoost's number of trees) and scored on the test weeks:
   - linear: the conditional logit on INPUTS (pipeline.fit_and_test),
   - CatBoost: boosted trees on boosted.EXTENDED (boosted.fit_and_test).
3. The candidate with the lower test log-loss is the challenger.
4. The current model's kind and inputs (refitted on the same split, not its
   stored weights) are the baseline: the same as one of the candidates is
   usually the case, and then that candidate's own fit is used. The challenger
   is promoted unless the baseline scores better on the test weeks; the same
   kind and inputs tie, and the newer data wins.
5. The challenger is refitted on every usable race and published (promoted
   or not, as today): the linear model as its weights, CatBoost as a .cbm file
   next to its JSON (model_file, relative to the region's folder).

Model JSONs carry a `type`: "linear" (or none, older models) or "catboost".
Glue prices each kind its own way (glue data_jockey/build/model_odds.py).
"""

from __future__ import annotations

from dataclasses import dataclass

import numpy as np
import pandas as pd

from data_jockey_model import boosted, evaluate, pipeline
from data_jockey_model.boosted import BoostedTested, FeatureSet, Settings
from data_jockey_model.fit import Races
from data_jockey_model.pipeline import Split, Tested, _table, date_range, describe_difference, periods_table, scores_table

LINEAR, CATBOOST = "linear", "catboost"
MODEL_FOLDER = "models/"  # under the region's folder: <version>.cbm


def model_type(model: dict) -> str:
  return model.get("type", LINEAR)


@dataclass
class Entry:
  """One kind of model with its inputs, fitted on train + validate and scored on test."""

  kind: str
  spec: dict  # what makes two entries the same model: {"inputs": ...} or {"features": [...]}
  probs: np.ndarray
  scores: dict
  linear: Tested | None = None
  boosted: BoostedTested | None = None

  @property
  def label(self) -> str:
    return "Linear" if self.kind == LINEAR else "CatBoost"

  @property
  def feature_count(self) -> int:
    return len(self.spec["inputs"]) if self.kind == LINEAR else len(self.spec["features"])

  def same_model(self, kind: str, spec: dict) -> bool:
    return self.kind == kind and self.spec == spec


@dataclass
class ContestResult:
  model: dict
  report: str
  promote: bool
  model_file: bytes | None  # the .cbm for a CatBoost model, else None
  winner: Entry


def linear_spec(inputs: dict[str, str]) -> dict:
  return {"inputs": dict(inputs)}


def catboost_spec(features: FeatureSet) -> dict:
  return {"features": boosted.features_json(features)}


def spec_of(model: dict) -> tuple[str, dict]:
  """A saved model's kind and spec, comparable with an Entry's."""
  if model_type(model) == CATBOOST:
    return CATBOOST, {"features": [{k: item[k] for k in ("name", "sql", "kind")} for item in model["features"]]}
  return LINEAR, linear_spec({item["name"]: item["sql"] for item in model["inputs"]})


def numeric_and_categories(model: dict | None) -> tuple[dict[str, str], dict[str, str]]:
  """A saved model's numeric inputs and categories (name -> SQL), for the
  training query; none for no model."""
  if model is None:
    return {}, {}
  if model_type(model) == CATBOOST:
    features = boosted.features_from_json(model["features"])
    return features.numeric, features.categories
  return {item["name"]: item["sql"] for item in model["inputs"]}, {}


def linear_entry(split: Split, inputs: dict[str, str], aliases: dict[str, str]) -> tuple[Entry, Races]:
  tested, races = pipeline.fit_and_test(split, inputs, aliases)
  return Entry(LINEAR, linear_spec(inputs), tested.probs, tested.scores, linear=tested), races


def catboost_entry(
  split: Split,
  features: FeatureSet,
  aliases: dict[str, str],
  categories: dict[str, str],
  settings: Settings,
) -> Entry:
  tested = boosted.fit_and_test(split, features, aliases, categories, settings)
  return Entry(CATBOOST, catboost_spec(features), tested.probs, tested.scores, boosted=tested)


def fit_entry(
  kind: str,
  spec: dict,
  split: Split,
  aliases: dict[str, str],
  categories: dict[str, str],
  settings: Settings,
) -> Entry:
  if kind == CATBOOST:
    return catboost_entry(split, boosted.features_from_json(spec["features"]), aliases, categories, settings)
  entry, _ = linear_entry(split, spec["inputs"], aliases)
  return entry


def publish(
  entry: Entry,
  split: Split,
  aliases: dict[str, str],
  categories: dict[str, str],
  settings: Settings,
  version: str,
  region: str,
  created_at: str,
) -> tuple[dict, bytes | None]:
  """The entry refitted on every usable race: its model JSON (and .cbm bytes)."""
  everything = split.everything
  common = {
    "version": version,
    "type": entry.kind,
    "region": region,
    "created_at": created_at,
    "trained_on": date_range(everything),
  }
  test = {**date_range(split.test), **{k: v for k, v in entry.scores.items() if k != "calibration"}}

  if entry.kind == LINEAR:
    tested = entry.linear
    standardiser, weights = pipeline.fit_model(everything, tested.inputs, aliases, tested.l2)
    model = {**common, "l2": tested.l2, **pipeline.model_dict(tested.inputs, standardiser, weights), "test": test}
    return model, None

  tested = entry.boosted
  fitted = boosted.fit(everything, tested.features, aliases, categories, settings, tested.trees)
  model = {
    **common,
    "trees": tested.trees,
    "settings": {
      "depth": settings.depth,
      "learning_rate": settings.learning_rate,
      "l2_leaf_reg": settings.l2_leaf_reg,
      "seed": settings.seed,
    },
    "features": boosted.features_json(tested.features),
    "model_file": f"{MODEL_FOLDER}{version}.cbm",
    "test": test,
  }
  return model, boosted.model_bytes(fitted)


def train(
  raw_rows: pd.DataFrame,
  inputs: dict[str, str],
  features: FeatureSet,
  aliases: dict[str, str],
  categories: dict[str, str],
  current: dict | None,
  version: str,
  created_at: str,
  region: str = "UK_IRE",
  test_days: int = pipeline.TEST_DAYS,
  settings: Settings | None = None,
) -> ContestResult:
  """One region's contest (module docstring). `aliases` and `categories` must
  cover `inputs`, `features` and the current model's (numeric_and_categories)."""
  settings = settings or Settings()
  split = pipeline.prepare(raw_rows, test_days)

  linear, races = linear_entry(split, inputs, aliases)
  candidates = [linear, catboost_entry(split, features, aliases, categories, settings)]
  winner = min(candidates, key=lambda entry: entry.scores["log_loss"])

  baseline = None
  difference = None
  promote = True
  if current is not None:
    current_kind, current_spec = spec_of(current)
    baseline = next((entry for entry in candidates if entry.same_model(current_kind, current_spec)), None)
    if baseline is None:
      baseline = fit_entry(current_kind, current_spec, split, aliases, categories, settings)
    difference = evaluate.log_loss_difference(winner.probs, baseline.probs, races)
    promote = winner is baseline or difference["mean"] <= 0

  model, model_file = publish(winner, split, aliases, categories, settings, version, region, created_at)
  report = render_report(model, split, candidates, winner, current, baseline, difference, promote, settings)
  return ContestResult(model=model, report=report, promote=promote, model_file=model_file, winner=winner)


# --- Report -------------------------------------------------------------------


def render_report(
  model: dict,
  split: Split,
  candidates: list[Entry],
  winner: Entry,
  current: dict | None,
  baseline: Entry | None,
  difference: dict | None,
  promote: bool,
  settings: Settings,
) -> str:
  if current is None:
    decision = f"**Promoted**: first model ({winner.label}), nothing to beat."
  else:
    verdict = "**Promoted**" if promote else "**Not promoted**"
    if winner is baseline:
      reason = "the same kind and inputs as the current model, on newer data"
    else:
      reason = (
        f"test log-loss {winner.scores['log_loss']:.4f} vs {baseline.scores['log_loss']:.4f} for the current model's "
        f"kind and inputs ({current['version']}, {baseline.label}), refitted on the same weeks.\n\n"
        "Difference: " + describe_difference(difference, "the current model") + "."
      )
    decision = f"{verdict} ({winner.label}): {reason}"

  contest = _table(
    ["Candidate", "Features", "Setting", "Test log-loss", ""],
    [
      [
        entry.label,
        entry.feature_count,
        f"L2 {entry.linear.l2}" if entry.kind == LINEAR else f"{entry.boosted.trees} trees",
        f"{entry.scores['log_loss']:.4f}",
        "winner" if entry is winner else "",
      ]
      for entry in candidates
    ],
  )

  columns = [(entry.label, entry.scores) for entry in candidates]
  if baseline is not None and all(baseline is not entry for entry in candidates):
    columns.append(("Current model, refitted", baseline.scores))

  calibration_rows = [
    [band["band"], band["runners"], f"{band['predicted']:.1%}", f"{band['actual']:.1%}"]
    for band in winner.scores["calibration"]
  ]

  sections = [
    f"# Model {model['version']}, {model['region']}",
    decision,
    "## Contest\n\nEach candidate fitted on train + validate (its setting chosen on validate) and scored on the test weeks; "
    "the lower log-loss is published.\n\n" + contest,
    "## Data\n\n" + periods_table(split, model["trained_on"]),
    "## Test weeks\n\nLower log-loss is better. SP has its margin removed with Shin's method.\n\n" + scores_table(columns),
    f"## Calibration ({winner.label}, test weeks)\n\nRunners grouped by the probability the model gave them, and how often they won.\n\n"
    + _table(["Predicted", "Runners", "Average predicted", "Actually won"], calibration_rows),
  ]
  if winner.kind == LINEAR:
    sections.append("## Penalty (L2), chosen on the validation weeks\n\n" + pipeline.penalty_table(winner.linear))
    sections.append("## Weights (published)\n\n" + pipeline.weights_table(model))
  else:
    tested = winner.boosted
    sections.append(
      "## CatBoost\n\n"
      f"QuerySoftMax per race, depth {settings.depth}, learning rate {settings.learning_rate}, l2_leaf_reg {settings.l2_leaf_reg}; "
      f"{tested.trees} trees (early stopping on the validation weeks, log-loss {tested.validation_log_loss:.4f}). "
      f"Published as `{model['model_file']}`.\n\n"
      f"Feature importance (PredictionValuesChange, top 25 of {len(tested.importance)}, from the train + validate fit):\n\n"
      + _table(["Feature", "Share"], [[name, f"{share:.1%}"] for name, share in tested.importance[:25]])
    )
  return "\n\n".join(sections) + "\n"
