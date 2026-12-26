"""Gradient-boosted trees (CatBoost) against the conditional logit: an offline
trial only (scripts/train_local.py --trial-catboost), nothing is published.

The loss is CatBoost's QuerySoftMax with each race as a group: every runner
gets a score from the trees and a race's win probabilities are the softmax of
its runners' scores, the same shape as the linear model (fit.py), so both are
judged on the same per-race log-loss. Plain Logloss would treat every runner
on its own and its probabilities wouldn't add up to 1 in a race.

The same date split as pipeline.py:
1. Fit on train, stopping on the validate weeks (early stopping picks the
   number of trees, the trees' counterpart of choosing the L2 penalty).
2. Refit on train + validate with that many trees and score the test weeks.
3. The linear model (INPUTS) goes through its own steps on the same split,
   and every test race is scored by both (paired difference, with SE).

Two feature sets: the linear model's inputs as they are, and an extended set
that adds what a linear model can't use well: race-level context (field size,
handicap, race type, going, distance; in a tree they can change how runner
inputs count, where in a linear score they cancel), the runner_features
columns tried and left out of the linear model (inputs.py docstring), and the
jockey and trainer ids as categories (CatBoost's ordered target statistics,
with has_time so each row only learns from earlier rows).

catboost is imported inside the functions: the training job's package
doesn't need it.
"""

from __future__ import annotations

from dataclasses import dataclass, field

import numpy as np
import pandas as pd

from data_jockey_model import evaluate
from data_jockey_model.data import to_races
from data_jockey_model.fit import Races, log_softmax_by_race
from data_jockey_model.inputs import HANDICAP, INPUTS, flag
from data_jockey_model.pipeline import Split, Tested, _table, describe_difference, periods_table, scores_table

# runner_features columns the linear model doesn't use (or uses transformed:
# a tree only cares about order, so ln(1 + x) of a column adds nothing).
EXTRA_NUMERIC: dict[str, str] = {
  # Race context
  "field_size": "field_size",
  "field_rated": "field_rated",
  "has_handicap": HANDICAP,
  "prize_level": "prize_level",  # NULL if unknown: CatBoost handles missing values
  "official_rating": "official_rating",
  "weight_lbs": "weight_lbs",
  # Form in the same code
  "code_runs": "code_runs",
  "code_last_form": "code_last_form",
  "code_recent_form": "code_recent_form",
  # Connections' recent form
  "jockey_rides": "jockey_rides",
  "jockey_win_rate_14d": "jockey_win_rate_14d",
  "jockey_win_rate_30d": "jockey_win_rate_30d",
  "trainer_runs": "trainer_runs",
  "trainer_win_rate_14d": "trainer_win_rate_14d",
  "trainer_win_rate_30d": "trainer_win_rate_30d",
  "jockey_upgrade": "jockey_upgrade",
  "trainer_upgrade": "trainer_upgrade",
  "jockey_changed": flag("jockey_changed"),
  "trainer_changed": flag("trainer_changed"),
  # Draw
  "has_draw": flag("has_draw"),
  "draw_position": "draw_position",
  "draw_bias": "draw_bias",
  # The source's insights
  "first_time_headgear": flag("first_time_headgear"),
  "wind_surgery": flag("wind_surgery"),
  "ahead_of_handicapper": flag("ahead_of_handicapper"),
  "hot_jockey": flag("hot_jockey"),
  "hot_trainer": flag("hot_trainer"),
  "travellers_check": flag("travellers_check"),
  "headgear_on": flag("headgear_on"),
  "headgear_off": flag("headgear_off"),
  # Last runs
  "last_beaten_lengths": "last_beaten_lengths",
  "last_trouble": flag("last_trouble"),
  "recent_trouble_runs": "recent_trouble_runs",
  "last_sp_prob": "last_sp_prob",
  "horse_places": "horse_places",
  "type_runs": "type_runs",
  "course_runs": "course_runs",
  "distance_runs": "distance_runs",
  "going_runs": "going_runs",
  # Ratings and speed
  "has_winning_mark": flag("has_winning_mark"),
  "winning_mark_gap": "winning_mark_gap",
  "has_speed_figure": flag("has_speed_figure"),
  "speed_diff": "speed_diff",
  "last_speed_diff": "last_speed_diff",
  # Pace
  "recent_run_style": "recent_run_style",
  "led_share": "led_share",
  "other_leaders": "other_leaders",
}

# Text columns, NULL as 'none' (data.training_query).
CATEGORIES: dict[str, str] = {
  "jockey": "jockey_id",
  "trainer": "trainer_id",
  "race_type": "race_type",
  "distance_band": "distance_band",
  "going_group": "going_group",
}


@dataclass(frozen=True)
class FeatureSet:
  label: str
  numeric: dict[str, str]  # name -> SQL, cast to DOUBLE
  categories: dict[str, str] = field(default_factory=dict)  # name -> SQL, as text

  @property
  def names(self) -> list[str]:
    return list(self.numeric) + list(self.categories)


# The training job's CatBoost candidate (contest.py).
EXTENDED = FeatureSet(
  "Extended",
  {**INPUTS, **{name: sql for name, sql in EXTRA_NUMERIC.items() if sql not in INPUTS.values()}},
  dict(CATEGORIES),
)

NUMBER, CATEGORY = "number", "category"


def feature_sets() -> list[FeatureSet]:
  """The trial's sets: the linear model's inputs, then EXTENDED."""
  return [FeatureSet("Linear model's inputs", dict(INPUTS)), EXTENDED]


def features_json(features: FeatureSet) -> list[dict]:
  """The model JSON's features, in the order the model takes its columns
  (numbers, then categories). Glue computes each from runner_features: a
  number as CAST(sql AS DOUBLE), a category as text, NULL as 'none'."""
  return (
    [{"name": name, "sql": sql, "kind": NUMBER} for name, sql in features.numeric.items()]
    + [{"name": name, "sql": sql, "kind": CATEGORY} for name, sql in features.categories.items()]
  )


def features_from_json(items: list[dict], label: str = "CatBoost") -> FeatureSet:
  numeric = {item["name"]: item["sql"] for item in items if item["kind"] == NUMBER}
  categories = {item["name"]: item["sql"] for item in items if item["kind"] == CATEGORY}
  return FeatureSet(label, numeric, categories)


@dataclass(frozen=True)
class Settings:
  depth: int = 6
  learning_rate: float = 0.05
  l2_leaf_reg: float = 3.0
  max_trees: int = 3000
  early_stopping: int = 200  # trees without a better validation score before stopping
  seed: int = 0
  threads: int = -1  # every core


@dataclass
class BoostedTested:
  """One feature set fitted on train + validate and scored on test."""

  features: FeatureSet
  trees: int
  validation_log_loss: float
  probs: np.ndarray
  scores: dict
  importance: list[tuple[str, float]]  # (feature, share of PredictionValuesChange), largest first
  model: object = None  # the fitted CatBoost model (snapshot_check scores it again)


@dataclass
class TrialResult:
  boosted: BoostedTested
  difference: dict  # boosted minus linear
  mixed_scores: dict  # 50/50 mix of linear and boosted
  mixed_difference: dict  # mix minus linear


def category_text(values: pd.Series) -> pd.Series:
  """Ids and labels as text, missing as 'none'; ids pandas read as floats
  (123.0) back to integers first."""
  if pd.api.types.is_float_dtype(values) and (values.dropna() % 1 == 0).all():
    values = values.astype("Int64")
  return values.astype(object).where(values.notna(), "none").astype(str)


def feature_frame(rows: pd.DataFrame, features: FeatureSet, aliases: dict[str, str], categories: dict[str, str]) -> pd.DataFrame:
  """The model's columns, named by feature: numbers as floats (NaN = missing),
  categories as text."""
  frame = pd.DataFrame(index=rows.index)
  for name, sql in features.numeric.items():
    frame[name] = rows[aliases[sql]].astype(float)
  for name, sql in features.categories.items():
    frame[name] = category_text(rows[categories[sql]])
  return frame


def make_pool(rows: pd.DataFrame, features: FeatureSet, aliases: dict[str, str], categories: dict[str, str]):
  """A CatBoost Pool: label 1 for the winner, grouped by race (rows from
  clean_races: in date order, each race's runners together)."""
  from catboost import Pool

  return Pool(
    data=feature_frame(rows, features, aliases, categories),
    label=rows["is_winner"].astype(float).to_numpy(),
    group_id=rows["race_id"].to_numpy(),
    cat_features=list(features.categories),
  )


def params(settings: Settings, trees: int) -> dict:
  return {
    "loss_function": "QuerySoftMax",
    "eval_metric": "QuerySoftMax",
    "iterations": trees,
    "depth": settings.depth,
    "learning_rate": settings.learning_rate,
    "l2_leaf_reg": settings.l2_leaf_reg,
    "random_seed": settings.seed,
    "thread_count": settings.threads,
    # Rows are in date order: target statistics for the categories only use earlier rows.
    "has_time": True,
    "allow_writing_files": False,
    "verbose": False,
  }


def race_probabilities(model, pool, races: Races) -> np.ndarray:
  scores = model.predict(pool, prediction_type="RawFormulaVal")
  return np.exp(log_softmax_by_race(np.asarray(scores, dtype=float), races))


def races_of(rows: pd.DataFrame, aliases: dict[str, str]) -> Races:
  """Race layout (starts, winners) of clean rows, without any inputs."""
  return to_races(rows, {}, aliases)


def fit(rows: pd.DataFrame, features: FeatureSet, aliases: dict[str, str], categories: dict[str, str], settings: Settings, trees: int):
  """A CatBoost model with a set number of trees, on every row given."""
  from catboost import CatBoost

  model = CatBoost(params(settings, trees))
  model.fit(make_pool(rows, features, aliases, categories))
  return model


def model_bytes(model) -> bytes:
  """The model in CatBoost's own format (.cbm), as Glue loads it
  (CatBoost().load_model(blob=...))."""
  import os
  import tempfile

  handle, path = tempfile.mkstemp(suffix=".cbm")
  os.close(handle)
  try:
    model.save_model(path, format="cbm")
    with open(path, "rb") as file:
      return file.read()
  finally:
    os.remove(path)


def load_model(blob: bytes):
  from catboost import CatBoost

  return CatBoost().load_model(blob=blob)


def predict_probabilities(model, rows: pd.DataFrame, features: FeatureSet, aliases: dict[str, str], categories: dict[str, str]) -> np.ndarray:
  """Win probabilities for clean rows, exactly as Glue will score them:
  CatBoost's raw score, softmax per race."""
  return race_probabilities(model, make_pool(rows, features, aliases, categories), races_of(rows, aliases))


def fit_and_test(
  split: Split,
  features: FeatureSet,
  aliases: dict[str, str],
  categories: dict[str, str],
  settings: Settings,
) -> BoostedTested:
  from catboost import CatBoost

  train_pool = make_pool(split.train, features, aliases, categories)
  validate_pool = make_pool(split.validate, features, aliases, categories)
  stopped = CatBoost(params(settings, settings.max_trees))
  stopped.fit(train_pool, eval_set=validate_pool, early_stopping_rounds=settings.early_stopping, use_best_model=True)
  trees = stopped.get_best_iteration() + 1
  validate_races = races_of(split.validate, aliases)
  validation_log_loss = evaluate.log_loss(race_probabilities(stopped, validate_pool, validate_races), validate_races)

  model = fit(split.train_and_validate, features, aliases, categories, settings, trees)
  test_races = races_of(split.test, aliases)
  probs = race_probabilities(model, make_pool(split.test, features, aliases, categories), test_races)
  scores = evaluate.scorecard(probs, split.test["sp_decimal"].to_numpy(dtype=float), test_races)

  importance = model.get_feature_importance(type="PredictionValuesChange")
  total = float(np.sum(importance)) or 1.0
  ranked = sorted(zip(features.names, (float(v) / total for v in importance)), key=lambda item: item[1], reverse=True)
  return BoostedTested(features, trees, validation_log_loss, probs, scores, ranked, model)


def mix(linear_probs: np.ndarray, boosted_probs: np.ndarray, races: Races) -> np.ndarray:
  """Half each on the log scale (geometric mean), renormalised per race. Fixed
  weights, nothing fitted, so the test weeks stay out of sample."""
  log_mixed = 0.5 * np.log(linear_probs) + 0.5 * np.log(boosted_probs)
  return np.exp(log_softmax_by_race(log_mixed, races))


def trial(
  split: Split,
  linear: Tested,
  races: Races,
  aliases: dict[str, str],
  categories: dict[str, str],
  settings: Settings,
  sets: list[FeatureSet] | None = None,
) -> list[TrialResult]:
  """Each feature set's CatBoost model against the linear one (`linear`,
  pipeline.fit_and_test on the same split; `races` its test races)."""
  sp_decimal = split.test["sp_decimal"].to_numpy(dtype=float)
  results = []
  for features in sets or feature_sets():
    boosted = fit_and_test(split, features, aliases, categories, settings)
    mixed = mix(linear.probs, boosted.probs, races)
    results.append(TrialResult(
      boosted=boosted,
      difference=evaluate.log_loss_difference(boosted.probs, linear.probs, races),
      mixed_scores=evaluate.scorecard(mixed, sp_decimal, races),
      mixed_difference=evaluate.log_loss_difference(mixed, linear.probs, races),
    ))
  return results


@dataclass
class SnapshotScores:
  """One model on the snapshot check's races: from the finished race's rows
  (as the trial scores it) and from the snapshot's."""

  label: str
  past: float  # log-loss per race
  snapshot: float
  probs: np.ndarray  # from the snapshot's rows


@dataclass
class SnapshotCheck:
  """The trial's models scored on an earlier snapshot ('t-1', 'today') of
  the test races: what the site prices from, before the draw or the
  insight flags may be known."""

  snapshot: str
  races: int
  test_races: int
  scores: list[SnapshotScores]  # linear first
  differences: list[tuple[str, dict]]  # each CatBoost model minus linear, on the snapshot's rows


def snapshot_rows(split: Split, rows: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
  """The snapshot's rows of the test races where it has every runner that ran,
  with the result and SP from the past rows; and those races' past rows, in
  the same order. Runners that came out after the snapshot are dropped, so
  both score the same field."""
  test = split.test
  outcome = test[["ride_id", "is_winner", "sp_decimal"]]
  rows = rows.drop(columns=["is_winner", "sp_decimal", "finish_position"], errors="ignore")
  rows = rows.merge(outcome, on="ride_id", how="inner")
  rows["race_date"] = pd.to_datetime(rows["race_date"])
  ran = test.groupby("race_id")["ride_id"].count()
  seen = rows.groupby("race_id")["ride_id"].count()
  complete = seen[seen == ran.reindex(seen.index)].index
  rows = rows[rows["race_id"].isin(complete)].sort_values(["race_date", "race_id", "ride_id"]).reset_index(drop=True)
  past = test[test["race_id"].isin(complete)].sort_values(["race_date", "race_id", "ride_id"]).reset_index(drop=True)
  return rows, past


def snapshot_check(
  split: Split,
  linear: Tested,
  results: list[TrialResult],
  rows: pd.DataFrame,
  snapshot: str,
  aliases: dict[str, str],
  categories: dict[str, str],
) -> SnapshotCheck:
  """`rows`: data.snapshot_query's rows for the test weeks. The models are
  the ones the trial fitted (nothing refitted), so only the inputs change."""
  from data_jockey_model.pipeline import model_probabilities

  rows, past = snapshot_rows(split, rows)
  races = races_of(rows, aliases)

  def linear_probs(frame: pd.DataFrame) -> np.ndarray:
    return model_probabilities(linear.model, frame, aliases)[0]

  def boosted_probs(boosted: BoostedTested, frame: pd.DataFrame) -> np.ndarray:
    return predict_probabilities(boosted.model, frame, boosted.features, aliases, categories)

  scores = [SnapshotScores(
    "Linear",
    evaluate.log_loss(linear_probs(past), races),
    evaluate.log_loss(linear_probs(rows), races),
    linear_probs(rows),
  )]
  for r in results:
    probs = boosted_probs(r.boosted, rows)
    scores.append(SnapshotScores(
      f"CatBoost, {r.boosted.features.label}",
      evaluate.log_loss(boosted_probs(r.boosted, past), races),
      evaluate.log_loss(probs, races),
      probs,
    ))
  differences = [
    (item.label, evaluate.log_loss_difference(item.probs, scores[0].probs, races))
    for item in scores[1:]
  ]
  return SnapshotCheck(snapshot, races.race_count, int(split.test["race_id"].nunique()), scores, differences)


def render_snapshot_check(check: SnapshotCheck) -> str:
  table = _table(
    ["Model", "Finished race's rows", f"{check.snapshot} rows", "Change"],
    [
      [item.label, f"{item.past:.4f}", f"{item.snapshot:.4f}", f"{item.snapshot - item.past:+.4f}"]
      for item in check.scores
    ],
  )
  lines = [
    f"- **{label}**: " + describe_difference(difference, "the linear model")
    for label, difference in check.differences
  ]
  return (
    f"## Scored from the {check.snapshot} snapshot\n\n"
    f"The same fitted models on the {check.snapshot} rows of {check.races:,} of the {check.test_races:,} test races "
    f"(those where the {check.snapshot} file has every runner that ran; runners that came out later dropped), "
    "against the same races' finished rows. Log-loss per race, lower is better.\n\n"
    + table
    + f"\n\nMinus the linear model, on the {check.snapshot} rows:\n\n" + "\n".join(lines)
  )


# --- Report -------------------------------------------------------------------


def render_trial(
  split: Split,
  linear: Tested,
  results: list[TrialResult],
  settings: Settings,
  checks: list[SnapshotCheck] | None = None,
) -> str:
  summary = []
  for r in results:
    summary.append(f"- **CatBoost, {r.boosted.features.label}**: " + describe_difference(r.difference, "the linear model"))
    summary.append("- **50/50 mix with it**: " + describe_difference(r.mixed_difference, "the linear model"))

  columns = [("Linear", linear.scores)]
  for r in results:
    columns.append((f"CatBoost, {r.boosted.features.label}", r.boosted.scores))
    columns.append((f"Mix, {r.boosted.features.label}", r.mixed_scores))

  models = _table(
    ["Model", "Features", "Trees", "Validation log-loss"],
    [["Linear", len(linear.inputs), f"L2 {linear.l2}", f"{linear.validation_scores[linear.l2]:.4f}"]]
    + [
      [f"CatBoost, {r.boosted.features.label}", len(r.boosted.features.names), r.boosted.trees, f"{r.boosted.validation_log_loss:.4f}"]
      for r in results
    ],
  )

  sections = [
    "# CatBoost trial: boosted trees vs the linear model",
    "Minus the linear model, test log-loss per race, negative = better than linear:\n\n" + "\n".join(summary),
    f"CatBoost settings: QuerySoftMax per race, depth {settings.depth}, learning rate {settings.learning_rate}, "
    f"l2_leaf_reg {settings.l2_leaf_reg}, trees chosen by early stopping on the validation weeks "
    f"(patience {settings.early_stopping}, at most {settings.max_trees}), then refitted on train + validate. "
    "The mix is the geometric mean of the two models' probabilities, half each, renormalised per race.",
    "## Data\n\n" + periods_table(split),
    "## Models\n\n" + models,
    "## Test weeks\n\nLower log-loss is better. SP has its margin removed with Shin's method.\n\n" + scores_table(columns),
  ]
  sections += [render_snapshot_check(check) for check in checks or []]
  for r in results:
    calibration = _table(
      ["Predicted", "Runners", "Average predicted", "Actually won"],
      [
        [band["band"], band["runners"], f"{band['predicted']:.1%}", f"{band['actual']:.1%}"]
        for band in r.boosted.scores["calibration"]
      ],
    )
    importance = _table(
      ["Feature", "Share"],
      [[name, f"{share:.1%}"] for name, share in r.boosted.importance[:25]],
    )
    sections.append(f"## CatBoost, {r.boosted.features.label}: calibration (test weeks)\n\n" + calibration)
    sections.append(
      f"## CatBoost, {r.boosted.features.label}: feature importance (top 25 of {len(r.boosted.importance)})\n\n"
      "PredictionValuesChange: how much the scores move with the feature, as a share of all features.\n\n"
      + importance
    )
  return "\n\n".join(sections) + "\n"
