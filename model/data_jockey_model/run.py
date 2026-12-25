"""A full training run against AWS: query, train, then publish (or save
locally for a dry run).

Each region (REGIONS, runner_features.region) has its own model, trained,
tested and promoted on its own races: linear and CatBoost compete
(contest.py) and the better one is published. S3 layout under the clean bucket
(`model_prefix`, default model/), per region folder (UK_IRE at the top, where
it has always been; USA in usa/, FR in fr/):
  current.json                  the latest promoted weights
  promoted/<YYYY-MM-DD>.json    every promoted model, kept: the daily rebuild prices
                                each race with the newest one trained before it
  versions/<YYYY-MM-DD>.json    every candidate, promoted or not
  versions/<YYYY-MM-DD>.md      its report (UK_IRE's with the blend's section)
  models/<YYYY-MM-DD>.cbm       a CatBoost candidate's trees (its JSON's model_file),
                                written with its JSON, promoted or not
and, UK_IRE only, at the top:
  blend.json                    the blend (blend.py), only while one is adopted: the
                                rebuild flags on the blended probability when it's there
  blend/<YYYY-MM-DD>.json       every adopted blend, kept
The rebuild reads the same folders (glue data_jockey/models.py MODEL_FOLDERS).
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import pandas as pd

from data_jockey_model import blend as blending
from data_jockey_model import contest, pipeline
from data_jockey_model.aws.athena import query
from data_jockey_model.aws.s3 import delete, read_json, write_bytes, write_text
from data_jockey_model.boosted import EXTENDED, Settings
from data_jockey_model.data import category_aliases, input_aliases, snapshot_query, training_query
from data_jockey_model.inputs import INPUTS, with_region_interactions

CURRENT = "current.json"
BLEND = "blend.json"


@dataclass(frozen=True)
class RegionSetup:
  region: str
  folder: str  # under model_prefix
  test_days: int


# Trained on its own each (21 Dec, train_local.py --trial-region: a separate US
# model beat one pooled with UK/IRE by 0.023 per race). UK_IRE first: the blend
# goes with it, and a later region failing can't hold it back.
REGIONS = [
  RegionSetup("UK_IRE", "", pipeline.TEST_DAYS),
  # US data starts Aug 2026: six test weeks leave it two months to learn from.
  # Twelve, like UK_IRE, once it has the history (~mid-2027).
  # Switched off 24 Dec 2026, back to UK/IRE only (glue conversions.MODEL_REGIONS too).
  # RegionSetup("USA", "usa/", 42),
  # French gallops (no trotting: runner_features.region). Full race files start
  # Aug 2026 like the USA's, so six weeks too until the backfill's history is in.
  # RegionSetup("FR", "fr/", 42),
]


# CatBoost's settings in the contest (boosted.Settings: depth 6, learning rate
# 0.05, early stopping on the validation weeks).
CATBOOST_SETTINGS = Settings()


def contest_columns(*models: dict | None) -> tuple[dict[str, str], dict[str, str]]:
  """Column aliases for the training query: INPUTS, the CatBoost features
  and every given model's own (numeric SQL -> x0..., category SQL -> c0...)."""
  numeric = [INPUTS, EXTENDED.numeric]
  categories = dict(EXTENDED.categories)
  for model in models:
    model_numeric, model_categories = contest.numeric_and_categories(model)
    numeric.append(model_numeric)
    categories.update(model_categories)
  return input_aliases(*numeric), category_aliases(categories)


def train_contest(rows: pd.DataFrame, aliases, categories, current, version, created_at, region, test_days) -> contest.ContestResult:
  return contest.train(
    rows, INPUTS, EXTENDED, aliases, categories, current, version, created_at, region, test_days, CATBOOST_SETTINGS,
  )


def train_region(
  athena,
  s3,
  bucket: str,
  database: str,
  athena_output: str,
  model_prefix: str,
  setup: RegionSetup,
  version: str,
  created_at: str,
) -> contest.ContestResult:
  """The contest for one region: linear vs CatBoost, the winner against that
  region's current model (refitted on the same split; none on the region's
  first run)."""
  folder = f"{model_prefix}{setup.folder}"
  current = read_json(s3, bucket, f"{folder}{CURRENT}")
  # Models from before regions have none: they're UK_IRE.
  if current is not None and current.get("region", "UK_IRE") != setup.region:
    raise ValueError(f"{folder}{CURRENT} is a {current['region']} model, expected {setup.region}")
  # The current model's inputs too, so all are scored on the same races.
  aliases, categories = contest_columns(current)

  sql = training_query(database, aliases, regions=(setup.region,), categories=categories)
  rows = query(athena, s3, sql, athena_output)
  print(f"{setup.region} training rows: {len(rows):,}")
  return train_contest(rows, aliases, categories, current, version, created_at, setup.region, setup.test_days)


def write_model_file(s3, bucket: str, folder: str, result: contest.ContestResult) -> None:
  """A CatBoost model's trees, before any JSON that points at them."""
  if result.model_file is not None:
    write_bytes(s3, bucket, f"{folder}{result.model['model_file']}", result.model_file)


def publish_model(s3, bucket: str, folder: str, version: str, result: contest.ContestResult, report: str) -> None:
  model_json = json.dumps(result.model, indent=2) + "\n"
  write_model_file(s3, bucket, folder, result)
  write_text(s3, bucket, f"{folder}versions/{version}.json", model_json, "application/json")
  write_text(s3, bucket, f"{folder}versions/{version}.md", report, "text/markdown")
  if result.promote:
    write_text(s3, bucket, f"{folder}promoted/{version}.json", model_json, "application/json")
    write_text(s3, bucket, f"{folder}{CURRENT}", model_json, "application/json")
  print(f"Published {version} to s3://{bucket}/{folder}versions/ (promoted: {result.promote})")


def save_locally(out: Path, version: str, result: contest.ContestResult, report: str) -> None:
  out.mkdir(parents=True, exist_ok=True)
  (out / f"{version}.json").write_text(json.dumps(result.model, indent=2) + "\n")
  if result.model_file is not None:
    model_path = out / result.model["model_file"]
    model_path.parent.mkdir(parents=True, exist_ok=True)
    model_path.write_bytes(result.model_file)
  (out / f"{version}.md").write_text(report)
  print(f"Dry run: wrote {out / version}.json/.md (nothing published)")


def train_blend(
  athena,
  s3,
  bucket: str,
  database: str,
  athena_output: str,
  model_prefix: str,
  version: str,
  created_at: str,
  local_dir: str | None,
) -> blending.BlendResult:
  """The blend learns from the UK/IRE races our earlier models priced out of
  sample; published (or removed) unless it's a dry run."""
  blend_rows = query(athena, s3, blending.blend_query(database), athena_output)
  blend = blending.train_blend(blend_rows, version, created_at)

  if local_dir is not None:
    if blend.blend is not None:
      out = Path(local_dir)
      out.mkdir(parents=True, exist_ok=True)
      (out / f"blend-{version}.json").write_text(json.dumps(blend.blend, indent=2) + "\n")
    return blend

  if blend.blend is not None:
    blend_json = json.dumps(blend.blend, indent=2) + "\n"
    write_text(s3, bucket, f"{model_prefix}blend/{version}.json", blend_json, "application/json")
    write_text(s3, bucket, f"{model_prefix}{BLEND}", blend_json, "application/json")
    print(f"Blend {version} published for {list(blend.blend['markets'])}")
  else:
    # A blend that no longer beats the market shouldn't keep deciding the flags.
    delete(s3, bucket, f"{model_prefix}{BLEND}")
    print("No blend adopted: blend.json removed (flags use our probability)")
  return blend


def backfill_region(
  athena,
  s3,
  bucket: str,
  database: str,
  athena_output: str,
  region: str,
  cutoffs: list[date],
  local_dir: str,
  publish: bool = False,
  model_prefix: str = "model/",
) -> dict[str, contest.ContestResult]:
  """Earlier models for a region that has only just got its first one, so its
  past races are priced out of sample (models.py: each race by the newest
  model trained only on races before it) and its track record starts with
  some history. For each cutoff: trained on the region's races up to that day
  only, as the job would have trained it the next morning (version = the day
  after, trained_on.to = the cutoff). The inputs are today's, so they were
  chosen with hindsight; the weights never see a race after their cutoff.

  Always written to `local_dir`; with `publish`, also to the region's
  versions/ and promoted/ (never current.json). Every cutoff must be before
  the current model's training ended, or a backfilled model would price races
  the current one should."""
  setup = next(s for s in REGIONS if s.region == region)
  folder = f"{model_prefix}{setup.folder}"
  current = read_json(s3, bucket, f"{folder}{CURRENT}")
  if current is None or current.get("region", "UK_IRE") != region:
    raise ValueError(f"{folder}{CURRENT} is not a {region} model: run the training job first")
  current_to = date.fromisoformat(current["trained_on"]["to"])
  late = [day for day in cutoffs if day >= current_to]
  if late:
    raise ValueError(f"cutoffs {[f'{d}' for d in late]} are not before the current model's training ended ({current_to})")

  aliases, categories = contest_columns()
  sql = training_query(database, aliases, regions=(region,), categories=categories)
  rows = query(athena, s3, sql, athena_output)
  print(f"{region} rows: {len(rows):,}")
  created_at = datetime.now(ZoneInfo("Europe/London")).isoformat(timespec="seconds")

  results = {}
  for cutoff in sorted(cutoffs):
    version = f"{cutoff + timedelta(days=1):%Y-%m-%d}"
    known = rows[pd.to_datetime(rows["race_date"]) <= pd.Timestamp(cutoff)]
    result = train_contest(known, aliases, categories, None, version, created_at, region, setup.test_days)
    report = result.report.replace(f"# Model {version}", f"# Model {version} (backfilled, races to {cutoff})", 1)
    save_locally(Path(local_dir) / region.lower(), version, result, report)
    if publish:
      model_json = json.dumps(result.model, indent=2) + "\n"
      write_model_file(s3, bucket, folder, result)
      write_text(s3, bucket, f"{folder}versions/{version}.json", model_json, "application/json")
      write_text(s3, bucket, f"{folder}versions/{version}.md", report, "text/markdown")
      write_text(s3, bucket, f"{folder}promoted/{version}.json", model_json, "application/json")
      print(f"Published {version} to s3://{bucket}/{folder}promoted/")
    print(f"{version}: trained on {result.model['trained_on']}, test log-loss {result.model['test'].get('log_loss')}")
    results[version] = result
  return results


def run(
  athena,
  s3,
  bucket: str,
  database: str,
  athena_output: str,
  model_prefix: str = "model/",
  local_dir: str | None = None,
) -> dict[str, contest.ContestResult]:
  """Train a candidate per region and compare each with its current model.

  Publishes to S3 (and promotes a winner to its region's current.json) unless
  `local_dir` is given, in which case the JSON and reports are only written
  there: a dry run that never changes what the rebuild scores with. A region
  or the blend failing doesn't stop the rest; the run then fails at the end."""
  now = datetime.now(ZoneInfo("Europe/London"))
  version = f"{now:%Y-%m-%d}"
  created_at = now.isoformat(timespec="seconds")

  results = {}
  failures = {}
  for setup in REGIONS:
    try:
      result = train_region(athena, s3, bucket, database, athena_output, model_prefix, setup, version, created_at)
    except Exception as error:  # reported, and raised at the end
      print(f"{setup.region} failed: {error!r}")
      failures[setup.region] = error
      continue
    results[setup.region] = result

    report = result.report
    if setup.region == "UK_IRE":
      try:
        blend = train_blend(athena, s3, bucket, database, athena_output, model_prefix, version, created_at, local_dir)
        report = report + "\n" + blend.report
      except Exception as error:  # the model still publishes; blend.json is left as it was
        print(f"Blend failed: {error!r}")
        failures["blend"] = error
    print(report)
    if local_dir is not None:
      save_locally(Path(local_dir) / setup.folder, version, result, report)
    else:
      publish_model(s3, bucket, f"{model_prefix}{setup.folder}", version, result, report)

  if failures:
    raise RuntimeError(f"Training failed for {', '.join(failures)} (everything else was published): {failures}")
  return results


def changed_inputs(base: dict[str, str], add: dict[str, str], drop: list[str]) -> dict[str, str]:
  """`base` with inputs dropped by name and added (or replaced) by name -> SQL."""
  unknown = [name for name in drop if name not in base]
  if unknown:
    raise ValueError(f"can't drop unknown inputs: {', '.join(unknown)}")
  variant = {name: sql for name, sql in base.items() if name not in drop}
  variant.update(add)
  return variant


def compare_inputs(
  athena,
  s3,
  database: str,
  athena_output: str,
  add: dict[str, str],
  drop: list[str],
  local_dir: str,
) -> pipeline.Comparison:
  """Local only: INPUTS (the baseline) against INPUTS with `add`/`drop`
  applied, on the same split. Writes a report; publishes nothing."""
  variant = changed_inputs(INPUTS, add, drop)
  aliases = input_aliases(INPUTS, variant)
  rows = query(athena, s3, training_query(database, aliases), athena_output)
  print(f"Training rows: {len(rows):,}")

  comparison, report = pipeline.compare(rows, INPUTS, variant, aliases)
  print(report)
  out = Path(local_dir)
  out.mkdir(parents=True, exist_ok=True)
  now = datetime.now(ZoneInfo("Europe/London"))
  path = out / f"compare-{now:%Y-%m-%d-%H%M%S}.md"
  path.write_text(report)
  print(f"Wrote {path} (nothing published)")
  return comparison


def region_trial(
  athena,
  s3,
  database: str,
  athena_output: str,
  region: str,
  interactions: list[str],
  test_days: int,
  local_dir: str,
) -> list[pipeline.RegionResult]:
  """Local only: UK/IRE and `region`, each with its own model, against one
  pooled model with `region` interactions for `interactions`. Writes a
  report; publishes nothing."""
  pooled_inputs = with_region_interactions(INPUTS, interactions, region)
  aliases = input_aliases(INPUTS, pooled_inputs)
  sql = training_query(database, aliases, regions=("UK_IRE", region))
  rows = query(athena, s3, sql, athena_output)
  print(f"Training rows: {len(rows):,}")

  results, _, report = pipeline.region_trial(rows, INPUTS, pooled_inputs, aliases, test_days)
  print(report)
  out = Path(local_dir)
  out.mkdir(parents=True, exist_ok=True)
  now = datetime.now(ZoneInfo("Europe/London"))
  path = out / f"regions-{region.lower()}-{now:%Y-%m-%d-%H%M%S}.md"
  path.write_text(report)
  print(f"Wrote {path} (nothing published)")
  return results


def catboost_trial(
  athena,
  s3,
  database: str,
  athena_output: str,
  settings,
  test_days: int,
  local_dir: str,
  test_end: date | None = None,
  snapshots: tuple[str, ...] = ("today", "t-1"),
  extended_only: bool = False,
) -> list:
  """Local only: CatBoost (boosted.py) on each feature set against the linear
  model (INPUTS), on the same UK/IRE split (test weeks ending at `test_end`,
  default the latest race). Then both scored again from each of `snapshots`,
  the earlier files the site prices from. Writes a report; publishes
  nothing. `settings` is a boosted.Settings."""
  from data_jockey_model import boosted

  sets = [boosted.EXTENDED] if extended_only else boosted.feature_sets()
  aliases = input_aliases(INPUTS, *(features.numeric for features in sets))
  categories = category_aliases({name: sql for features in sets for name, sql in features.categories.items()})
  rows = query(athena, s3, training_query(database, aliases, categories=categories), athena_output)
  print(f"Training rows: {len(rows):,}")

  split = pipeline.prepare(rows, test_days, test_end)
  linear, races = pipeline.fit_and_test(split, INPUTS, aliases)
  results = boosted.trial(split, linear, races, aliases, categories, settings, sets)

  first_day, last_day = split.test["race_date"].min(), split.test["race_date"].max()
  checks = []
  for snapshot in snapshots:
    sql = snapshot_query(database, aliases, categories, snapshot, first_day, last_day)
    snapshot_rows = query(athena, s3, sql, athena_output)
    print(f"{snapshot} rows: {len(snapshot_rows):,}")
    if snapshot_rows.empty:
      continue  # crawled live only (since Nov 2026): an earlier window has none
    checks.append(boosted.snapshot_check(split, linear, results, snapshot_rows, snapshot, aliases, categories))

  report = boosted.render_trial(split, linear, results, settings, checks)
  print(report)
  out = Path(local_dir)
  out.mkdir(parents=True, exist_ok=True)
  now = datetime.now(ZoneInfo("Europe/London"))
  path = out / f"catboost-{now:%Y-%m-%d-%H%M%S}.md"
  path.write_text(report)
  print(f"Wrote {path} (nothing published)")
  return results
