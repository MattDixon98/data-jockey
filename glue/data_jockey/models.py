"""The win-odds models the rebuild prices runners with.

A model is the weights JSON the training job writes (see the model/
subproject): its version, the dates it was trained on, and for each input
its SQL expression over runner_features, mean, spread (std) and weight.
The rebuild reads every promoted model from S3 (the job script does the
reading; this module only checks and orders them).

Each model belongs to one region (its `region`, runner_features.region; a
model from before regions has none and is UK_IRE) and prices only that
region's runners. The training job writes each region's models to its own
folder under model/ (MODEL_FOLDERS, the same as model/data_jockey_model/run.py
REGIONS).

Point in time: within a region, each race is priced by the newest model
trained only on races before it (trained_on.to < race_date), so a model never
prices races it learnt from, and the track record is out of sample. Races
before the region's first model's training ended can only use that model;
they are flagged in_sample and left out of the scorecard.
"""

REQUIRED_KEYS = ["version", "trained_on"]
REQUIRED_INPUT_KEYS = ["name", "sql", "mean", "std", "weight"]

# Two kinds of model (a JSON's `type`; none = linear, as before CatBoost):
# - linear: `inputs`, each a SQL expression with its mean, spread and weight;
#   Spark scores them itself.
# - catboost: `features` (name, SQL, kind number|category) and `model_file`,
#   the trees in CatBoost's format, relative to the region's folder; the job
#   reads it into `model_bytes` and CatBoost scores the runners
#   (build/catboost_scoring.py).
LINEAR, CATBOOST = "linear", "catboost"
FEATURE_KINDS = ["number", "category"]

# Each modelled region's folder under the model location (conversions.MODEL_REGIONS).
MODEL_FOLDERS = {
  "UK_IRE": "",
  # "USA": "usa/",  # switched off 24 Dec 2026, like conversions.MODEL_REGIONS
  # "FR": "fr/",
}
DEFAULT_REGION = "UK_IRE"
# The blend (below) is fitted on UK/IRE races only, and only applies to them.
BLEND_REGION = "UK_IRE"


class ModelError(Exception):
  """A model is missing or unusable; the message says which and why."""


def model_region(model: dict) -> str:
  return model.get("region", DEFAULT_REGION)


def model_type(model: dict) -> str:
  return model.get("type", LINEAR)


def check_model(model: dict, source: str) -> dict:
  missing = [key for key in REQUIRED_KEYS if key not in model]
  if missing:
    raise ModelError(f"{source}: missing {missing}")
  if model_region(model) not in MODEL_FOLDERS:
    raise ModelError(f"{source}: unknown region {model_region(model)!r} (expected one of {list(MODEL_FOLDERS)})")
  if "to" not in model["trained_on"]:
    raise ModelError(f"{source}: trained_on has no 'to' date")
  if model_type(model) == CATBOOST:
    return check_catboost(model, source)
  if model_type(model) != LINEAR:
    raise ModelError(f"{source}: unknown type {model_type(model)!r} (expected {LINEAR} or {CATBOOST})")
  if "inputs" not in model:
    raise ModelError(f"{source}: missing ['inputs']")
  if not model["inputs"]:
    raise ModelError(f"{source}: no inputs")
  for item in model["inputs"]:
    missing = [key for key in REQUIRED_INPUT_KEYS if key not in item]
    if missing:
      raise ModelError(f"{source}: input {item.get('name', '?')} is missing {missing}")
    if not item["std"] > 0:
      raise ModelError(f"{source}: input {item['name']} has std {item['std']}")
  return model


def check_catboost(model: dict, source: str) -> dict:
  for key in ["features", "model_file"]:
    if not model.get(key):
      raise ModelError(f"{source}: a catboost model needs {key!r}")
  for item in model["features"]:
    missing = [key for key in ["name", "sql", "kind"] if key not in item]
    if missing:
      raise ModelError(f"{source}: feature {item.get('name', '?')} is missing {missing}")
    if item["kind"] not in FEATURE_KINDS:
      raise ModelError(f"{source}: feature {item['name']} has kind {item['kind']!r} (expected one of {FEATURE_KINDS})")
  return model


def usable_models(documents: dict[str, dict]) -> list[dict]:
  """Every distinct model (by region and version), checked, oldest training first.

  `documents` maps where each model came from (an S3 key) to its parsed
  JSON. The same version can appear twice in a region (current.json is a copy
  of the latest promoted model); that's expected and kept once. Two regions
  trained on the same day share a version, and both are kept."""
  if not documents:
    raise ModelError("no models found: run the data-jockey-train-model Glue job")

  by_version = {}
  for source, model in documents.items():
    checked = check_model(model, source)
    by_version[(model_region(checked), checked["version"])] = checked
  return sorted(by_version.values(), key=lambda model: model["trained_on"]["to"])


def by_region(models: list[dict]) -> dict[str, list[dict]]:
  """The models of each region, in the order given (oldest training first)."""
  grouped: dict[str, list[dict]] = {}
  for model in models:
    grouped.setdefault(model_region(model), []).append(model)
  return grouped


def date_ranges(models: list[dict]) -> list[tuple[dict, str | None, str | None]]:
  """Each model's race dates: from the end of its own training to the end of
  the next model's (None = open-ended). `models` are one region's."""
  ranges = []
  for index, model in enumerate(models):
    is_first = index == 0
    is_last = index == len(models) - 1
    after = None if is_first else model["trained_on"]["to"]
    up_to = None if is_last else models[index + 1]["trained_on"]["to"]
    ranges.append((model, after, up_to))
  return ranges


# The blend (model/ subproject, blend.py): our probability and the market's
# combined per race, score = model_weight x ln(ours) + market_weight x ln(market),
# fitted per market on out-of-sample races. model/blend.json only exists while
# a fitted blend beats the market; without it the flag uses our probability.
BLEND_MARKETS = ["forecast", "SP"]
BLEND_WEIGHTS = ["model_weight", "market_weight"]


def check_blend(blend: dict, source: str) -> dict:
  for key in ["version", "markets"]:
    if key not in blend:
      raise ModelError(f"{source}: missing {key!r}")
  if not blend["markets"]:
    raise ModelError(f"{source}: no markets")
  for market, weights in blend["markets"].items():
    if market not in BLEND_MARKETS:
      raise ModelError(f"{source}: unknown market {market!r} (expected one of {BLEND_MARKETS})")
    for key in BLEND_WEIGHTS:
      if not isinstance(weights.get(key), (int, float)):
        raise ModelError(f"{source}: {market} has no number for {key!r}")
  return blend
