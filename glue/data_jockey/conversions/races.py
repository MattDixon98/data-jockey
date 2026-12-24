"""Classifying races and results: race type and code, class, going, region,
result status, and each runner's official placing and form score."""

from pyspark.sql import Column
from pyspark.sql.functions import least, lit, lower, regexp_extract, trim, upper, when

from data_jockey.conversions.parsing import empty_to_null, lookup

COMPLETE_STAGES = ["WEIGHEDIN", "RESULT", "FINISHED"]
ABANDONED_STAGES = ["ABANDONED", "RACEVOID"]
VALID_RACE_CLASSES = (1, 7)

# going_shortcode -> going group. The source gives every country the same codes
# (French "Very Soft" and Irish "Yielding to Soft" come as SFT). Yielding is
# Ireland's word for good to soft. FST and SLP are dirt words (US, UAE; also US
# turf races moved to the dirt); a dirt track called Good or Firm keeps the turf
# group, as form rows have no surface to tell them apart.
GOING_GROUPS = {
  "HRD": "FIRM",
  "FRM": "FIRM",
  "FM": "FIRM",
  "GF": "FIRM",
  "GD": "GOOD",
  "GS": "GOOD_TO_SOFT",
  "YLD": "GOOD_TO_SOFT",
  "SFT": "SOFT",
  "HVY": "HEAVY",
  "ST": "STANDARD",
  "STF": "STANDARD",
  "STS": "STANDARD",
  "SLW": "STANDARD",
  "FST": "DIRT_FAST",
  "SLP": "DIRT_WET",
}

# Courses' country short_name for Great Britain and Ireland.
UK_IRE_COUNTRY_CODES = ["ENG", "Scot", "Wale", "Nort", "Eire"]
# The regions runner_features covers, each with its own model (models.MODEL_FOLDERS)
# and served on the site: region -> country codes, gallops only (model_region).
# Other countries have too few races (SAF, UAE) or no SP (HK): TODO.md, 22 Dec.
# USA and FR switched off 24 Dec 2026 (back to UK/IRE only); to turn one back on,
# uncomment it here, in models.MODEL_FOLDERS and in model/ run.REGIONS.
MODEL_REGIONS = {
  "UK_IRE": UK_IRE_COUNTRY_CODES,
  # "USA": ["USA"],
  # "FR": ["FR"],
}
# The last race-type word in a race name. Greedy `.*` makes it the last one, so
# a sponsor's word earlier in the name doesn't count. "Flat Race" is how Irish
# bumpers are named ("(Pro/Am) Flat Race"); flat-season races carry no type word.
RACE_TYPE_PATTERN = r"(?i)^.*\b(hurdles?|(?:steeple)?chase|flat race|(?:n\.?h\.?|national hunt) flat|bumper)\b"
# French trotting races carry the discipline as its own " - " part of the name:
# "Prix De Marans - Monte", "Prix De Vaumas - Attele - Group 3". Not "Boadilla Del Monte".
TROT_PATTERN = r"(?i)\s-\s(attel[eé]|mont[eé])\b"


def race_type(name: Column) -> Column:
  """Race type from the race name, the source has no field for it:
  '... Handicap Hurdle' -> HURDLE, '... Novices' Chase' -> CHASE,
  '... Open NH Flat Race' / '... (Pro/Am) Flat Race' -> N_H_FLAT, no type word
  -> FLAT. Same values as horse_form.run_type. The words hold abroad too
  (French '... Cross Country Chase', the US 'Race 3 - Peapack Handicap -
  Grade 2 Hurdle'; elsewhere is flat only); French trotting ('... - Attele',
  '... - Monte') -> TROT, a different sport, in neither code (race_code)."""
  type_word = lower(regexp_extract(name, RACE_TYPE_PATTERN, 1))
  is_trot = name.rlike(TROT_PATTERN)
  is_hurdle = type_word.startswith("hurdle")
  is_chase = type_word.endswith("chase")
  is_nh_flat = type_word != ""

  return (
    when(name.isNull(), lit(None))
    .when(is_trot, lit("TROT"))
    .when(is_hurdle, lit("HURDLE"))
    .when(is_chase, lit("CHASE"))
    .when(is_nh_flat, lit("N_H_FLAT"))
    .otherwise(lit("FLAT"))
  )


def race_code(race_type: Column) -> Column:
  """FLAT or JUMPS (hurdles, chases and NH flat races: the National Hunt code,
  whose form and ratings say little about the flat and vice versa); TROT and
  NULL -> NULL."""
  is_flat = race_type == "FLAT"
  is_jumps = race_type.isin("HURDLE", "CHASE", "N_H_FLAT")
  return (
    when(is_flat, lit("FLAT"))
    .when(is_jumps, lit("JUMPS"))
    .otherwise(lit(None))
  )


def race_class(value: Column) -> Column:
  """'4' -> 4. UK/Irish classes run 1-7; '' (unclassified) and anything
  else (French races carry codes like '18' or '34392' here) -> NULL."""
  number = trim(value).cast("int")
  low, high = VALID_RACE_CLASSES
  is_valid_class = number.between(low, high)

  return (
    when(is_valid_class, number)
    .otherwise(lit(None))
  )


def going_group(going_shortcode: Column) -> Column:
  """going_shortcode -> FIRM, GOOD, GOOD_TO_SOFT, SOFT, HEAVY, STANDARD (all-weather),
  DIRT_FAST or DIRT_WET (GOING_GROUPS); anything unknown -> NULL."""
  return lookup(upper(trim(going_shortcode)), GOING_GROUPS)


def model_region(country_code: Column, race_type: Column) -> Column:
  """A region in MODEL_REGIONS (UK_IRE) or NULL for a race we don't model: a
  country outside them, or trotting (TROT, a different sport; French only)."""
  is_trot = race_type == "TROT"
  region = (
    when(country_code.isNull(), lit(None))
    .when(is_trot, lit(None))
  )
  for name, codes in MODEL_REGIONS.items():
    region = region.when(country_code.isin(codes), lit(name))
  return region.otherwise(lit(None))


def result_status(race_stage: Column) -> Column:
  """Whether a race's result can be trusted, from the source's race_stage.

  'complete'   - result in (WEIGHEDIN, RESULT, FINISHED)
  'abandoned'  - no result will ever exist (ABANDONED, RACEVOID)
  'incomplete' - crawled before the result was in (DORMANT, OFF, ...)
  """
  stage = upper(trim(race_stage))
  is_complete = stage.isin(COMPLETE_STAGES)
  is_abandoned = stage.isin(ABANDONED_STAGES)
  has_stage = stage != ""

  return (
    when(is_complete, lit("complete"))
    .when(is_abandoned, lit("abandoned"))
    .when(has_stage, lit("incomplete"))
    .otherwise(lit(None))
  )


def official_position(position: Column, amended_position: Column) -> Column:
  """The result after any stewards' inquiry. The source only sends
  amended_position for some races (e.g. 948004: Fratas finished 2nd and was
  awarded the race); when it is there it is the official placing, otherwise
  position is."""
  has_amendment = amended_position > 0

  return (
    when(has_amendment, amended_position)
    .otherwise(position)
  )


def finish_position(status: Column, position: Column) -> Column:
  """The source uses 0 for non-runners, non-finishers and positions that
  weren't recorded (common in France); all of those become NULL."""
  is_runner = status == "RUNNER"
  has_position = position > 0

  return (
    when(is_runner & has_position, position.cast("int"))
    .otherwise(lit(None))
  )


def non_finisher_reason(casualty: Column) -> Column:
  """casualty struct {'reason': 'PulledUp'} -> 'PulledUp'; {} -> NULL."""
  reason = casualty.getField("reason")
  return empty_to_null(reason)


def form_score(position: Column, field_size: Column, non_finisher_reason: Column) -> Column:
  """How a run finished: 0 = won, 1 = last or didn't finish, scaled by field
  size in between; NULL with no placing (or a field of one)."""
  did_not_finish = position.isNull() & non_finisher_reason.isNotNull()
  has_placing = position.isNotNull() & (field_size > 1)
  share_beaten = least((position - 1) / (field_size - 1), lit(1.0))
  return (
    when(did_not_finish, lit(1.0))
    .when(has_placing, share_beaten)
    .otherwise(lit(None))
  )
