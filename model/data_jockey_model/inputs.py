"""The model's inputs: each one a SQL expression over runner_features.

Written in plain SQL that Athena (Trino) and Spark SQL both run the same way
(column names, arithmetic, ln, CASE, CAST), because both use them: training
selects them in Athena, and the daily Glue rebuild scores with the same
strings, which travel inside the weights JSON. Every input is cast to DOUBLE
when it is selected; flags are 1/0.

Anything that is the same for every runner in a race (field size, race type,
going) cancels out in the per-race softmax, so race-level facts only appear
multiplied by a runner-level input.

Tried and left out (27 Nov, scripts/train_local.py comparisons, TODO "Model
improvements" 4): form per code, jockey/trainer 14/30-day form, the source's
insights flags (first-time headgear, hot jockey/trainer, wind surgery...) and
draw bias. Their runner_features columns stay, to retry with more history.
Also tried 1 Dec: trouble in running (last_trouble, x last_form, recent_trouble_runs);
winning_mark_gap (worse). Retried 2 Dec on three years (12-week test): class_drop
went in (-0.0080 ± 0.0020); still noise: trouble, last-run beaten lengths, jockey and
trainer 14/30-day form (jockey 30d -0.0007 ± 0.0004), draw bias, form per code; and
input x jumps for nine more inputs (all together -0.0009 ± 0.0009): flat and jumps
need no more than the three interactions below.
21 Dec: prize_drop replaced class_drop + no_class_change (-0.0012 ± 0.0019, no
worse with one input fewer; it also covers Irish races, which have no class,
and every country). Adding it beside them: -0.0021 ± 0.0013.
"""

from __future__ import annotations


def flag(condition: str) -> str:
  """A SQL condition as 1/0."""
  return f"CASE WHEN {condition} THEN 1 ELSE 0 END"


def won_before(wins_column: str) -> str:
  return flag(f"{wins_column} > 0")


def log_plus_one(column: str) -> str:
  """ln(1 + x): the first few days/runs matter more than later ones."""
  return f"ln(CAST({column} AS DOUBLE) + 1)"


JUMPS = flag("race_type <> 'FLAT'")
HANDICAP = flag("has_handicap")
# CAST: field_rated and field_size are integers, and integer division truncates.
RATED_SHARE = "CAST(field_rated AS DOUBLE) / field_size"

INPUTS: dict[str, str] = {
  # Ability
  "rating_diff": "rating_diff",
  "is_unrated": flag("is_unrated"),
  "rating_change": "rating_change",
  "weight_diff": "weight_diff",
  # Squared: a big weight gap either way counts for more than its size.
  "weight_diff_sq": "weight_diff * weight_diff",
  # Form
  "recent_form": "recent_form",
  "last_form": "last_form",
  "is_debut": flag("is_debut"),
  "log_days_since_run": log_plus_one("days_since_run"),
  # Squared, so the effect of a break can bend (short and long breaks differ).
  "log_days_since_run_sq": f"{log_plus_one('days_since_run')} * {log_plus_one('days_since_run')}",
  # Last run in the other code (flat vs jumps): its form says less about this race.
  "switched_code": flag("switched_code"),
  # Lengths behind the winner over the last 3 runs (capped at 30), from our own
  # crawled results only; the flag marks horses with none (neutral value).
  "log_recent_beaten": log_plus_one("recent_beaten_lengths"),
  "no_beaten_lengths": flag("NOT has_beaten_lengths"),
  # The market's opinion at its recent runs: ln(1/SP), averaged over the last 3
  # (margin left in); the flag marks horses with no priced run (neutral value).
  "log_recent_sp_prob": "ln(recent_sp_prob)",
  "no_sp_history": flag("NOT has_sp_history"),
  # Class, from prize money: the last run's prize level minus this race's (log
  # of the winner's prize against its area's median), > 0 = down in grade; 0
  # when either is unknown (rare: every crawled race has a prize).
  "prize_drop": "prize_drop",
  # Record
  "horse_win_rate": "horse_win_rate",
  "log_horse_runs": log_plus_one("horse_runs"),
  # Career record from the source's counts (horse_runs only knows runs we've seen).
  "lifetime_win_rate": "lifetime_win_rate",
  "log_lifetime_runs": log_plus_one("lifetime_runs"),
  # Suitability
  "won_race_type": won_before("type_wins"),
  "won_course": won_before("course_wins"),
  "won_distance": won_before("distance_wins"),
  "won_going": won_before("going_wins"),
  # Connections
  "jockey_win_rate": "jockey_win_rate",
  "trainer_win_rate": "trainer_win_rate",
  "has_jockey": flag("has_jockey"),
  # Interactions with race-level facts
  "rating_diff_x_jumps": f"rating_diff * {JUMPS}",
  "recent_form_x_jumps": f"recent_form * {JUMPS}",
  "is_debut_x_jumps": f"{flag('is_debut')} * {JUMPS}",
  # In a handicap the weights are set to cancel the rating gap.
  "rating_diff_x_handicap": f"rating_diff * {HANDICAP}",
  # rating_diff is against the rated runners' average: with few of them rated
  # it swings, so it counts more the more of the field is rated.
  "rating_diff_x_rated_share": f"rating_diff * {RATED_SHARE}",
  # A horse the market fancied that was still beaten far is forgiven more than
  # an outsider beaten as far (an off day, not its level).
  "sp_x_beaten": f"ln(recent_sp_prob) * {log_plus_one('recent_beaten_lengths')}",
  # In a handicap the weights already price in ability, so the market's past
  # opinion and the trainer's strike rate count for less.
  "sp_x_handicap": f"ln(recent_sp_prob) * {HANDICAP}",
  "trainer_x_handicap": f"trainer_win_rate * {HANDICAP}",
}


# Inputs the US might weigh differently (train_local.py --trial-region): its
# ratings are on an unknown scale and handicaps are rare there.
RATING_INPUTS = [
  "rating_diff",
  "is_unrated",
  "rating_change",
  "rating_diff_x_handicap",
  "rating_diff_x_rated_share",
]


def with_region_interactions(inputs: dict[str, str], names: list[str], region: str) -> dict[str, str]:
  """`inputs` plus, for each name, the input times a flag for `region`: a
  pooled model's extra slope for that region. A plain region flag would be
  useless (the same for every runner in a race, so it cancels)."""
  unknown = [name for name in names if name not in inputs]
  if unknown:
    raise ValueError(f"unknown inputs: {', '.join(unknown)}")
  in_region = flag(f"region = '{region}'")
  interactions = {f"{name}_x_{region.lower()}": f"({inputs[name]}) * {in_region}" for name in names}
  return {**inputs, **interactions}
