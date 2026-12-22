"""Point-in-time model features: one row per declared runner per snapshot.

Every feature for a race on date D comes only from races before D (`as_of`),
so the past snapshot's rows (the model's training data) see exactly what a
t-1 crawl of the same race would have seen. The source's form figures and
last_ran_days are not used: in a past file they already include the race.

Races in a modelled region only (`conversions.model_region`: UK_IRE, USA and
FR gallops, named in `region`); each region has its own model. Only rides that are
RUNNERs at that snapshot, built from every snapshot's file: entries come and
go between t-3 and the off, and the field features follow them.

Model inputs are never NULL: a gap (debut, unrated, no jockey booked yet at
t-3) gets a neutral value plus a flag column saying so.

The pieces, one module each:
- targets: the runners being scored, and the source's lifetime counts as of the race.
- horse_history: every run we know of per horse (our own results first, then
  the source's listings): form (per code too, flat vs jumps), beaten lengths,
  SP, run style, trouble, class and prize level. Ratings are compared within
  a race type only (horses hold separate flat, hurdle and chase ratings).
- riders: jockey and trainer win rates (long-run and the last 14/30 days,
  shrunk) and what changed since the horse's last run of ours.
- draw: each course's draw bias, times where this runner is drawn.
- speed_figures (a sibling module): figures from our own results, per code.
Insights are the source's own flags (first-time headgear, wind surgery...);
they arrive with the race-morning file, so earlier snapshots have FALSE.
"""

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql.functions import array_contains, avg, coalesce, col, count, datediff, exists, lit, when
from pyspark.sql.functions import max as spark_max
from pyspark.sql.functions import sum as spark_sum

from data_jockey.build.runner_features.draw import DRAW_KEYS, draw_bias, draw_history
from data_jockey.build.runner_features.horse_history import horse_history, known_runs
from data_jockey.build.runner_features.riders import JOCKEY_PRIOR_RIDES, TRAINER_PRIOR_RUNS, change_signals
from data_jockey.build.runner_features.riders import recent_rides, ride_history, shrunk_win_rate
from data_jockey.build.runner_features.targets import targets, with_lifetime_counts
from data_jockey.build.utilities import as_of, fill, lasts

HORSE_PRIOR_RUNS = 3
# Recent jockey/trainer form: shrunk towards their long-run rate with this
# many rides of prior, over these windows (days before the race day).
RECENT_PRIOR_RIDES = 10
RECENT_WINDOWS = [14, 30]
# Draw bias: shrunk towards no bias with this many earlier races of prior.
DRAW_PRIOR_RACES = 20
# Neutral values for gaps. Form: halfway between winning (0) and last (1).
NEUTRAL_FORM = 0.5
NEUTRAL_BEATEN_LENGTHS = 8.0
# SP probability, about 9/1.
NEUTRAL_SP_PROB = 0.1
# Run style (conversions.run_style: 1 led ... 4 rear): the middle of the
# scale, and about the share of runs that are led.
NEUTRAL_RUN_STYLE = 2.5
NEUTRAL_LED_SHARE = 0.11

# Counts passed through as they are, 0 with no history.
COUNT_COLUMNS = [
  "horse_runs",
  "horse_wins",
  "horse_places",
  "type_runs",
  "type_wins",
  "course_runs",
  "course_wins",
  "distance_runs",
  "distance_wins",
  "going_runs",
  "going_wins",
  "code_runs",
  "trainer_runs",
  "draw_races",
]
# Insight flags: output column -> the source's insight type.
INSIGHTS = {
  "wind_surgery": "WIND_SURGERY_SINCE_LAST_RUN",
  "ahead_of_handicapper": "AHEAD_OF_THE_HANDICAPPER",
  "hot_jockey": "HOT_JOCKEY",
  "hot_trainer": "HOT_TRAINER",
  "travellers_check": "TRAVELLERS_CHECK",
}


def select_runner_feature_columns() -> list[Column]:
  field = Window.partitionBy("race_id", "snapshot")
  field_size = count(lit(1)).over(field)
  # A field average over two or three rated runners swings with each one.
  field_rated = count("official_rating").over(field)
  field_rating = avg("official_rating").over(field)
  field_weight = avg("weight_lbs").over(field)
  is_unrated = col("official_rating").isNull()
  rating_diff = coalesce(col("official_rating") - field_rating, lit(0.0))
  weight_diff = coalesce(col("weight_lbs") - field_weight, lit(0.0))
  rating_change = coalesce(col("official_rating") - col("last_type_rating"), lit(0))

  # In a handicap the weights are set to cancel out the rating gap, so the
  # model needs to know which races are handicaps.
  has_handicap = coalesce(col("has_handicap"), lit(False))

  horse_runs = fill("horse_runs")
  horse_wins = fill("horse_wins")
  horse_win_rate = shrunk_win_rate(horse_wins, horse_runs, HORSE_PRIOR_RUNS)
  # Without the source's counts (~9% of pre-race rows, never in training),
  # our own known runs and wins are the best stand-in, not zero.
  has_lifetime_stats = col("lifetime_runs").isNotNull()
  lifetime_runs = coalesce(col("lifetime_runs"), horse_runs)
  lifetime_wins = coalesce(col("lifetime_wins"), horse_wins)
  lifetime_win_rate = shrunk_win_rate(lifetime_wins, lifetime_runs, HORSE_PRIOR_RUNS)
  is_debut = horse_runs == 0
  days_since_run = coalesce(datediff(col("race_date"), col("last_run_date")), lit(0))
  has_beaten_lengths = col("last_beaten").isNotNull()
  # No comment (or no known run): no trouble reported.
  last_trouble = coalesce(col("last_trouble") == 1, lit(False))
  recent_trouble_runs = fill("recent_trouble").cast("int")
  has_sp_history = col("last_sp_prob").isNotNull()
  # Class 1 is the top: this race's class minus its last run's, so > 0 = down
  # in class (easier company). Unclassified races (most of Ireland) have none.
  class_change = col("race_class") - col("last_class")
  has_class_change = class_change.isNotNull()
  class_drop = coalesce(class_change, lit(0)).cast("int")
  # The same in prize money (prize_levels): its last run's level with one
  # minus this race's, so > 0 = down in grade. Known for any race we crawled.
  prize_change = col("last_prize_level") - col("prize_level")
  has_prize_change = prize_change.isNotNull()
  prize_drop = coalesce(prize_change, lit(0.0))
  # The rating it last won off in this race type, minus its rating now: > 0 =
  # rated below a mark it has won off. Ratings are per race type (as rating_change).
  mark_gap = col("last_win_type_rating") - col("official_rating")
  has_winning_mark = mark_gap.isNotNull()
  winning_mark_gap = coalesce(mark_gap, lit(0)).cast("int")
  # Speed figures (speed_figures.py) in this race's code, as pounds above the
  # field's average of the runners with one: flat and jumps figures are on
  # different scales, and the field is what the odds are shared across.
  has_speed_figure = col("code_best_speed").isNotNull()
  field_best_speed = avg("code_best_speed").over(field)
  field_last_speed = avg("code_last_speed").over(field)
  speed_diff = coalesce(col("code_best_speed") - field_best_speed, lit(0.0))
  last_speed_diff = coalesce(col("code_last_speed") - field_last_speed, lit(0.0))
  # Run style: where it usually races (1 led ... 4 rear, last 3 runs with a
  # style), the share of those it led, and the pace from the rest of the field:
  # the sum of the other runners' led shares, about how many of them will want
  # to lead. A lone leader can dictate; several burn each other out.
  has_run_style = col("recent_run_style").isNotNull()
  led_share = fill("recent_led", NEUTRAL_LED_SHARE)
  other_leaders = spark_sum(led_share).over(field) - led_share
  # Last run in the other code (flat vs jumps); FALSE on debut.
  switched_code = coalesce(col("last_code") != col("race_code"), lit(False))

  has_jockey = col("jockey_id").isNotNull()
  jockey_rides = fill("jockey_runs")
  jockey_win_rate = shrunk_win_rate(fill("jockey_wins"), jockey_rides, JOCKEY_PRIOR_RIDES)
  trainer_win_rate = shrunk_win_rate(fill("trainer_wins"), fill("trainer_runs"), TRAINER_PRIOR_RUNS)

  def recent_rate(prefix: str, days: int, long_run_rate: Column) -> Column:
    """Shrunk towards the long-run rate, so no recent rides = the usual rate."""
    rides = fill(f"{prefix}_rides_{days}d")
    wins = fill(f"{prefix}_wins_{days}d")
    prior = lit(float(RECENT_PRIOR_RIDES))
    return (wins + long_run_rate * prior) / (rides + prior)

  recent_columns = []
  for prefix, long_run_rate in [("jockey", jockey_win_rate), ("trainer", trainer_win_rate)]:
    for days in RECENT_WINDOWS:
      recent_columns.append(fill(f"{prefix}_rides_{days}d").alias(f"{prefix}_rides_{days}d"))
      recent_columns.append(recent_rate(prefix, days, long_run_rate).alias(f"{prefix}_win_rate_{days}d"))

  # Draw: where this runner is drawn in this snapshot's field (-0.5 lowest
  # stall, +0.5 highest; 0 if no draw or not a flat race), and the course's
  # bias (change in form score from lowest to highest stall), shrunk. Draws
  # come with the race-morning declarations: earlier snapshots are mostly 0.
  highest_draw = spark_max("draw").over(field)
  is_flat = col("race_type") == "FLAT"
  has_draw = is_flat & col("draw").isNotNull() & (highest_draw > 1)
  draw_position = (
    when(has_draw, (col("draw") - 1) / (highest_draw - 1) - lit(0.5))
    .otherwise(lit(0.0))
  )
  draw_races = fill("draw_races")
  shrink = draw_races / (draw_races + lit(float(DRAW_PRIOR_RACES)))
  course_draw_bias = (
    when(is_flat & col("draw_slope").isNotNull(), col("draw_slope") * shrink)
    .otherwise(lit(0.0))
  )

  insights = col("insight_types")
  first_time_headgear = coalesce(exists(insights, lambda insight: insight.startswith("FIRST_TIME_")), lit(False))
  insight_flags = [
    coalesce(array_contains(insights, insight_type), lit(False)).alias(name)
    for name, insight_type in INSIGHTS.items()
  ]
  changes = change_signals(jockey_win_rate, trainer_win_rate)

  return [
    col("ride_id"),
    col("snapshot"),
    col("snapshot_rank"),
    col("race_id"),
    col("race_date"),
    col("horse_id"),
    col("jockey_id"),
    col("trainer_id"),
    col("race_type"),
    col("distance_band"),
    col("going_group"),
    col("official_rating"),
    col("weight_lbs"),
    col("finish_position"),
    col("prize_level"),
    col("region"),
    *[fill(name).alias(name) for name in COUNT_COLUMNS],
    has_handicap.alias("has_handicap"),
    field_size.alias("field_size"),
    field_rated.alias("field_rated"),
    rating_diff.alias("rating_diff"),
    is_unrated.alias("is_unrated"),
    rating_change.alias("rating_change"),
    weight_diff.alias("weight_diff"),
    horse_win_rate.alias("horse_win_rate"),
    is_debut.alias("is_debut"),
    days_since_run.alias("days_since_run"),
    fill("last_form", NEUTRAL_FORM).alias("last_form"),
    fill("recent_form", NEUTRAL_FORM).alias("recent_form"),
    fill("code_last_form", NEUTRAL_FORM).alias("code_last_form"),
    fill("code_recent_form", NEUTRAL_FORM).alias("code_recent_form"),
    switched_code.alias("switched_code"),
    has_jockey.alias("has_jockey"),
    jockey_rides.alias("jockey_rides"),
    jockey_win_rate.alias("jockey_win_rate"),
    trainer_win_rate.alias("trainer_win_rate"),
    *recent_columns,
    has_draw.alias("has_draw"),
    draw_position.alias("draw_position"),
    course_draw_bias.alias("draw_bias"),
    first_time_headgear.alias("first_time_headgear"),
    *insight_flags,
    has_lifetime_stats.alias("has_lifetime_stats"),
    lifetime_runs.alias("lifetime_runs"),
    lifetime_wins.alias("lifetime_wins"),
    lifetime_win_rate.alias("lifetime_win_rate"),
    has_beaten_lengths.alias("has_beaten_lengths"),
    fill("last_beaten", NEUTRAL_BEATEN_LENGTHS).alias("last_beaten_lengths"),
    fill("recent_beaten", NEUTRAL_BEATEN_LENGTHS).alias("recent_beaten_lengths"),
    last_trouble.alias("last_trouble"),
    recent_trouble_runs.alias("recent_trouble_runs"),
    has_sp_history.alias("has_sp_history"),
    fill("last_sp_prob", NEUTRAL_SP_PROB).alias("last_sp_prob"),
    fill("recent_sp_prob", NEUTRAL_SP_PROB).alias("recent_sp_prob"),
    has_class_change.alias("has_class_change"),
    class_drop.alias("class_drop"),
    has_winning_mark.alias("has_winning_mark"),
    winning_mark_gap.alias("winning_mark_gap"),
    has_speed_figure.alias("has_speed_figure"),
    col("code_best_speed").alias("best_speed_figure"),
    speed_diff.alias("speed_diff"),
    last_speed_diff.alias("last_speed_diff"),
    has_run_style.alias("has_run_style"),
    fill("recent_run_style", NEUTRAL_RUN_STYLE).alias("recent_run_style"),
    led_share.alias("led_share"),
    other_leaders.alias("other_leaders"),
    *[signal.alias(name) for name, signal in changes.items()],
    has_prize_change.alias("has_prize_change"),
    prize_drop.alias("prize_drop"),
  ]


def runs_and_wins(history: DataFrame, rides: DataFrame, keys: list[str], prefix: str) -> DataFrame:
  """<prefix>_runs and <prefix>_wins before each race day, per key."""
  for key in keys:
    history = history.where(col(key).isNotNull())
  aggregates = {
    f"{prefix}_runs": spark_sum("run"),
    f"{prefix}_wins": spark_sum("is_win"),
  }
  return as_of(history, rides, keys, aggregates)


def runner_features(
  all_race_files: DataFrame,
  races: DataFrame,
  runners: DataFrame,
  courses: DataFrame,
  levels: DataFrame,
) -> DataFrame:
  """Takes every raw race file (all snapshots) plus the built races, runners and
  courses tables and each race's prize level (prize_levels)."""
  known = known_runs(all_race_files, runners, races, courses).join(levels, "race_id", "left")
  horse_runs = horse_history(known)
  df = with_lifetime_counts(targets(all_race_files, races), horse_runs)
  df = df.join(levels, "race_id", "left")
  rider_runs = ride_history(runners, races)
  # The horse's last run of ours: who trained and rode it, and its headgear.
  last_run = as_of(
    rider_runs,
    df,
    ["horse_id"],
    {
      "own_runs": spark_sum("run"),
      **lasts(last_trainer_id="trainer_id", last_jockey_id="jockey_id", last_headgear="headgear_worn"),
    },
  )
  df = df.join(last_run, ["horse_id", "race_date"], "left")

  horse = as_of(
    horse_runs,
    df,
    ["horse_id"],
    {
      "horse_runs": spark_sum("run"),
      "horse_wins": spark_sum("is_win"),
      "horse_places": spark_sum("is_place"),
      "last_run_date": spark_max("run_date"),
      **lasts("recent_form", "recent_beaten", "recent_trouble", "recent_sp_prob", "recent_run_style", "recent_led"),
      **lasts(
        last_form="form_score",
        last_beaten="beaten",
        last_trouble="trouble",
        last_sp_prob="sp_prob",
        last_class="run_class",
        last_prize_level="run_prize_level",
        last_code="race_code",
      ),
    },
  )
  race_code = as_of(
    horse_runs.where(col("race_code").isNotNull()),
    df,
    ["horse_id", "race_code"],
    {
      "code_runs": spark_sum("run"),
      **lasts("code_recent_form", "code_best_speed", code_last_form="form_score", code_last_speed="speed_figure"),
    },
  )
  race_type = as_of(
    horse_runs.where(col("race_type").isNotNull()),
    df,
    ["horse_id", "race_type"],
    {
      "type_runs": spark_sum("run"),
      "type_wins": spark_sum("is_win"),
      **lasts(last_type_rating="run_rating", last_win_type_rating="win_rating"),
    },
  )
  history = [
    (horse, ["horse_id"]),
    (race_type, ["horse_id", "race_type"]),
    (race_code, ["horse_id", "race_code"]),
    (draw_bias(draw_history(runners, races), df), DRAW_KEYS),
  ]
  for keys, prefix in [("course_shortcode", "course"), ("distance_band", "distance"), ("going_group", "going")]:
    history.append((runs_and_wins(horse_runs, df, ["horse_id", keys], prefix), ["horse_id", keys]))
  for role in ["jockey", "trainer"]:
    key = f"{role}_id"
    history.append((runs_and_wins(rider_runs, df, [key], role), [key]))
    for days in RECENT_WINDOWS:
      history.append((recent_rides(rider_runs, df, key, role, days), [key]))
    # The last run's jockey and trainer: their win rates as of today.
    previous = df.select(col(f"last_{key}").alias(key), "race_date").where(col(key).isNotNull())
    rates = runs_and_wins(rider_runs, previous, [key], f"last_{role}")
    history.append((rates.withColumnRenamed(key, f"last_{key}"), [f"last_{key}"]))
  for aggregates, keys in history:
    df = df.join(aggregates, [*keys, "race_date"], "left")

  return df.select(select_runner_feature_columns())
