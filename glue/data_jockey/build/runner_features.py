"""Point-in-time model features: one row per declared runner per snapshot.

Every feature for a race on date D comes only from races before D (`as_of`),
so the past snapshot's rows (the model's training data) see exactly what a
t-1 crawl of the same race would have seen. The source's own lifetime counts,
form figures and last_ran_days are not used: in a past file they already
include the race itself.

Lifetime runs and wins are the source's own career counts (horse_runs only
knows the runs we've seen, at most about 6 before the crawl began). They are
as of the crawl: in a past file they already include the race itself, so past
rows take it off again (a run, and a win if it won): checked 27 Nov against
the race-morning file for 4,382 runners, runs exact for 98.5%, wins exact. A
file crawled long after its race (a backfill) also counts every run since,
which come off too: every run we know of between the race and the file's
latest listed run (with_lifetime_counts). 1 Dec: 58% of the Aug-Nov backfill's
rides had later runs counted, 10% later wins; first fixed from the file's own 6
listed runs only (NULL when they didn't reach back: most older races), then
from every known run (2 Dec). Places are left out: the
source counts each-way places, whose terms depend on the field. Without the
source's counts, our own known runs and wins stand in.

Races in a modelled region only (`conversions.model_region`: UK_IRE and USA),
named in `region`; each region has its own model, trained and priced on that
region's rows only. Only rides that are RUNNERs at that snapshot (the
field the odds are shared across). Built from every snapshot's file, like
odds_snapshots: entries come and go between t-3 and the off, and the field
features follow them.

Horse history (known_runs) is our own result for every complete race we
crawled in a modelled region, plus horse_form rebuilt from every snapshot's file for the rest
(the horse_form table only reads each race's most trusted file), so an entry
that drops out before t-1 still has its form at t-3. Our own results matter for
backfilled races: their files list the horse's latest runs as of the crawl,
mostly after the race, so earlier runs only come from the races themselves. Horses hold separate flat,
hurdle and chase ratings, so ratings are only compared within a race type.
Form is also kept per code (flat vs jumps, `conversions.race_code`): a jumper's
placings over hurdles say little about its chances on the flat.

Speed figures (speed_figures.py) come from our own results only (the
source's listings have no times), per code, compared within the field.

Run style (conversions.run_style) comes from the in-running comments of the
last 3 runs, our own and the source's listings alike; the field's pace is
the other runners' led shares added up.

Changes since the horse's last run of ours (change_signals): a new trainer,
a new jockey (and how much better its win rate is), headgear on or off. From
our own results only, which hold trainer, jockey and headgear as of each race
for every UK/IRE race since Aug 2023.

Recent form of jockeys and trainers: win rates over the last 14 and 30 days,
shrunk towards their own long-run rate, so a quiet fortnight for a busy jockey
reads as "below their normal", not as a bad jockey.

Draw bias (flat only): for each course, surface and distance band, how much a
higher stall has gone with a worse finish in earlier races there (a slope,
shrunk towards no bias when there have been few races), times where this
runner is drawn. Draws are published with the race-morning declarations, so
earlier snapshots mostly have none (neutral 0).

Insights are the source's own flags (first-time headgear, wind surgery, hot
jockey/trainer...). They arrive with the race-morning file: t-1 and earlier
have none, so the flags are FALSE there.

Prize money stands in for class (prize_levels): the source only gives a class
for British races (and few Irish ones), but every race has a winner's prize.
A race's level is its winner's prize against the median winner's prize for
races in the same area (currency, and country outside UK/IRE) and year, as a
log, so a horse's last race and this one compare across Britain and Ireland
and abroad (any race we crawled, the horse's runs abroad included).

Model inputs are never NULL: a gap (debut, unrated, no jockey booked yet at
t-3) gets a neutral value plus a flag column saying so.
"""

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql.functions import array_contains, avg, coalesce, col, count, datediff, exists, last, least, lit, when
from pyspark.sql.functions import array_join, array_max, array_sort, greatest, row_number, split, to_date, transform
from pyspark.sql.functions import log, percentile_approx, year
from pyspark.sql.functions import max as spark_max
from pyspark.sql.functions import sum as spark_sum

from data_jockey import conversions as conv
from data_jockey.build.horse_form import horse_form
from data_jockey.build.utilities import as_of, from_past, latest, rides, with_snapshot

# Shrinkage: a win rate is (wins + PRIOR_WIN_RATE * n) / (runs + n), so a small
# sample stays close to the average (about one winner per ten runners) and
# no history at all gives exactly the average.
PRIOR_WIN_RATE = 0.1
HORSE_PRIOR_RUNS = 3
JOCKEY_PRIOR_RIDES = 20
TRAINER_PRIOR_RUNS = 20
# Recent form: shrunk towards the jockey's/trainer's long-run rate with this
# many rides of prior, over these windows (days before the race day).
RECENT_PRIOR_RIDES = 10
RECENT_WINDOWS = [14, 30]
# Draw bias: shrunk towards no bias with this many earlier races of prior.
DRAW_PRIOR_RACES = 20
# Form score for a horse with no form: halfway between winning (0) and last (1).
NEUTRAL_FORM = 0.5
# Beaten distances: capped here (lengths behind the winner); with no known
# distance, this neutral value plus has_beaten_lengths = false.
MAX_BEATEN_LENGTHS = 30.0
NEUTRAL_BEATEN_LENGTHS = 8.0
# The SP probability at its last runs; with none known, this (about 9/1) plus
# has_sp_history = false.
NEUTRAL_SP_PROB = 0.1
# Run style (conversions.run_style: 1 led ... 4 rear): with no known style,
# the middle of the scale, and about the share of runs that are led.
NEUTRAL_RUN_STYLE = 2.5
NEUTRAL_LED_SHARE = 0.11
RECENT_RUNS = 3


def shrunk_win_rate(wins: Column, runs: Column, prior_runs: int) -> Column:
  prior_wins = lit(PRIOR_WIN_RATE * prior_runs)
  return (wins + prior_wins) / (runs + lit(prior_runs))


# --- The runners being scored ------------------------------------------------


def select_target_columns() -> list[Column]:
  ride = col("ride")
  position = conv.official_position(ride.finish_position, ride.amended_position)
  finish_position = conv.finish_position(ride.ride_status, position)
  distance_yards = conv.distance_yards(col("race_distance"))

  # The file's career counts, as of its crawl (with_lifetime_counts takes off
  # what came after the race), and how far they go: the latest run its
  # previous_results lists (the horse's latest runs when it was crawled).
  stats = ride.horse_lifetime_stats
  listed_dates = transform(ride.horse.previous_results, lambda run: to_date(run.getField("date")))
  is_past = col("snapshot") == "past"
  won_this_race = is_past & coalesce(position == 1, lit(False))

  return [
    ride.ride_reference.id.alias("ride_id"),
    col("snapshot"),
    conv.snapshot_rank(col("snapshot")).alias("snapshot_rank"),
    col("race_id"),
    col("race_date"),
    ride.horse.horse_reference.id.alias("horse_id"),
    ride.jockey.person_reference.id.alias("jockey_id"),
    ride.trainer.business_reference.id.alias("trainer_id"),
    ride.ride_status.alias("status"),
    conv.empty_to_null(col("course_shortcode")).alias("course_shortcode"),
    conv.distance_band(distance_yards).alias("distance_band"),
    col("snapshot_going_shortcode"),
    ride.official_rating.cast("int").alias("official_rating"),
    conv.weight_lbs(ride.handicap).alias("weight_lbs"),
    ride.draw_number.cast("int").alias("draw"),
    transform(ride.insights, lambda insight: insight.type).alias("insight_types"),
    conv.headgear_symbols(ride.headgear).alias("headgear"),
    conv.lifetime_stat(stats, "run_count").alias("_file_runs"),
    conv.lifetime_stat(stats, "win_count").alias("_file_wins"),
    array_max(listed_dates).alias("_counted_to"),
    is_past.cast("int").alias("_this_race"),
    won_this_race.cast("int").alias("_won_this_race"),
    from_past(finish_position).alias("finish_position"),
  ]


def targets(all_race_files: DataFrame, races: DataFrame) -> DataFrame:
  """Every runner in a modelled region at every snapshot, with its race's region, type and going."""
  race_columns = [
    col("race_summary.course_shortcode").alias("course_shortcode"),
    col("race_summary.distance").alias("race_distance"),
    col("race_summary.going_shortcode").alias("snapshot_going_shortcode"),
  ]
  df = rides(with_snapshot(all_race_files), *race_columns).select(select_target_columns())
  df = df.where(col("status") == "RUNNER")
  df = latest(df, ["ride_id", "snapshot"], [col("race_date").desc()])

  # Country and race type from the races table; going from the snapshot's own
  # file when it has one (future files usually don't), else the racecard's.
  race_info = races.select(
    "race_id",
    "country_code",
    "race_type",
    "has_handicap",
    "course_id",
    "surface",
    "race_class",
    col("going_shortcode").alias("card_going_shortcode"),
  )
  df = df.join(race_info, "race_id")
  df = df.withColumn("region", conv.model_region(col("country_code")))
  df = df.where(col("region").isNotNull())
  df = df.withColumn("race_code", conv.race_code(col("race_type")))
  going_shortcode = coalesce(conv.empty_to_null(col("snapshot_going_shortcode")), col("card_going_shortcode"))
  return df.withColumn("going_group", conv.going_group(going_shortcode))


# --- History -----------------------------------------------------------------


KNOWN_RUN_COLUMNS = [
  "horse_id",
  "race_id",
  "race_date",
  "run_type",
  "course_shortcode",
  "distance_yards",
  "going_shortcode",
  "official_rating",
  "runner_count",
  "finish_position",
  "non_finisher_reason",
  "beaten_lengths",
  "ride_description",
  "odds_decimal",
  "race_class",
  "speed_figure",
]


def own_runs(runners: DataFrame, races: DataFrame, courses: DataFrame) -> DataFrame:
  """Each run in a complete race we crawled in a modelled region, from its
  result: the history a backfilled race needs, as its file's previous_results
  are the horse's latest runs as of the crawl, mostly after the race."""
  is_modelled = conv.model_region(col("country_code")).isNotNull()
  is_complete = col("result_status") == "complete"
  race_info = races.where(is_modelled & is_complete).select(
    "race_id",
    "course_id",
    col("race_type").alias("run_type"),
    "distance_yards",
    "going_shortcode",
    "race_class",
  )
  course_codes = courses.select("course_id", col("shortcode").alias("course_shortcode"))

  is_past_runner = (col("snapshot") == "past") & (col("status") == "RUNNER")
  df = runners.where(is_past_runner).join(race_info, "race_id").join(course_codes, "course_id", "left")
  field = Window.partitionBy("race_id")
  df = df.withColumn("runner_count", count(lit(1)).over(field))
  # A non-finisher counts as the most beaten, as it counts as last in the form
  # score. Only for our own results: the source's listing has no distances, so
  # there it would leave a horse's bad runs as its only ones.
  did_not_finish = col("finish_position").isNull() & col("non_finisher_reason").isNotNull()
  beaten_lengths = (
    when(did_not_finish, lit(MAX_BEATEN_LENGTHS))
    .otherwise(col("beaten_lengths"))
  )
  df = df.withColumn("beaten_lengths", beaten_lengths)
  return df.select(KNOWN_RUN_COLUMNS)


def known_runs(all_race_files: DataFrame, runners: DataFrame, races: DataFrame, courses: DataFrame) -> DataFrame:
  """Every run we know of for each horse, once: our own result when we crawled
  the race, else the source's previous_results entry from any snapshot's file."""
  form = horse_form(with_snapshot(all_race_files)).where(col("race_date").isNotNull())
  # The source's listing has no beaten distances or times.
  form = form.withColumn("beaten_lengths", lit(None).cast("double"))
  form = form.withColumn("speed_figure", lit(None).cast("double"))
  listed = form.select(KNOWN_RUN_COLUMNS).withColumn("_source_rank", lit(2))
  ours = own_runs(runners, races, courses).withColumn("_source_rank", lit(1))

  preferred = Window.partitionBy("horse_id", "race_id").orderBy("_source_rank")
  df = ours.unionByName(listed).withColumn("_pick", row_number().over(preferred))
  return df.where(col("_pick") == 1).drop("_pick", "_source_rank")


def prize_levels(races: DataFrame, prizes: DataFrame) -> DataFrame:
  """race_id, prize_level: ln(winner's prize / the median winner's prize in its
  area and year). Area = currency + country, Britain and Ireland as one country
  (so GBP for British races, EUR for Irish ones, Northern Ireland's included).
  The year's median takes out prize-money inflation; it is a scale, not a
  result, so a race may count towards its own year's median. 0 = a typical
  race, ln 2 = twice its prize. Gallops only (TROT and NULL race types left
  out), and only a positive winner's prize."""
  is_uk_ire = col("country_code").isin(conv.UK_IRE_COUNTRY_CODES)
  country = (
    when(is_uk_ire, lit("UK_IRE"))
    .otherwise(col("country_code"))
  )
  is_galloping = conv.race_code(col("race_type")).isNotNull()
  winners_prize = prizes.where(col("position") == 1).select(
    "race_id",
    col("amount").cast("double").alias("_prize"),
    col("currency").alias("_currency"),
  )
  df = races.where(is_galloping).select(
    "race_id",
    country.alias("_country"),
    year("race_date").alias("_year"),
  )
  df = df.join(winners_prize, "race_id")
  has_area = col("_country").isNotNull() & col("_currency").isNotNull() & col("_year").isNotNull()
  df = df.where(has_area & (col("_prize") > 0))

  area = ["_country", "_currency", "_year"]
  medians = df.groupBy(*area).agg(percentile_approx("_prize", 0.5).alias("_median"))
  df = df.join(medians, area)
  prize_level = log(col("_prize") / col("_median"))
  return df.select("race_id", prize_level.alias("prize_level"))


def horse_history(known: DataFrame) -> DataFrame:
  """Each known run of each horse (known_runs plus its race's prize_level,
  NULL when we have none), with a form score: 0 = won, 1 = last or didn't
  finish, scaled by field size in between."""
  position = col("finish_position")
  runner_count = col("runner_count")
  did_not_finish = position.isNull() & col("non_finisher_reason").isNotNull()
  has_placing = position.isNotNull() & (runner_count > 1)
  share_beaten = least((position - 1) / (runner_count - 1), lit(1.0))
  form_score = (
    when(did_not_finish, lit(1.0))
    .when(has_placing, share_beaten)
    .otherwise(lit(None))
  )
  is_win = coalesce((position == 1).cast("int"), lit(0))
  is_place = coalesce((position <= 3).cast("int"), lit(0))
  # Lengths behind the winner, capped: past the cap it was well beaten either
  # way. (least() skips NULLs, so a run without a distance needs its own case.)
  has_lengths = col("beaten_lengths").isNotNull()
  beaten = (
    when(has_lengths, least(col("beaten_lengths"), lit(MAX_BEATEN_LENGTHS)))
    .otherwise(lit(None))
  )
  # The rating it won off (wins only): its "winning mark".
  win_rating = (
    when(is_win == 1, col("official_rating"))
    .otherwise(lit(None))
  )
  # The market's chance for it at that run: 1 / SP (margin left in; no other
  # runners' prices for listed runs to take it out with).
  run_style = conv.run_style(col("ride_description"))
  # NULL when the comment doesn't say, so it doesn't count either way.
  led = (run_style == 1).cast("int")
  has_sp = col("odds_decimal") > 1
  sp_prob = (
    when(has_sp, lit(1.0) / col("odds_decimal"))
    .otherwise(lit(None))
  )

  df = known.select(
    "horse_id",
    "race_date",
    col("race_date").alias("run_date"),
    col("run_type").alias("race_type"),
    conv.race_code(col("run_type")).alias("race_code"),
    "course_shortcode",
    conv.distance_band(col("distance_yards")).alias("distance_band"),
    conv.going_group(col("going_shortcode")).alias("going_group"),
    col("official_rating").alias("run_rating"),
    lit(1).alias("run"),
    is_win.alias("is_win"),
    is_place.alias("is_place"),
    form_score.alias("form_score"),
    beaten.alias("beaten"),
    conv.had_trouble(col("ride_description")).cast("int").alias("trouble"),
    run_style.alias("run_style"),
    led.alias("led"),
    sp_prob.alias("sp_prob"),
    col("race_class").alias("run_class"),
    col("prize_level").alias("run_prize_level"),
    win_rating.alias("win_rating"),
    "speed_figure",
  )

  recent_runs = (
    Window.partitionBy("horse_id")
    .orderBy("race_date")
    .rowsBetween(-(RECENT_RUNS - 1), Window.currentRow)
  )
  recent_code_runs = (
    Window.partitionBy("horse_id", "race_code")
    .orderBy("race_date")
    .rowsBetween(-(RECENT_RUNS - 1), Window.currentRow)
  )
  return (
    df.withColumn("recent_form", avg("form_score").over(recent_runs))
    .withColumn("code_recent_form", avg("form_score").over(recent_code_runs))
    .withColumn("code_best_speed", spark_max("speed_figure").over(recent_code_runs))
    .withColumn("recent_beaten", avg("beaten").over(recent_runs))
    .withColumn("recent_trouble", spark_sum("trouble").over(recent_runs))
    .withColumn("recent_sp_prob", avg("sp_prob").over(recent_runs))
    .withColumn("recent_run_style", avg("run_style").over(recent_runs))
    .withColumn("recent_led", avg("led").over(recent_runs))
  )


def ride_history(runners: DataFrame, races: DataFrame) -> DataFrame:
  """Every ride in a complete race in a modelled region, for jockey and
  trainer win rates (across regions: a jockey or trainer is the same one
  abroad),
  and each horse's trainer, jockey and headgear at its last run (our own
  results: the source's listing of earlier runs has none of them). Headgear
  as sorted symbols, '' for none, so 'none' isn't skipped as NULL."""
  is_modelled = conv.model_region(col("country_code")).isNotNull()
  is_complete = col("result_status") == "complete"
  complete_races = races.where(is_modelled & is_complete).select("race_id")

  is_past_runner = (col("snapshot") == "past") & (col("status") == "RUNNER")
  is_win = coalesce((col("finish_position") == 1).cast("int"), lit(0))
  return runners.where(is_past_runner).join(complete_races, "race_id").select(
    "horse_id",
    "jockey_id",
    "trainer_id",
    "race_date",
    lit(1).alias("run"),
    is_win.alias("is_win"),
    headgear_set(col("headgear")).alias("headgear_worn"),
  )


def headgear_set(headgear: Column) -> Column:
  """Headgear symbols ('t,b') sorted ('b,t'), '' for none: comparable between runs."""
  symbols = array_sort(split(coalesce(headgear, lit("")), ","))
  return array_join(symbols, ",")


def change_signals(jockey_win_rate: Column, trainer_win_rate: Column) -> dict[str, Column]:
  """What changed since the horse's last run in our own results: trainer
  (a new stable), jockey, headgear (on, off or different), and how much
  better the new jockey's or trainer's win rate is than the last one's (as of
  today; 0 when unchanged). All FALSE / 0 without a last run of ours. Headgear
  is declared late: t-2/t-3 rows may not have it yet."""
  has_last_run = coalesce(col("own_runs") > 0, lit(False))

  def changed(now: str, before: str) -> Column:
    is_known = col(now).isNotNull() & col(before).isNotNull()
    return coalesce(has_last_run & is_known & (col(now) != col(before)), lit(False))

  trainer_changed = changed("trainer_id", "last_trainer_id")
  jockey_changed = changed("jockey_id", "last_jockey_id")
  headgear_now = headgear_set(col("headgear"))
  last_headgear = col("last_headgear")
  headgear_on = coalesce(has_last_run & (headgear_now != "") & (last_headgear == ""), lit(False))
  headgear_off = coalesce(has_last_run & (headgear_now == "") & (last_headgear != ""), lit(False))
  headgear_changed = coalesce(has_last_run & (headgear_now != last_headgear), lit(False))

  def zero_if_null(name: str) -> Column:
    return coalesce(col(name), lit(0))

  last_jockey_rate = shrunk_win_rate(zero_if_null("last_jockey_wins"), zero_if_null("last_jockey_runs"), JOCKEY_PRIOR_RIDES)
  last_trainer_rate = shrunk_win_rate(
    zero_if_null("last_trainer_wins"),
    zero_if_null("last_trainer_runs"),
    TRAINER_PRIOR_RUNS,
  )
  jockey_upgrade = (
    when(jockey_changed, jockey_win_rate - last_jockey_rate)
    .otherwise(lit(0.0))
  )
  trainer_upgrade = (
    when(trainer_changed, trainer_win_rate - last_trainer_rate)
    .otherwise(lit(0.0))
  )
  return {
    "has_last_own_run": has_last_run,
    "trainer_changed": trainer_changed,
    "jockey_changed": jockey_changed,
    "headgear_on": headgear_on,
    "headgear_off": headgear_off,
    "headgear_changed": headgear_changed,
    "jockey_upgrade": jockey_upgrade,
    "trainer_upgrade": trainer_upgrade,
  }


def draw_history(runners: DataFrame, races: DataFrame) -> DataFrame:
  """Each drawn runner in a complete flat race in a modelled region (draw bias
  is per course, so regions don't mix): where it was drawn
  (draw_x: -0.5 = lowest stall, +0.5 = highest) and how it finished (form
  score, 0 = won, 1 = last or didn't finish), with the sums a least-squares
  slope of form on draw needs. One row per race also carries race_start = 1."""
  is_modelled = conv.model_region(col("country_code")).isNotNull()
  is_complete = col("result_status") == "complete"
  is_flat = col("race_type") == "FLAT"
  flat_races = races.where(is_modelled & is_complete & is_flat).select(
    "race_id",
    "course_id",
    "surface",
    conv.distance_band(col("distance_yards")).alias("distance_band"),
  )

  is_drawn_runner = (col("snapshot") == "past") & (col("status") == "RUNNER") & col("draw").isNotNull()
  has_keys = col("course_id").isNotNull() & col("surface").isNotNull() & col("distance_band").isNotNull()
  df = runners.where(is_drawn_runner).join(flat_races.where(has_keys), "race_id")

  race = Window.partitionBy("race_id")
  field = count(lit(1)).over(race)
  highest_draw = spark_max("draw").over(race)
  draw_x = (col("draw") - 1) / (highest_draw - 1) - lit(0.5)
  did_not_finish = col("finish_position").isNull() & col("non_finisher_reason").isNotNull()
  has_placing = col("finish_position").isNotNull()
  share_beaten = least((col("finish_position") - 1) / (field - 1), lit(1.0))
  form_score = (
    when(did_not_finish, lit(1.0))
    .when(has_placing, share_beaten)
    .otherwise(lit(None))
  )
  first_in_race = row_number().over(race.orderBy("ride_id")) == 1

  df = (
    df.withColumn("_field", field)
    .withColumn("_highest_draw", highest_draw)
    .withColumn("draw_x", draw_x)
    .withColumn("form_score", form_score)
    .withColumn("race_start", first_in_race.cast("int"))
  )
  # A race needs two drawn runners for "high vs low" to mean anything.
  df = df.where((col("_field") > 1) & (col("_highest_draw") > 1) & col("form_score").isNotNull())
  return df.select(
    "course_id",
    "surface",
    "distance_band",
    "race_date",
    "race_start",
    lit(1).alias("run"),
    col("draw_x").alias("x"),
    col("form_score").alias("y"),
    (col("draw_x") * col("form_score")).alias("xy"),
    (col("draw_x") * col("draw_x")).alias("xx"),
  )


def draw_bias(history: DataFrame, rides: DataFrame) -> DataFrame:
  """Per (course, surface, distance band) and race day: the earlier races and
  the least-squares slope of form score on draw, before shrinking."""
  sums = as_of(
    history,
    rides,
    DRAW_KEYS,
    {
      "draw_races": spark_sum("race_start"),
      "_n": spark_sum("run"),
      "_sx": spark_sum("x"),
      "_sy": spark_sum("y"),
      "_sxy": spark_sum("xy"),
      "_sxx": spark_sum("xx"),
    },
  )
  covariance = col("_n") * col("_sxy") - col("_sx") * col("_sy")
  spread = col("_n") * col("_sxx") - col("_sx") * col("_sx")
  slope = (
    when(spread > 0, covariance / spread)
    .otherwise(lit(None))
  )
  return sums.select(*DRAW_KEYS, "race_date", "draw_races", slope.alias("draw_slope"))


DRAW_KEYS = ["course_id", "surface", "distance_band"]


def recent_rides(rider_runs: DataFrame, rides: DataFrame, key: str, prefix: str, days: int) -> DataFrame:
  """<prefix>_rides_<days>d and <prefix>_wins_<days>d in the `days` days before each race day."""
  history = rider_runs.where(col(key).isNotNull())
  aggregates = {
    f"{prefix}_rides_{days}d": spark_sum("run"),
    f"{prefix}_wins_{days}d": spark_sum("is_win"),
  }
  return as_of(history, rides, [key], aggregates, days=days)


def runs_and_wins(history: DataFrame, rides: DataFrame, keys: list[str], prefix: str) -> DataFrame:
  """<prefix>_runs and <prefix>_wins before each race day, per key."""
  has_keys = [col(key).isNotNull() for key in keys]
  for has_key in has_keys:
    history = history.where(has_key)
  aggregates = {
    f"{prefix}_runs": spark_sum("run"),
    f"{prefix}_wins": spark_sum("is_win"),
  }
  return as_of(history, rides, keys, aggregates)


# --- The table ---------------------------------------------------------------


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

  def zero_if_null(name: str) -> Column:
    return coalesce(col(name), lit(0))

  horse_runs = zero_if_null("horse_runs")
  horse_wins = zero_if_null("horse_wins")
  horse_win_rate = shrunk_win_rate(horse_wins, horse_runs, HORSE_PRIOR_RUNS)
  # Without the source's counts (~9% of pre-race rows, never in training),
  # our own known runs and wins are the best stand-in, not zero.
  has_lifetime_stats = col("lifetime_runs").isNotNull()
  lifetime_runs = coalesce(col("lifetime_runs"), horse_runs)
  lifetime_wins = coalesce(col("lifetime_wins"), horse_wins)
  lifetime_win_rate = shrunk_win_rate(lifetime_wins, lifetime_runs, HORSE_PRIOR_RUNS)
  is_debut = horse_runs == 0
  days_since_run = coalesce(datediff(col("race_date"), col("last_run_date")), lit(0))
  last_form = coalesce(col("last_form"), lit(NEUTRAL_FORM))
  has_beaten_lengths = col("last_beaten").isNotNull()
  last_beaten_lengths = coalesce(col("last_beaten"), lit(NEUTRAL_BEATEN_LENGTHS))
  recent_beaten_lengths = coalesce(col("recent_beaten"), lit(NEUTRAL_BEATEN_LENGTHS))
  # No comment (or no known run): no trouble reported.
  last_trouble = coalesce(col("last_trouble") == 1, lit(False))
  recent_trouble_runs = coalesce(col("recent_trouble"), lit(0)).cast("int")
  has_sp_history = col("last_sp_prob").isNotNull()
  last_sp_prob = coalesce(col("last_sp_prob"), lit(NEUTRAL_SP_PROB))
  recent_sp_prob = coalesce(col("recent_sp_prob"), lit(NEUTRAL_SP_PROB))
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
  recent_form = coalesce(col("recent_form"), lit(NEUTRAL_FORM))
  code_last_form = coalesce(col("code_last_form"), lit(NEUTRAL_FORM))
  code_recent_form = coalesce(col("code_recent_form"), lit(NEUTRAL_FORM))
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
  recent_run_style = coalesce(col("recent_run_style"), lit(NEUTRAL_RUN_STYLE))
  led_share = coalesce(col("recent_led"), lit(NEUTRAL_LED_SHARE))
  other_leaders = spark_sum(led_share).over(field) - led_share
  # Last run in the other code (flat vs jumps); FALSE on debut.
  switched_code = coalesce(col("last_code") != col("race_code"), lit(False))

  has_jockey = col("jockey_id").isNotNull()
  jockey_rides = zero_if_null("jockey_runs")
  jockey_win_rate = shrunk_win_rate(zero_if_null("jockey_wins"), jockey_rides, JOCKEY_PRIOR_RIDES)
  trainer_runs = zero_if_null("trainer_runs")
  trainer_win_rate = shrunk_win_rate(zero_if_null("trainer_wins"), trainer_runs, TRAINER_PRIOR_RUNS)

  def recent_rate(prefix: str, days: int, long_run_rate: Column) -> Column:
    """Shrunk towards the long-run rate, so no recent rides = the usual rate."""
    rides = zero_if_null(f"{prefix}_rides_{days}d")
    wins = zero_if_null(f"{prefix}_wins_{days}d")
    prior = lit(float(RECENT_PRIOR_RIDES))
    return (wins + long_run_rate * prior) / (rides + prior)

  recent_columns = []
  for prefix, long_run_rate in [("jockey", jockey_win_rate), ("trainer", trainer_win_rate)]:
    for days in RECENT_WINDOWS:
      recent_columns.append(zero_if_null(f"{prefix}_rides_{days}d").alias(f"{prefix}_rides_{days}d"))
      recent_columns.append(recent_rate(prefix, days, long_run_rate).alias(f"{prefix}_win_rate_{days}d"))

  # Draw: where this runner is drawn in this snapshot's field (-0.5 lowest
  # stall, +0.5 highest; 0 if no draw or not a flat race), and the course's
  # bias (change in form score from lowest to highest stall), shrunk.
  highest_draw = spark_max("draw").over(field)
  is_flat = col("race_type") == "FLAT"
  has_draw = is_flat & col("draw").isNotNull() & (highest_draw > 1)
  draw_position = (
    when(has_draw, (col("draw") - 1) / (highest_draw - 1) - lit(0.5))
    .otherwise(lit(0.0))
  )
  draw_races = zero_if_null("draw_races")
  shrink = draw_races / (draw_races + lit(float(DRAW_PRIOR_RACES)))
  course_draw_bias = (
    when(is_flat & col("draw_slope").isNotNull(), col("draw_slope") * shrink)
    .otherwise(lit(0.0))
  )

  insights = col("insight_types")

  def has_insight(insight_type: str) -> Column:
    return coalesce(array_contains(insights, insight_type), lit(False))

  first_time_headgear = coalesce(exists(insights, lambda insight: insight.startswith("FIRST_TIME_")), lit(False))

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
    has_handicap.alias("has_handicap"),
    col("distance_band"),
    col("going_group"),
    field_size.alias("field_size"),
    col("official_rating"),
    rating_diff.alias("rating_diff"),
    is_unrated.alias("is_unrated"),
    rating_change.alias("rating_change"),
    col("weight_lbs"),
    weight_diff.alias("weight_diff"),
    horse_runs.alias("horse_runs"),
    horse_wins.alias("horse_wins"),
    zero_if_null("horse_places").alias("horse_places"),
    horse_win_rate.alias("horse_win_rate"),
    is_debut.alias("is_debut"),
    days_since_run.alias("days_since_run"),
    last_form.alias("last_form"),
    recent_form.alias("recent_form"),
    zero_if_null("type_runs").alias("type_runs"),
    zero_if_null("type_wins").alias("type_wins"),
    zero_if_null("course_runs").alias("course_runs"),
    zero_if_null("course_wins").alias("course_wins"),
    zero_if_null("distance_runs").alias("distance_runs"),
    zero_if_null("distance_wins").alias("distance_wins"),
    zero_if_null("going_runs").alias("going_runs"),
    zero_if_null("going_wins").alias("going_wins"),
    has_jockey.alias("has_jockey"),
    jockey_rides.alias("jockey_rides"),
    jockey_win_rate.alias("jockey_win_rate"),
    trainer_runs.alias("trainer_runs"),
    trainer_win_rate.alias("trainer_win_rate"),
    col("finish_position"),
    field_rated.alias("field_rated"),
    zero_if_null("code_runs").alias("code_runs"),
    code_last_form.alias("code_last_form"),
    code_recent_form.alias("code_recent_form"),
    switched_code.alias("switched_code"),
    *recent_columns,
    has_draw.alias("has_draw"),
    draw_position.alias("draw_position"),
    draw_races.alias("draw_races"),
    course_draw_bias.alias("draw_bias"),
    first_time_headgear.alias("first_time_headgear"),
    has_insight("WIND_SURGERY_SINCE_LAST_RUN").alias("wind_surgery"),
    has_insight("AHEAD_OF_THE_HANDICAPPER").alias("ahead_of_handicapper"),
    has_insight("HOT_JOCKEY").alias("hot_jockey"),
    has_insight("HOT_TRAINER").alias("hot_trainer"),
    has_insight("TRAVELLERS_CHECK").alias("travellers_check"),
    has_lifetime_stats.alias("has_lifetime_stats"),
    lifetime_runs.alias("lifetime_runs"),
    lifetime_wins.alias("lifetime_wins"),
    lifetime_win_rate.alias("lifetime_win_rate"),
    has_beaten_lengths.alias("has_beaten_lengths"),
    last_beaten_lengths.alias("last_beaten_lengths"),
    recent_beaten_lengths.alias("recent_beaten_lengths"),
    last_trouble.alias("last_trouble"),
    recent_trouble_runs.alias("recent_trouble_runs"),
    has_sp_history.alias("has_sp_history"),
    last_sp_prob.alias("last_sp_prob"),
    recent_sp_prob.alias("recent_sp_prob"),
    has_class_change.alias("has_class_change"),
    class_drop.alias("class_drop"),
    has_winning_mark.alias("has_winning_mark"),
    winning_mark_gap.alias("winning_mark_gap"),
    has_speed_figure.alias("has_speed_figure"),
    col("code_best_speed").alias("best_speed_figure"),
    speed_diff.alias("speed_diff"),
    last_speed_diff.alias("last_speed_diff"),
    has_run_style.alias("has_run_style"),
    recent_run_style.alias("recent_run_style"),
    led_share.alias("led_share"),
    other_leaders.alias("other_leaders"),
    *[signal.alias(name) for name, signal in change_signals(jockey_win_rate, trainer_win_rate).items()],
    col("prize_level"),
    has_prize_change.alias("has_prize_change"),
    prize_drop.alias("prize_drop"),
    col("region"),
  ]


def with_lifetime_counts(targets: DataFrame, horse_runs: DataFrame) -> DataFrame:
  """lifetime_runs and lifetime_wins before each race, from the file's counts.

  Those are as of the crawl, which reaches to the latest run its
  previous_results lists: a past file's include the race itself (taken off
  for past rows), and a file crawled long after its race (a backfill) every
  run since. Those later runs come off too: every run we know of (horse_runs,
  our own results plus every file's listings) after the race and up to that
  latest listed run. Next-day and race-morning files have none. A foreign run
  nobody listed would be missed, leaving the count a little high.
  """
  window = targets.where(col("_counted_to") > col("race_date")).select(
    "ride_id",
    "snapshot",
    "horse_id",
    col("race_date").alias("_from"),
    "_counted_to",
  )
  runs = horse_runs.select(col("horse_id").alias("_horse_id"), "run_date", "is_win")
  is_same_horse = col("horse_id") == col("_horse_id")
  is_after_race = col("run_date") > col("_from")
  is_counted = col("run_date") <= col("_counted_to")
  later = window.join(runs, is_same_horse & is_after_race & is_counted).groupBy("ride_id", "snapshot").agg(
    count(lit(1)).alias("_later_runs"),
    spark_sum("is_win").alias("_later_wins"),
  )
  df = targets.join(later, ["ride_id", "snapshot"], "left")
  later_runs = coalesce(col("_later_runs"), lit(0))
  later_wins = coalesce(col("_later_wins"), lit(0))
  # greatest() skips NULLs: no counts from the source must stay NULL (known runs stand in).
  has_counts = col("_file_runs").isNotNull() & col("_file_wins").isNotNull()
  lifetime_runs = (
    when(has_counts, greatest(col("_file_runs") - later_runs - col("_this_race"), lit(0)))
    .otherwise(lit(None))
  )
  lifetime_wins = (
    when(has_counts, greatest(col("_file_wins") - later_wins - col("_won_this_race"), lit(0)))
    .otherwise(lit(None))
  )
  df = df.withColumn("lifetime_runs", lifetime_runs).withColumn("lifetime_wins", lifetime_wins)
  helpers = ["_file_runs", "_file_wins", "_counted_to", "_this_race", "_won_this_race", "_later_runs", "_later_wins"]
  return df.drop(*helpers)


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
      "last_trainer_id": last("trainer_id", ignorenulls=True),
      "last_jockey_id": last("jockey_id", ignorenulls=True),
      "last_headgear": last("headgear_worn", ignorenulls=True),
    },
  )
  df = df.join(last_run, ["horse_id", "race_date"], "left")
  drawn_runs = draw_history(runners, races)

  horse = as_of(
    horse_runs,
    df,
    ["horse_id"],
    {
      "horse_runs": spark_sum("run"),
      "horse_wins": spark_sum("is_win"),
      "horse_places": spark_sum("is_place"),
      "last_run_date": spark_max("run_date"),
      "last_form": last("form_score", ignorenulls=True),
      "recent_form": last("recent_form", ignorenulls=True),
      "last_beaten": last("beaten", ignorenulls=True),
      "recent_beaten": last("recent_beaten", ignorenulls=True),
      "last_trouble": last("trouble", ignorenulls=True),
      "recent_trouble": last("recent_trouble", ignorenulls=True),
      "last_sp_prob": last("sp_prob", ignorenulls=True),
      "last_class": last("run_class", ignorenulls=True),
      "last_prize_level": last("run_prize_level", ignorenulls=True),
      "recent_sp_prob": last("recent_sp_prob", ignorenulls=True),
      "last_code": last("race_code", ignorenulls=True),
      "recent_run_style": last("recent_run_style", ignorenulls=True),
      "recent_led": last("recent_led", ignorenulls=True),
    },
  )
  race_code = as_of(
    horse_runs.where(col("race_code").isNotNull()),
    df,
    ["horse_id", "race_code"],
    {
      "code_runs": spark_sum("run"),
      "code_last_form": last("form_score", ignorenulls=True),
      "code_recent_form": last("code_recent_form", ignorenulls=True),
      "code_last_speed": last("speed_figure", ignorenulls=True),
      "code_best_speed": last("code_best_speed", ignorenulls=True),
    },
  )
  race_type = as_of(
    horse_runs.where(col("race_type").isNotNull()),
    df,
    ["horse_id", "race_type"],
    {
      "type_runs": spark_sum("run"),
      "type_wins": spark_sum("is_win"),
      "last_type_rating": last("run_rating", ignorenulls=True),
      "last_win_type_rating": last("win_rating", ignorenulls=True),
    },
  )
  history = [
    (horse, ["horse_id"]),
    (race_type, ["horse_id", "race_type"]),
    (race_code, ["horse_id", "race_code"]),
    (runs_and_wins(horse_runs, df, ["horse_id", "course_shortcode"], "course"), ["horse_id", "course_shortcode"]),
    (runs_and_wins(horse_runs, df, ["horse_id", "distance_band"], "distance"), ["horse_id", "distance_band"]),
    (runs_and_wins(horse_runs, df, ["horse_id", "going_group"], "going"), ["horse_id", "going_group"]),
    (runs_and_wins(rider_runs, df, ["jockey_id"], "jockey"), ["jockey_id"]),
    (runs_and_wins(rider_runs, df, ["trainer_id"], "trainer"), ["trainer_id"]),
    (draw_bias(drawn_runs, df), DRAW_KEYS),
  ]
  # The last run's jockey and trainer: their win rates as of today.
  for role in ["jockey", "trainer"]:
    previous = df.select(col(f"last_{role}_id").alias(f"{role}_id"), "race_date")
    rates = runs_and_wins(rider_runs, previous.where(col(f"{role}_id").isNotNull()), [f"{role}_id"], f"last_{role}")
    history.append((rates.withColumnRenamed(f"{role}_id", f"last_{role}_id"), [f"last_{role}_id"]))
  for key, prefix in [("jockey_id", "jockey"), ("trainer_id", "trainer")]:
    for days in RECENT_WINDOWS:
      history.append((recent_rides(rider_runs, df, key, prefix, days), [key]))
  for aggregates, keys in history:
    df = df.join(aggregates, [*keys, "race_date"], "left")

  return df.select(select_runner_feature_columns())
