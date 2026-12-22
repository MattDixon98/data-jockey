"""Each horse's known runs: our own results plus the source's listings, with
form, beaten distances, SP, run style, class and prize level per run."""

from pyspark.sql import DataFrame, Window
from pyspark.sql.functions import avg, coalesce, col, count, least, lit, log, percentile_approx, row_number, when, year
from pyspark.sql.functions import max as spark_max
from pyspark.sql.functions import sum as spark_sum

from data_jockey import conversions as conv
from data_jockey.build.horse_form import horse_form
from data_jockey.build.utilities import complete_runs, with_snapshot

# Beaten distances are capped here (lengths behind the winner).
MAX_BEATEN_LENGTHS = 30.0
RECENT_RUNS = 3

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
  """Each run in a complete race we crawled in a modelled region, from its result."""
  df = complete_runs(
    runners,
    races,
    "course_id",
    col("race_type").alias("run_type"),
    "distance_yards",
    "going_shortcode",
    "race_class",
  )
  course_codes = courses.select("course_id", col("shortcode").alias("course_shortcode"))
  df = df.join(course_codes, "course_id", "left")
  df = df.withColumn("runner_count", count(lit(1)).over(Window.partitionBy("race_id")))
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
  the race, else the source's previous_results entry from any snapshot's file.

  Every snapshot's file, not only each race's most trusted one (the horse_form
  table), so an entry dropped before t-1 still has its form at t-3. Our own
  results matter for backfilled races: their files list the horse's latest
  runs as of the crawl, mostly after the race."""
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
  area and year), standing in for class (the source only gives a class for
  British races), so races compare across Britain, Ireland and abroad.

  Area = currency + country, Britain and Ireland as one country (so GBP for
  British races, EUR for Irish ones, Northern Ireland's included). The year's
  median takes out prize-money inflation; it is a scale, not a result, so a
  race may count towards its own year's median. 0 = a typical race, ln 2 =
  twice its prize. Gallops only (TROT and NULL race types left out), and only
  a positive winner's prize."""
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
  NULL when we have none), with a form score (conversions.form_score) and
  averages over its last RECENT_RUNS runs, overall and in the same code."""
  position = col("finish_position")
  form_score = conv.form_score(position, col("runner_count"), col("non_finisher_reason"))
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
  run_style = conv.run_style(col("ride_description"))
  # NULL when the comment doesn't say, so it doesn't count either way.
  led = (run_style == 1).cast("int")
  # The market's chance for it at that run: 1 / SP (margin left in; no other
  # runners' prices for listed runs to take it out with).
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
