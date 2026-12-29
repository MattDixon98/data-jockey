"""How good our odds and our undervalued picks have been: model_scorecard and
model_calibration.

Only out-of-sample rows (in_sample = false) of races that have been run, from
model_value. Each region (runner_features.region: UK_IRE, USA, FR) is graded on
its own, by its own models, and all regions together. Two views of each race:
  after_race  the past rows: our odds vs SP, on the final field
  site_pick   the race-morning (today) row, or t-1 if there was no today
              crawl: what the site showed before the race

Profit and "did flagged runners beat the market's expectation" always use
SP, the final official price a bet is settled at, whichever view flagged
the runner. A flagged runner that didn't run (won is NULL) is a void bet.

Next to the flags, two simple strategies to measure them against: 1 unit per
race on our favourite (model_rank 1) and on the market's (market_rank 1, SP
for after_race, the forecast for site_pick), also settled at SP. Joint
favourites split the unit, so each strategy stakes exactly 1 unit per race.
The same favourites are also backed to place: the place half of an each-way
bet at SP, on standard each-way terms for the field that ran
(conv.each_way_places and each_way_fraction). It pays fraction x (SP - 1) when
the horse finishes in the places; races under 5 runners have no place bet.

Closing line value (site_pick only): did the market move our way between the
race-morning forecast and SP? Each price as a margin-free probability, a
runner's move is ln(SP probability / forecast probability), positive when it
shortened. For the flags: their average move with a 95% range, and the share
that shortened. For every runner we disagreed with the forecast about: the share
whose move went our way (shortened when we rated it higher, drifted when lower),
0.5 if we know nothing the market doesn't. It settles far faster than profit:
every runner counts, not just winners. The forecast is a printed prediction,
not a price anyone bet at, so this says whether we see the market's late
information coming, not what a bet would have made.

The forecast is also a weaker guide than SP, so moving "our way" from it
partly means being closer to SP than the forecast was. The fairer test starts
from a real market: the on-course opening show (odds_history seq 1, minutes
before the off), margin removed the same way. Of the runners we disagreed with
the opening show about, the share that moved our way by SP (open_moved_*,
site_pick only). A runner with no show (it happens, even to fancied ones)
counts at its SP: no move.

model_scorecard has one row per view, period (all time, each month, each
day, each model version), race group (all, flat, jumps) and region (all,
UK_IRE, USA, FR); model_calibration one per view, source, band and region. With few races the
numbers swing a lot by chance, so the flags carry a z-score and a 95% range
on their return.
"""

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql.functions import (
  array,
  avg,
  coalesce,
  col,
  count,
  countDistinct,
  date_format,
  explode,
  lit,
  ln,
  stddev_samp,
  struct,
  when,
)
from pyspark.sql.functions import max as spark_max
from pyspark.sql.functions import min as spark_min
from pyspark.sql.functions import rank as spark_rank
from pyspark.sql.functions import sqrt as spark_sqrt
from pyspark.sql.functions import sum as spark_sum

from data_jockey import conversions as conv
from data_jockey.build.model_value import with_market_probabilities

# Probability bands for model_calibration (lower bound inclusive).
CALIBRATION_BANDS = [0.0, 0.05, 0.1, 0.2, 0.3, 0.5, 1.0]
# 95% of a normal distribution lies within this many standard errors.
Z_95 = 1.96


# --- The two views ----------------------------------------------------------


def site_pick_rows(value: DataFrame) -> DataFrame:
  """Each race's race-morning (today) rows, or its t-1 rows if it has no today rows."""
  pre_race = value.where(col("snapshot").isin("today", "t-1"))
  race = Window.partitionBy("race_id")
  is_today = (col("snapshot") == "today").cast("int")
  # Window results have to be columns before they can be filtered on.
  pre_race = pre_race.withColumn("_has_today", spark_max(is_today).over(race) == 1)
  wanted = (
    when(col("_has_today"), col("snapshot") == "today")
    .otherwise(col("snapshot") == "t-1")
  )
  return pre_race.where(wanted).drop("_has_today").withColumn("view", lit("site_pick"))


def with_opening_show(df: DataFrame, odds_history: DataFrame) -> DataFrame:
  """open_prob for each row: its opening-show price (odds_history seq 1), or
  its SP if it had no show (some runners, even fancied ones, have none: counted
  as no move), margin removed with Shin's method per view and race, as SP's is.
  NULL for a race where a runner has neither."""
  shows = odds_history.where((col("seq") == 1) & (col("odds_decimal") > 1)).select(
    "ride_id",
    col("odds_decimal").alias("_show_decimal"),
  )
  df = df.join(shows, "ride_id", "left")
  open_decimal = coalesce(col("_show_decimal"), col("sp_decimal"))
  prices = df.select(
    "ride_id",
    "race_id",
    col("view").alias("snapshot"),  # with_market_probabilities works per race and "snapshot"
    open_decimal.alias("market_odds_decimal"),
  )
  view_race = Window.partitionBy("race_id", "snapshot")
  missing = spark_sum((~(col("market_odds_decimal") > 1) | col("market_odds_decimal").isNull()).cast("int"))
  prices = prices.withColumn("_missing", missing.over(view_race)).where(col("_missing") == 0).drop("_missing")
  probs = with_market_probabilities(prices).select(
    "ride_id",
    col("snapshot").alias("view"),
    col("market_prob").alias("open_prob"),
  )
  return df.drop("_show_decimal").join(probs, ["ride_id", "view"], "left")


def graded_view_rows(value: DataFrame, races: DataFrame, odds_history: DataFrame) -> DataFrame:
  """Both views' rows for out-of-sample races that have been run (exactly one
  winner among the view's runners), with each runner's SP and SP probability,
  its opening-show probability, our and the market's rank in the race, and its
  race group."""
  after_race = value.where(col("snapshot") == "past").withColumn("view", lit("after_race"))
  df = after_race.unionByName(site_pick_rows(value))
  df = df.where(~col("in_sample") & col("won").isNotNull())

  view_race = Window.partitionBy("view", "race_id")
  winners = spark_sum(col("won").cast("int")).over(view_race)
  df = df.withColumn("_winners", winners).where(col("_winners") == 1).drop("_winners")
  # The runners that ran (won is NULL for the rest), for the each-way terms.
  df = df.withColumn("_ran", count(lit(1)).over(view_race))

  # SP for every row, from the race's past row (also for site_pick rows).
  sp = value.where(col("snapshot") == "past").select(
    col("ride_id"),
    col("market_odds_decimal").alias("sp_decimal"),
    col("market_prob").alias("sp_prob"),
  )
  df = df.join(sp, "ride_id", "left")
  df = with_opening_show(df, odds_history)

  by_model = Window.partitionBy("view", "race_id").orderBy(col("model_prob").desc())
  by_market = Window.partitionBy("view", "race_id").orderBy(col("market_prob").desc())
  race_details = races.select("race_id", "race_type", "has_handicap")
  df = df.join(race_details, "race_id", "left")
  has_handicap = coalesce(col("has_handicap"), lit(False))
  places = conv.each_way_places(col("_ran"), has_handicap)
  place_fraction = conv.each_way_fraction(col("_ran"), has_handicap)
  placed = coalesce(col("finish_position") <= places, lit(False))
  df = (
    df.withColumn("places", places)
    .withColumn("place_fraction", place_fraction)
    .withColumn("placed", placed)
    .drop("_ran", "has_handicap")
  )
  race_code = conv.race_code(col("race_type"))
  race_group = (
    when(race_code == "FLAT", lit("flat"))
    .when(race_code == "JUMPS", lit("jumps"))
    .otherwise(lit("unknown"))
  )
  return (
    df.withColumn("model_rank", spark_rank().over(by_model))
    .withColumn("market_rank", spark_rank().over(by_market))
    .withColumn("race_group", race_group)
  )


# --- model_scorecard --------------------------------------------------------


def with_regions(df: DataFrame) -> DataFrame:
  """Each row twice: once with region "all", once with its own region (UK_IRE, USA, FR)."""
  regions = array(lit("all"), col("region"))
  return df.withColumn("region", explode(regions))


def with_breakdowns(df: DataFrame) -> DataFrame:
  """Each row once per period (all time, its month, its day, its model version), race group (all, and its own flat/jumps) and region (all, and its own): sixteen copies, ready to group."""
  periods = array(
    struct(lit("all").alias("period_type"), lit("all").alias("period")),
    struct(lit("month").alias("period_type"), date_format("race_date", "yyyy-MM").alias("period")),
    struct(lit("day").alias("period_type"), date_format("race_date", "yyyy-MM-dd").alias("period")),
    struct(lit("model_version").alias("period_type"), col("model_version").alias("period")),
  )
  groups = array(lit("all"), col("race_group"))
  df = df.withColumn("_period", explode(periods)).withColumn("_group", explode(groups))
  return df.select(
    "*",
    col("_period.period_type").alias("period_type"),
    col("_period.period").alias("period"),
  ).drop("_period", "race_group").withColumnRenamed("_group", "race_group").transform(with_regions)


def with_top_pick_stakes(df: DataFrame) -> DataFrame:
  """Adds _model_pick_stake and _market_pick_stake: 1 unit per race on the
  favourite, split between joint favourites, NULL for every other runner
  (and for a favourite with no SP, a void bet). And _model_place_stake and
  _market_place_stake: the same in races with places (5+ runners)."""
  view_race = Window.partitionBy("view", "race_id")
  has_sp = col("sp_decimal").isNotNull()
  has_places = col("places").isNotNull()
  for source in ("model", "market"):
    is_pick = (col(f"{source}_rank") == 1) & has_sp
    picks_in_race = spark_sum(is_pick.cast("int")).over(view_race)
    stake = (
      when(is_pick, lit(1.0) / picks_in_race)
      .otherwise(lit(None))
    )
    place_stake = (
      when(has_places, stake)
      .otherwise(lit(None))
    )
    df = df.withColumn(f"_{source}_pick_stake", stake).withColumn(f"_{source}_place_stake", place_stake)
  return df


def top_pick_profit(stake: Column) -> Column:
  """Profit of a top-pick stake at SP: stake x (SP - 1) if it won, else -stake."""
  return (
    when(col("won"), stake * (col("sp_decimal") - lit(1.0)))
    .otherwise(-stake)
  )


def place_profit(stake: Column) -> Column:
  """Profit of a place stake at SP: stake x fraction x (SP - 1) if it placed, else -stake."""
  return (
    when(col("placed"), stake * col("place_fraction") * (col("sp_decimal") - lit(1.0)))
    .otherwise(-stake)
  )


def select_scorecard_aggregates() -> list[Column]:
  won = col("won")
  is_bet = col("undervalued") & col("sp_decimal").isNotNull()

  # Closing line value: only site_pick has a price before SP to move from.
  is_pre_race = col("view") == "site_pick"
  move = ln(col("sp_prob") / col("market_prob"))
  bet_move = when(is_pre_race & is_bet, move)
  bet_shortened = when(is_pre_race & is_bet, (move > 0).cast("int"))
  disagreement = ln(col("model_prob") / col("market_prob"))
  is_moved_disagreement = is_pre_race & (move != 0) & (disagreement != 0)
  went_our_way = (move > 0) == (disagreement > 0)
  moved_our_way = when(is_moved_disagreement, went_our_way.cast("int"))
  # The same from the on-course opening show instead of the forecast.
  open_move = ln(col("sp_prob") / col("open_prob"))
  open_disagreement = ln(col("model_prob") / col("open_prob"))
  is_open_moved_disagreement = is_pre_race & (open_move != 0) & (open_disagreement != 0)
  open_went_our_way = (open_move > 0) == (open_disagreement > 0)
  open_moved_our_way = when(is_open_moved_disagreement, open_went_our_way.cast("int"))
  bet_profit = (
    when(is_bet & won, col("sp_decimal") - lit(1.0))
    .when(is_bet, lit(-1.0))
    .otherwise(lit(None))
  )
  winner_model_loss = when(won, -ln(col("model_prob")))
  winner_market_loss = when(won, -ln(col("market_prob")))
  top_pick_won = (won & (col("model_rank") == 1)).cast("int")
  favourite_won = (won & (col("market_rank") == 1)).cast("int")
  bet_sp_variance = when(is_bet, col("sp_prob") * (lit(1.0) - col("sp_prob")))

  return [
    spark_min("race_date").alias("first_race"),
    spark_max("race_date").alias("last_race"),
    countDistinct("race_id").alias("races"),
    count(lit(1)).alias("runners"),
    spark_sum(winner_model_loss).alias("_model_loss"),
    spark_sum(winner_market_loss).alias("_market_loss"),
    spark_sum(top_pick_won).alias("_top_picks_won"),
    spark_sum(favourite_won).alias("_favourites_won"),
    spark_sum(is_bet.cast("int")).alias("bets"),
    spark_sum((is_bet & won).cast("int")).alias("bets_won"),
    spark_sum(when(is_bet, col("sp_prob"))).alias("expected_wins_market"),
    spark_sum(when(is_bet, col("model_prob"))).alias("expected_wins_model"),
    spark_sum(bet_sp_variance).alias("_wins_variance"),
    spark_sum(bet_profit).alias("profit_units"),
    stddev_samp(bet_profit).alias("_profit_spread"),
    spark_sum("_model_pick_stake").alias("_model_pick_staked"),
    spark_sum(top_pick_profit(col("_model_pick_stake"))).alias("top_pick_profit_model"),
    spark_sum("_market_pick_stake").alias("_market_pick_staked"),
    spark_sum(top_pick_profit(col("_market_pick_stake"))).alias("top_pick_profit_market"),
    countDistinct(when(col("places").isNotNull(), col("race_id"))).alias("place_races"),
    spark_sum("_model_place_stake").alias("_model_place_staked"),
    spark_sum(place_profit(col("_model_place_stake"))).alias("place_profit_model"),
    spark_sum("_market_place_stake").alias("_market_place_staked"),
    spark_sum(place_profit(col("_market_place_stake"))).alias("place_profit_market"),
    avg(bet_move).alias("clv"),
    stddev_samp(bet_move).alias("_clv_spread"),
    count(bet_move).alias("_clv_bets"),
    avg(bet_shortened).alias("clv_shortened"),
    count(moved_our_way).alias("moved_runners"),
    avg(moved_our_way).alias("moved_our_way"),
    count(open_moved_our_way).alias("open_moved_runners"),
    avg(open_moved_our_way).alias("open_moved_our_way"),
  ]


def select_scorecard_columns() -> list[Column]:
  races = col("races")
  bets = col("bets")
  roi = col("profit_units") / bets
  roi_margin = lit(Z_95) * col("_profit_spread") / spark_sqrt(bets)
  wins_above_expected = col("bets_won") - col("expected_wins_market")
  wins_z = wins_above_expected / spark_sqrt(col("_wins_variance"))
  top_pick_roi_model = col("top_pick_profit_model") / col("_model_pick_staked")
  top_pick_roi_market = col("top_pick_profit_market") / col("_market_pick_staked")
  place_roi_model = col("place_profit_model") / col("_model_place_staked")
  place_roi_market = col("place_profit_market") / col("_market_place_staked")
  clv_margin = lit(Z_95) * col("_clv_spread") / spark_sqrt(col("_clv_bets"))
  # Against 0.5 (no information): a binomial z, treating runners as independent.
  moved_runners = col("moved_runners")
  has_moves = moved_runners > 0
  moved_runners_or_null = when(has_moves, moved_runners).otherwise(lit(None))
  moved_our_way_z = (col("moved_our_way") - lit(0.5)) / spark_sqrt(lit(0.25) / moved_runners_or_null)
  open_moved_runners = col("open_moved_runners")
  open_moved_runners_or_null = when(open_moved_runners > 0, open_moved_runners).otherwise(lit(None))
  open_moved_our_way_z = (col("open_moved_our_way") - lit(0.5)) / spark_sqrt(lit(0.25) / open_moved_runners_or_null)

  return [
    col("view"),
    col("period_type"),
    col("period"),
    col("race_group"),
    col("region"),
    col("first_race"),
    col("last_race"),
    races.alias("races"),
    col("runners"),
    (col("_model_loss") / races).alias("log_loss_model"),
    (col("_market_loss") / races).alias("log_loss_market"),
    (col("_top_picks_won") / races).alias("top_pick_won_model"),
    (col("_favourites_won") / races).alias("top_pick_won_market"),
    coalesce(bets, lit(0)).alias("bets"),
    coalesce(col("bets_won"), lit(0)).alias("bets_won"),
    col("expected_wins_market"),
    col("expected_wins_model"),
    wins_z.alias("wins_z"),
    col("profit_units"),
    roi.alias("roi"),
    (roi - roi_margin).alias("roi_low"),
    (roi + roi_margin).alias("roi_high"),
    col("top_pick_profit_model"),
    top_pick_roi_model.alias("top_pick_roi_model"),
    col("top_pick_profit_market"),
    top_pick_roi_market.alias("top_pick_roi_market"),
    col("clv"),
    (col("clv") - clv_margin).alias("clv_low"),
    (col("clv") + clv_margin).alias("clv_high"),
    col("clv_shortened"),
    moved_runners_or_null.alias("moved_runners"),
    col("moved_our_way"),
    moved_our_way_z.alias("moved_our_way_z"),
    open_moved_runners_or_null.alias("open_moved_runners"),
    col("open_moved_our_way"),
    open_moved_our_way_z.alias("open_moved_our_way_z"),
    col("place_races"),
    col("place_profit_model"),
    place_roi_model.alias("place_roi_model"),
    col("place_profit_market"),
    place_roi_market.alias("place_roi_market"),
  ]


def model_scorecard(graded: DataFrame) -> DataFrame:
  """One row per view, period, race group and region. Takes graded_view_rows()."""
  df = with_breakdowns(with_top_pick_stakes(graded))
  df = df.groupBy("view", "period_type", "period", "race_group", "region").agg(*select_scorecard_aggregates())
  return df.select(select_scorecard_columns())


# --- model_calibration ------------------------------------------------------


def probability_band(prob: Column) -> Column:
  """Which CALIBRATION_BANDS band a probability is in: 1 = '0%-5%', 2 = '5%-10%'..."""
  last_band = len(CALIBRATION_BANDS) - 1
  band = when(prob.isNull(), lit(None))
  for number, high in enumerate(CALIBRATION_BANDS[1:-1], start=1):
    band = band.when(prob < lit(high), lit(number))
  return band.otherwise(lit(last_band))


def band_label(band: Column) -> Column:
  """1 -> '0%-5%', 2 -> '5%-10%'..."""
  label = when(band.isNull(), lit(None))
  for number, (low, high) in enumerate(zip(CALIBRATION_BANDS[:-1], CALIBRATION_BANDS[1:]), start=1):
    label = label.when(band == lit(number), lit(f"{low:.0%}-{high:.0%}"))
  return label.otherwise(lit(None))


def model_calibration(graded: DataFrame) -> DataFrame:
  """All time, per view and region (all, and each one): runners grouped by
  the probability we gave them, and by the probability the view's market gave
  them, with how often they won."""
  sources = array(
    struct(lit("model").alias("source"), col("model_prob").alias("prob")),
    struct(lit("market").alias("source"), col("market_prob").alias("prob")),
  )
  df = with_regions(graded).withColumn("_source", explode(sources))
  df = df.select("view", "region", "won", col("_source.source").alias("source"), col("_source.prob").alias("prob"))
  df = df.withColumn("band", probability_band(col("prob")))
  df = df.groupBy("view", "source", "band", "region").agg(
    count(lit(1)).alias("runners"),
    avg("prob").alias("predicted"),
    avg(col("won").cast("double")).alias("actual"),
  )
  return df.withColumn("band_label", band_label(col("band")))
