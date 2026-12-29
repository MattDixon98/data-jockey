"""model_odds, model_value, model_scorecard and model_calibration, built from
the fixtures (see conftest.py) with the fixture models."""

import math
from itertools import permutations

import pytest
from pyspark.sql.functions import col, expr, lit
from pyspark.sql.functions import sum as spark_sum

from conftest import FRATAS, MODEL, SETTLED_RACE, UK_RACE, UPCOMING_RACE, US_MODEL, US_RACE, snapshot_json
from data_jockey import build
from data_jockey.build.model_odds import harville_place_prob, model_odds
from data_jockey.build.model_scorecard import graded_view_rows, model_calibration, model_scorecard
from data_jockey.build.model_value import MAX_MARKET_ODDS_DECIMAL, MIN_EXPECTED_VALUE, MIN_MODEL_PROB, model_value
from data_jockey.tables import TABLE_KEYS


def test_each_region_is_priced_by_its_own_models(tables):
  """MODEL prices UK/IRE runners and US_MODEL (conftest) the US ones; a region
  without a model isn't priced."""
  odds = tables["model_odds"]
  regions = {r.race_id: r.region for r in odds.select("race_id", "region").distinct().collect()}
  assert regions == {UK_RACE: "UK_IRE", US_RACE: "USA"}

  features = tables["runner_features"]
  uk_only = model_odds(features, [MODEL])
  assert {r.race_id for r in uk_only.select("race_id").distinct().collect()} == {UK_RACE}
  us_scores = {r.ride_id: r.score for r in model_odds(features, [US_MODEL]).collect()}
  as_uk_model = model_odds(features.withColumn("region", lit("UK_IRE")), [MODEL]).where(col("race_id") == US_RACE)
  uk_scores = {r.ride_id: r.score for r in as_uk_model.collect()}
  for row in odds.where(col("race_id") == US_RACE).collect():
    assert row.score == pytest.approx(us_scores[row.ride_id])
  assert any(abs(uk_scores[ride] - score) > 1e-9 for ride, score in us_scores.items())


def test_the_blend_only_applies_to_uk_ire(tables):
  both = {"SP": {"model_weight": 0.5, "market_weight": 0.5}}
  rows = _blended_value(tables, both)
  by_region = {}
  for row in rows:
    by_region.setdefault(row.region, set()).add(row.blended_prob is None)
  assert by_region == {"UK_IRE": {False}, "USA": {True}}


def test_the_scorecard_grades_each_region_on_its_own(tables):
  older_us = {**OLDER_MODEL, "region": "USA"}
  odds = model_odds(tables["runner_features"], [OLDER_MODEL, older_us])
  value = model_value(odds, tables["odds_snapshots"], tables["runners"], tables["races"])
  graded = graded_view_rows(value, tables["races"], tables["odds_history"])
  regions = {(r.race_id, r.region) for r in graded.select("race_id", "region").distinct().collect()}
  assert regions == {(UK_RACE, "UK_IRE"), (US_RACE, "USA")}

  cards = {
    r.region: r for r in model_scorecard(graded).collect()
    if r.view == "after_race" and r.period_type == "all" and r.race_group == "all"
  }
  assert {region: card.races for region, card in cards.items()} == {"all": 2, "UK_IRE": 1, "USA": 1}
  assert cards["all"].bets == cards["UK_IRE"].bets + cards["USA"].bets
  if cards["all"].bets:
    assert cards["all"].profit_units == pytest.approx(
      (cards["UK_IRE"].profit_units or 0) + (cards["USA"].profit_units or 0)
    )

  calibration = model_calibration(graded).collect()
  for region in ("UK_IRE", "USA"):
    runners = graded.where((col("view") == "after_race") & (col("region") == region)).count()
    bands = [r for r in calibration if r.view == "after_race" and r.source == "model" and r.region == region]
    assert sum(r.runners for r in bands) == runners


# --- Model odds -----------------------------------------------------------


@pytest.mark.parametrize("fixture", ["tables", "snapshot_tables"])
def test_model_inputs_run_in_spark_and_are_never_null(request, fixture):
  features = request.getfixturevalue(fixture)["runner_features"]
  for item in MODEL["inputs"]:
    value = expr(f"CAST({item['sql']} AS DOUBLE)")
    assert features.where(value.isNull()).count() == 0, item["name"]


@pytest.mark.parametrize("fixture", ["tables", "snapshot_tables"])
def test_model_odds_price_every_runner_and_sum_to_one(request, fixture):
  built = request.getfixturevalue(fixture)
  odds = built["model_odds"]
  # UK_IRE and USA have a model (conftest: MODEL, US_MODEL): every runner of theirs is priced.
  # FR has none in the fixtures, so its runners (the Fontainebleau race) get no model_odds.
  has_model = col("region").isin("UK_IRE", "USA")
  assert odds.count() == built["runner_features"].where(has_model).count()
  totals = odds.groupBy("race_id", "snapshot").agg(spark_sum("model_prob").alias("total")).collect()
  assert totals and all(abs(row.total - 1.0) < 1e-9 for row in totals)
  for row in odds.collect():
    assert row.model_odds_decimal == pytest.approx(1 / row.model_prob)
    assert row.model_odds is not None


def test_model_odds_favourite_is_rank_one(snapshot_tables):
  odds = snapshot_tables["model_odds"]
  for race in odds.select("race_id", "snapshot").distinct().collect():
    rows = odds.where((col("race_id") == race.race_id) & (col("snapshot") == race.snapshot)).collect()
    favourite = max(rows, key=lambda r: r.model_prob)
    assert favourite.model_rank == 1
    assert {r.field_size for r in rows} == {len(rows)}


def _harville_by_hand(probs: list[float], places: int) -> list[float]:
  """Every finishing order of the first `places`, by Harville's method."""
  chances = [0.0] * len(probs)
  for order in permutations(range(len(probs)), places):
    chance, left = 1.0, 1.0
    for runner in order:
      chance *= probs[runner] / left
      left -= probs[runner]
    for runner in order:
      chances[runner] += chance
  return chances


@pytest.mark.parametrize("places", [None, 2, 3, 4])
def test_harville_place_prob_matches_every_finishing_order(spark, places):
  weights = [9, 5, 4, 3, 2, 2, 1]
  probs = [w / sum(weights) for w in weights]
  field = [(ride, prob) for ride, prob in enumerate(probs)]
  df = spark.createDataFrame(
    [(ride, prob, field, places) for ride, prob in field],
    "ride_id bigint, prob double, field array<struct<ride_id: bigint, prob: double>>, places int",
  )
  chance = harville_place_prob(col("field"), col("ride_id"), col("prob"), col("places"))
  got = {row.ride_id: row.chance for row in df.select("ride_id", chance.alias("chance")).collect()}
  if places is None:
    assert set(got.values()) == {None}
    return
  expected = _harville_by_hand(probs, places)
  for ride in got:
    assert got[ride] == pytest.approx(expected[ride])
  assert sum(got.values()) == pytest.approx(places)


@pytest.mark.parametrize("fixture", ["tables", "snapshot_tables"])
def test_model_odds_place_chances_sum_to_the_places(request, fixture):
  odds = request.getfixturevalue(fixture)["model_odds"]
  races = {}
  for row in odds.collect():
    races.setdefault((row.race_id, row.snapshot), []).append(row)
  assert any(rows[0].places for rows in races.values())
  for rows in races.values():
    assert {r.places for r in rows} == {rows[0].places}
    if rows[0].places is None:
      assert {r.place_prob for r in rows} == {None}
      continue
    assert sum(r.place_prob for r in rows) == pytest.approx(rows[0].places)
    for row in rows:
      assert row.model_prob <= row.place_prob <= 1.0 + 1e-9


def test_model_odds_reshare_as_the_field_shrinks(snapshot_tables):
  """946551 loses entries between t-3 and t-1: the horses still in it share
  100% at t-1 instead of whatever was left after the dropped ones."""
  odds = snapshot_tables["model_odds"].where(col("race_id") == UPCOMING_RACE)
  by_snapshot = {}
  for row in odds.collect():
    by_snapshot.setdefault(row.snapshot, {})[row.ride_id] = row.model_prob
  stayed = set(by_snapshot["t-1"]) & set(by_snapshot["t-3"])
  assert len(by_snapshot["t-3"]) > len(by_snapshot["t-1"])
  assert sum(by_snapshot["t-3"][ride] for ride in stayed) < 1.0
  assert sum(by_snapshot["t-1"][ride] for ride in stayed) == pytest.approx(1.0)


def test_model_odds_flag_races_the_model_learnt_from(snapshot_tables):
  # The fixture model was trained on races up to 2026-11-12.
  odds = snapshot_tables["model_odds"]
  flags = {(str(r.race_date), r.in_sample) for r in odds.select("race_date", "in_sample").distinct().collect()}
  assert flags == {("2026-11-12", True), ("2026-11-14", False)}
  assert {r.model_version for r in odds.select("model_version").distinct().collect()} == {"2026-11-13"}


def test_each_race_priced_by_the_newest_model_trained_before_it(snapshot_tables):
  older = {**MODEL, "version": "2026-11-10", "trained_on": {**MODEL["trained_on"], "to": "2026-11-09"}}
  odds = model_odds(snapshot_tables["runner_features"], [older, MODEL])
  used = {
    (str(r.race_date), r.model_version, r.in_sample)
    for r in odds.select("race_date", "model_version", "in_sample").distinct().collect()
  }
  # 12 Nov: the older model had finished training (9 Nov), the newer one hadn't.
  assert used == {("2026-11-12", "2026-11-10", False), ("2026-11-14", "2026-11-13", False)}


# --- Model value ------------------------------------------------------------


def _fully_priced(built):
  """(race_id, snapshot) pairs where every model_odds runner has a price."""
  prices = {(r.ride_id, r.snapshot): r.odds_decimal for r in built["odds_snapshots"].collect()}
  races = {}
  for row in built["model_odds"].collect():
    priced = (prices.get((row.ride_id, row.snapshot)) or 0) > 1
    races.setdefault((row.race_id, row.snapshot), []).append(priced)
  return {key for key, flags in races.items() if all(flags)}


@pytest.mark.parametrize("fixture", ["tables", "snapshot_tables"])
def test_model_value_only_for_fully_priced_races(request, fixture):
  built = request.getfixturevalue(fixture)
  value = built["model_value"]
  pairs = {(r.race_id, r.snapshot) for r in value.select("race_id", "snapshot").distinct().collect()}
  assert pairs and pairs == _fully_priced(built)
  assert value.where(col("snapshot") == "t-3").count() == 0


def test_model_value_market_is_sp_after_the_race(snapshot_tables):
  markets = {(r.snapshot, r.market) for r in snapshot_tables["model_value"].select("snapshot", "market").distinct().collect()}
  assert ("past", "SP") in markets and ("t-1", "forecast") in markets
  assert all((snapshot == "past") == (market == "SP") for snapshot, market in markets)


@pytest.mark.parametrize("fixture", ["tables", "snapshot_tables"])
def test_model_value_numbers(request, fixture):
  value = request.getfixturevalue(fixture)["model_value"]
  totals = value.groupBy("race_id", "snapshot").agg(spark_sum("market_prob").alias("total")).collect()
  assert all(abs(row.total - 1.0) < 1e-9 for row in totals)
  for row in value.collect():
    assert row.book_percentage > 100
    assert row.edge == pytest.approx(row.model_prob / row.market_prob - 1)
    assert row.expected_value == pytest.approx(row.model_prob * row.market_odds_decimal - 1)
    expected_flag = (
      row.expected_value >= MIN_EXPECTED_VALUE
      and row.model_prob >= MIN_MODEL_PROB
      and row.market_odds_decimal <= MAX_MARKET_ODDS_DECIMAL
    )
    assert row.undervalued == expected_flag


def _blended_value(built, markets):
  blend = {"version": "test-blend", "markets": markets}
  return model_value(built["model_odds"], built["odds_snapshots"], built["runners"], built["races"], blend).collect()


def test_model_value_without_a_blend_flags_on_our_probability(snapshot_tables):
  for row in snapshot_tables["model_value"].collect():
    assert row.blended_prob is None and row.blend_version is None and row.blended_expected_value is None


def test_blend_of_market_only_is_the_market_and_of_ours_only_is_ours(snapshot_tables):
  market_only = {"forecast": {"model_weight": 0.0, "market_weight": 1.0}, "SP": {"model_weight": 0.0, "market_weight": 1.0}}
  for row in _blended_value(snapshot_tables, market_only):
    assert row.blended_prob == pytest.approx(row.market_prob)
    assert row.blend_version == "test-blend"
    # At the market's own (margin-free) probability a bet always loses the margin: never flagged.
    assert not row.undervalued
  ours_only = {"forecast": {"model_weight": 1.0, "market_weight": 0.0}, "SP": {"model_weight": 1.0, "market_weight": 0.0}}
  for row in _blended_value(snapshot_tables, ours_only):
    assert row.blended_prob == pytest.approx(row.model_prob)


def test_blend_sums_to_one_and_only_covers_its_markets(snapshot_tables):
  rows = _blended_value(snapshot_tables, {"forecast": {"model_weight": 0.48, "market_weight": 0.61}})
  totals = {}
  for row in rows:
    if row.market == "forecast":
      totals[(row.race_id, row.snapshot)] = totals.get((row.race_id, row.snapshot), 0.0) + row.blended_prob
      assert row.blended_expected_value == pytest.approx(row.blended_prob * row.market_odds_decimal - 1)
      flag = (
        row.blended_expected_value >= MIN_EXPECTED_VALUE
        and row.blended_prob >= MIN_MODEL_PROB
        and row.market_odds_decimal <= MAX_MARKET_ODDS_DECIMAL
      )
      assert row.undervalued == flag
    else:
      # No SP weights: SP rows keep flagging on our probability.
      assert row.blended_prob is None and row.blend_version is None
  assert totals and all(total == pytest.approx(1.0) for total in totals.values())


def test_model_value_grades_every_snapshot_once_run(snapshot_tables):
  """948004 has been run: Fratas (awarded the race) won at every snapshot; the
  late non-runner Mastertown Miss had a t-1 price but no result (bet void).
  946551 hasn't been run yet, so nothing is graded."""
  value = snapshot_tables["model_value"]
  settled = {}
  for row in value.where(col("race_id") == SETTLED_RACE).collect():
    settled[(row.horse_id, row.snapshot)] = row
  assert {settled[(FRATAS, s)].won for s in ("t-1", "today", "past")} == {True}
  assert settled[(FRATAS, "t-1")].finish_position == 1

  past = snapshot_json(SETTLED_RACE, "past")["rides"]
  non_runner = next(r for r in past if r["ride_status"] == "NONRUNNER")["horse"]["horse_reference"]["id"]
  assert settled[(non_runner, "t-1")].won is None
  assert (non_runner, "past") not in settled

  graded = [r for r in settled.values() if r.won is not None]
  assert sum(r.won for r in graded if r.snapshot == "past") == 1

  upcoming = value.where(col("race_id") == UPCOMING_RACE).collect()
  assert upcoming and all(r.won is None and r.finish_position is None for r in upcoming)


# --- Scorecard --------------------------------------------------------------

# Trained up to 9 Nov, so 948004 (12 Nov, run) is out of sample for it.
OLDER_MODEL = {**MODEL, "version": "2026-11-10", "trained_on": {**MODEL["trained_on"], "to": "2026-11-09"}}


@pytest.fixture(scope="module")
def out_of_sample(snapshot_tables):
  """model_value and the graded view rows, priced with OLDER_MODEL."""
  odds = model_odds(snapshot_tables["runner_features"], [OLDER_MODEL])
  value = model_value(odds, snapshot_tables["odds_snapshots"], snapshot_tables["runners"], snapshot_tables["races"])
  value = value.localCheckpoint()
  graded = graded_view_rows(value, snapshot_tables["races"], snapshot_tables["odds_history"]).localCheckpoint()
  return value, graded


def test_in_sample_races_are_never_scored(snapshot_tables):
  # The fixture model was trained on 948004, the only settled race.
  assert snapshot_tables["model_scorecard"].count() == 0
  assert snapshot_tables["model_calibration"].count() == 0


def test_views_use_past_and_the_race_morning_row(out_of_sample):
  _, graded = out_of_sample
  snapshots = {(r.view, r.race_id, r.snapshot) for r in graded.select("view", "race_id", "snapshot").distinct().collect()}
  # 948004 had a today crawl; 946551 hasn't been run, so isn't graded.
  assert snapshots == {("after_race", SETTLED_RACE, "past"), ("site_pick", SETTLED_RACE, "today")}


def test_site_pick_falls_back_to_t1(out_of_sample, snapshot_tables):
  value, _ = out_of_sample
  no_today = value.where(col("snapshot") != "today")
  graded = graded_view_rows(no_today, snapshot_tables["races"], snapshot_tables["odds_history"])
  site_pick = {r.snapshot for r in graded.where(col("view") == "site_pick").select("snapshot").distinct().collect()}
  assert site_pick == {"t-1"}


def test_scorecard_numbers_match_the_rows(out_of_sample, snapshot_tables):
  _, graded = out_of_sample
  handicaps = {r.race_id: r.has_handicap for r in snapshot_tables["races"].select("race_id", "has_handicap").collect()}
  scorecard = model_scorecard(graded)
  for view in ("after_race", "site_pick"):
    rows = graded.where(col("view") == view).collect()
    (card,) = [
      r for r in scorecard.where(col("view") == view).collect()
      if r.period_type == "all" and r.race_group == "all" and r.region == "all"
    ]
    winner = next(r for r in rows if r.won)
    assert card.races == 1 and card.runners == len(rows)
    assert card.log_loss_model == pytest.approx(-math.log(winner.model_prob))
    assert card.log_loss_market == pytest.approx(-math.log(winner.market_prob))

    bets = [r for r in rows if r.undervalued and r.sp_decimal is not None]
    profit = sum((r.sp_decimal - 1) if r.won else -1 for r in bets)
    assert card.bets == len(bets)
    assert card.bets_won == sum(r.won for r in bets)
    if bets:
      assert card.profit_units == pytest.approx(profit)
      assert card.roi == pytest.approx(profit / len(bets))
      assert card.expected_wins_market == pytest.approx(sum(r.sp_prob for r in bets))
    for source in ("model", "market"):
      picks = [r for r in rows if getattr(r, f"{source}_rank") == 1]
      stake = 1 / len(picks)
      pick_profit = sum(stake * (r.sp_decimal - 1) if r.won else -stake for r in picks)
      assert getattr(card, f"top_pick_profit_{source}") == pytest.approx(pick_profit)
      assert getattr(card, f"top_pick_roi_{source}") == pytest.approx(pick_profit)  # 1 race = 1 unit

    # Backed to place on each-way terms for the field that ran (by hand: 1/4 for 5-7 or a 12+ handicap, else 1/5).
    ran, handicap = len(rows), bool(handicaps[SETTLED_RACE])
    places = None if ran < 5 else 2 if ran < 8 else 4 if handicap and ran >= 16 else 3
    fraction = 0.25 if ran < 8 or (handicap and ran >= 12) else 0.2
    for row in rows:
      assert row.places == places
      assert row.placed == (row.finish_position is not None and row.finish_position <= places)
    assert any(r.placed for r in rows) and not all(r.placed for r in rows)
    for source in ("model", "market"):
      picks = [r for r in rows if getattr(r, f"{source}_rank") == 1]
      stake = 1 / len(picks)
      place_profit = sum(stake * fraction * (r.sp_decimal - 1) if r.placed else -stake for r in picks)
      assert getattr(card, f"place_profit_{source}") == pytest.approx(place_profit)
      assert getattr(card, f"place_roi_{source}") == pytest.approx(place_profit)
    assert card.place_races == 1
    # SP is the same for both views: site_pick bets are settled at the race's SP too.
    assert all(r.sp_prob is not None for r in rows)


def test_closing_line_value_matches_the_rows(out_of_sample):
  _, graded = out_of_sample
  cards = {
    r.view: r for r in model_scorecard(graded).collect()
    if r.period_type == "all" and r.race_group == "all" and r.region == "all"
  }

  # After the race the market is SP: nothing to move from.
  after_race = cards["after_race"]
  clv_columns = [
    "clv", "clv_low", "clv_high", "clv_shortened", "moved_runners", "moved_our_way", "moved_our_way_z",
    "open_moved_runners", "open_moved_our_way", "open_moved_our_way_z",
  ]
  assert all(getattr(after_race, name) is None for name in clv_columns)

  rows = graded.where(col("view") == "site_pick").collect()
  card = cards["site_pick"]
  move = {r.ride_id: math.log(r.sp_prob / r.market_prob) for r in rows}
  bets = [r for r in rows if r.undervalued and r.sp_decimal is not None]
  if bets:
    assert card.clv == pytest.approx(sum(move[r.ride_id] for r in bets) / len(bets))
    assert card.clv_shortened == pytest.approx(sum(move[r.ride_id] > 0 for r in bets) / len(bets))
  else:
    assert card.clv is None

  moved = [r for r in rows if move[r.ride_id] != 0 and r.model_prob != r.market_prob]
  assert moved, "948004's prices moved between the race-morning crawl and SP"
  our_way = [r for r in moved if (move[r.ride_id] > 0) == (r.model_prob > r.market_prob)]
  share = len(our_way) / len(moved)
  assert card.moved_runners == len(moved)
  assert card.moved_our_way == pytest.approx(share)
  assert card.moved_our_way_z == pytest.approx((share - 0.5) / math.sqrt(0.25 / len(moved)))

  # From the on-course opening show instead (948004's past file has the shows).
  assert all(r.open_prob is not None for r in rows)
  assert sum(r.open_prob for r in rows) == pytest.approx(1.0)
  open_move = {r.ride_id: math.log(r.sp_prob / r.open_prob) for r in rows}
  open_moved = [r for r in rows if open_move[r.ride_id] != 0 and r.model_prob != r.open_prob]
  assert open_moved
  open_our_way = [r for r in open_moved if (open_move[r.ride_id] > 0) == (r.model_prob > r.open_prob)]
  assert card.open_moved_runners == len(open_moved)
  assert card.open_moved_our_way == pytest.approx(len(open_our_way) / len(open_moved))


def test_opening_show_falls_back_to_sp(out_of_sample, snapshot_tables):
  """948004: Tir Og (11/2) and Preparations had no on-course show. With no
  shows at all, every opening price is the SP: nothing moved."""
  value, _ = out_of_sample
  no_shows = snapshot_tables["odds_history"].where(lit(False))
  graded = graded_view_rows(value, snapshot_tables["races"], no_shows)
  rows = graded.collect()
  assert rows and all(r.open_prob == pytest.approx(r.sp_prob) for r in rows)
  card = next(
    r for r in model_scorecard(graded).collect()
    if r.view == "site_pick" and r.period_type == "all" and r.race_group == "all" and r.region == "all"
  )
  assert card.open_moved_runners is None


def test_scorecard_breakdowns(out_of_sample):
  _, graded = out_of_sample
  keys = {(r.period_type, r.period, r.race_group, r.region) for r in model_scorecard(graded).collect()}
  periods = {("all", "all"), ("month", "2026-11"), ("day", "2026-11-12"), ("model_version", "2026-11-10")}
  groups = {"all", "jumps"}  # 948004 is a hurdle race
  regions = {"all", "UK_IRE"}  # and in England
  assert keys == {(pt, p, g, r) for pt, p in periods for g in groups for r in regions}


def test_calibration_covers_every_graded_runner(out_of_sample):
  _, graded = out_of_sample
  calibration = model_calibration(graded).collect()
  for view in ("after_race", "site_pick"):
    runners = graded.where(col("view") == view).count()
    for source in ("model", "market"):
      bands = [r for r in calibration if r.view == view and r.source == source and r.region == "all"]
      assert sum(r.runners for r in bands) == runners
      assert all(r.band_label and 0 <= r.actual <= 1 for r in bands)


def test_scorecard_tables_match_their_ddl(out_of_sample, target_schemas):
  _, graded = out_of_sample
  build.conform(model_scorecard(graded), target_schemas["model_scorecard"]).collect()
  build.conform(model_calibration(graded), target_schemas["model_calibration"]).collect()


@pytest.mark.parametrize(
  "name, make",
  [("model_scorecard", model_scorecard), ("model_calibration", model_calibration)],
)
def test_scorecard_keys_are_unique_and_not_null(out_of_sample, name, make):
  _, graded = out_of_sample
  df = make(graded)
  keys = TABLE_KEYS[name]
  assert df.count() > 0
  any_key_null = " OR ".join(f"{key} IS NULL" for key in keys)
  assert df.where(any_key_null).count() == 0
  assert df.select(*keys).distinct().count() == df.count()


# --- CatBoost models ----------------------------------------------------------

CATBOOST_FEATURES = [
  {"name": "rating_diff", "sql": "rating_diff", "kind": "number"},
  {"name": "log_days", "sql": "ln(CAST(days_since_run AS DOUBLE) + 1)", "kind": "number"},
  # NULL when unknown: stays missing, as in training.
  {"name": "prize_level", "sql": "prize_level", "kind": "number"},
  {"name": "jockey", "sql": "jockey_id", "kind": "category"},
  {"name": "going_group", "sql": "going_group", "kind": "category"},
]


def _feature_frame(rows):
  """The features as the training job sees them (Athena's text for ids, 'none'
  for NULL), computed in pandas: an independent check of the Spark side."""
  import numpy as np
  import pandas as pd

  def text(values):
    return values.astype(object).where(values.notna(), "none").map(lambda v: v if v == "none" else str(int(v)) if isinstance(v, float) else str(v))

  return pd.DataFrame({
    "rating_diff": rows["rating_diff"].astype(float),
    "log_days": np.log(rows["days_since_run"].astype(float) + 1),
    "prize_level": rows["prize_level"].astype(float),
    "jockey": text(rows["jockey_id"]),
    "going_group": text(rows["going_group"]),
  })


@pytest.fixture(scope="module")
def catboost_model(snapshot_tables):
  """A small CatBoost model trained on the fixture's past rows, trained to
  2026-11-12 like MODEL, with its .cbm bytes as the job reads them."""
  catboost = pytest.importorskip("catboost")
  import tempfile
  from pathlib import Path

  past = snapshot_tables["runner_features"].where(col("snapshot") == "past").orderBy("race_id", "ride_id").toPandas()
  pool = catboost.Pool(
    _feature_frame(past),
    label=(past["finish_position"] == 1).astype(float).to_numpy(),
    group_id=past["race_id"].to_numpy(),
    cat_features=["jockey", "going_group"],
  )
  fitted = catboost.CatBoost({
    "loss_function": "QuerySoftMax", "iterations": 20, "depth": 2, "random_seed": 0,
    "verbose": False, "allow_writing_files": False,
  })
  fitted.fit(pool)
  with tempfile.TemporaryDirectory() as scratch:
    path = Path(scratch) / "model.cbm"
    fitted.save_model(str(path))
    blob = path.read_bytes()
  model = {
    "version": "2026-11-13-cb",
    "type": "catboost",
    "region": "UK_IRE",
    "trained_on": dict(MODEL["trained_on"]),
    "features": CATBOOST_FEATURES,
    "model_file": "models/2026-11-13-cb.cbm",
    "model_bytes": blob,
  }
  return model, fitted


def test_catboost_scores_are_catboost_s_own(snapshot_tables, catboost_model):
  model, fitted = catboost_model
  features = snapshot_tables["runner_features"].where(col("region") == "UK_IRE")
  odds = model_odds(features, [model]).toPandas()
  assert len(odds) == features.count()
  assert set(odds["model_version"]) == {model["version"]}

  rows = features.toPandas().merge(odds[["ride_id", "snapshot", "score", "model_prob", "in_sample"]], on=["ride_id", "snapshot"])
  expected = fitted.predict(_feature_frame(rows), prediction_type="RawFormulaVal")
  assert rows["score"].to_numpy() == pytest.approx(expected, abs=1e-9)
  # The trees do separate runners, so the check above isn't trivially true.
  assert rows["score"].nunique() > 1

  totals = odds.groupby(["race_id", "snapshot"])["model_prob"].sum()
  assert totals.to_numpy() == pytest.approx(1.0)
  flags = {(str(d), s) for d, s in zip(rows["race_date"], rows["in_sample"])}
  assert flags == {("2026-11-12", True), ("2026-11-14", False)}


def test_linear_and_catboost_models_hand_over_by_date(snapshot_tables, catboost_model):
  model, _ = catboost_model
  older = {**MODEL, "version": "2026-11-10", "trained_on": {**MODEL["trained_on"], "to": "2026-11-09"}}
  odds = model_odds(snapshot_tables["runner_features"].where(col("region") == "UK_IRE"), [older, model])
  used = {
    (str(r.race_date), r.model_version, r.in_sample)
    for r in odds.select("race_date", "model_version", "in_sample").distinct().collect()
  }
  # 12 Nov: the linear model (trained to 9 Nov); 14 Nov: CatBoost (trained to 12 Nov).
  assert used == {("2026-11-12", "2026-11-10", False), ("2026-11-14", model["version"], False)}


def test_a_catboost_model_without_its_trees_is_refused(snapshot_tables, catboost_model):
  from data_jockey.models import ModelError

  model, _ = catboost_model
  without = {key: value for key, value in model.items() if key != "model_bytes"}
  with pytest.raises(ModelError, match="no model_bytes"):
    model_odds(snapshot_tables["runner_features"], [without])
