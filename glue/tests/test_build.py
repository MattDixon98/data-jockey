"""Builds every clean table from the fixtures and checks the results.

Most tests use one day's past racecard (2026-11-10) and three of its races:
947829 (a UK jumps race with non-runners and fallers), 948441 (French, with
unplaced positions not recorded) and 948466 (USA).

The snapshot tests use every crawl of two more races, with their racecards:
948004 (Thurles, 2026-11-12: t-1, today and past) and 946551 (2026-11-14:
t-3, t-2 and t-1, with four entries dropped by t-1).
"""

import datetime
import json
import math
import shutil

import pytest
from pyspark.sql.functions import col, count, expr, lit, to_date
from pyspark.sql.functions import sum as spark_sum

from conftest import CARD_FILES, FIXTURES, MODEL, RACE_FILES, US_MODEL, build_tables
from data_jockey import build, conversions, raw_schemas
from data_jockey.build.runner_features import KNOWN_RUN_COLUMNS, change_signals, headgear_set, horse_history, known_runs
from data_jockey.build.runner_features import own_runs, with_lifetime_counts
from data_jockey.build.model_odds import model_odds
from data_jockey.build.model_scorecard import graded_view_rows, model_calibration, model_scorecard
from data_jockey.build.model_value import MAX_MARKET_ODDS_DECIMAL, MIN_EXPECTED_VALUE, MIN_MODEL_PROB, model_value
from data_jockey.tables import TABLE_KEYS, TABLES

UK_RACE, FR_RACE, US_RACE = 947829, 948441, 948466

SETTLED_RACE, UPCOMING_RACE = 948004, 946551


def _raw_json(race_id):
  return json.loads(next(f for f in RACE_FILES if f.stem == str(race_id)).read_text())


def _snapshot_json(race_id, snapshot):
  suffix = "" if snapshot in ("past", "today") else f"-{snapshot}"
  phase = "future" if snapshot.startswith("t-") else snapshot
  (path,) = FIXTURES.glob(f"{phase}/races/*/{race_id}{suffix}.json")
  return json.loads(path.read_text())


def _rows(df, **where):
  for column, value in where.items():
    df = df.where(col(column) == value)
  return [r.asDict() for r in df.collect()]


def test_every_table_is_built(tables):
  assert set(tables) == set(TABLES)


# Empty on the standard fixtures by design: the fixture model was trained on
# the only settled race. Their keys are checked on the out-of-sample build.
EMPTY_ON_FIXTURES = {"model_scorecard", "model_calibration"}


@pytest.mark.parametrize("name", list(TABLE_KEYS))
def test_keys_are_unique_and_not_null(tables, name):
  df = tables[name]
  keys = TABLE_KEYS[name]
  if name not in EMPTY_ON_FIXTURES:
    assert df.count() > 0
  null_key_conditions = [f"{key} IS NULL" for key in keys]
  any_key_null = " OR ".join(null_key_conditions)
  assert df.where(any_key_null).count() == 0
  assert df.select(*keys).distinct().count() == df.count()


def test_row_counts_match_raw(tables):
  raw = [_raw_json(r) for r in (UK_RACE, FR_RACE, US_RACE)]
  assert tables["races"].count() == 3
  assert tables["runners"].count() == sum(len(r["rides"]) for r in raw)
  assert tables["prizes"].count() == sum(len(r["prizes"]["prize"]) for r in raw)
  cards = json.loads(CARD_FILES[0].read_text())
  assert tables["meetings"].count() == len(cards)


def test_races_get_racecard_fields_and_conversions(tables):
  (race,) = _rows(tables["races"], race_id=UK_RACE)
  assert race["country_code"] in {"ENG", "Eire", "Wale"}
  assert race["course_id"]
  assert race["going_shortcode"]
  assert race["distance_yards"] > 0
  assert race["winning_time_seconds"] > 0
  assert race["surface"]
  assert race["result_status"] == "complete"
  for race in tables["races"].collect():
    assert race["verdict"] is None or "<" not in race["verdict"]


def test_runner_statuses(tables):
  uk = _rows(tables["runners"], race_id=UK_RACE)
  raw = {r["ride_reference"]["id"]: r for r in _raw_json(UK_RACE)["rides"]}

  winners = [r for r in uk if r["finish_position"] == 1]
  assert len(winners) == 1
  for runner in uk:
    source = raw[runner["ride_id"]]
    if runner["status"] != "RUNNER":
      assert runner["finish_position"] is None
    if source.get("casualty"):
      assert runner["non_finisher_reason"] == source["casualty"]["reason"]
      assert runner["finish_position"] is None
  assert any(r["non_finisher_reason"] for r in uk)
  assert any(r["status"] == "NONRUNNER" for r in uk)


def test_runner_conversions(tables):
  uk = _rows(tables["runners"], race_id=UK_RACE)
  priced = [r for r in uk if r["odds"]]
  assert priced and all(r["odds_decimal"] > 1 for r in priced)
  weighted = [r for r in uk if r["weight"] and r["weight"] != "0-0"]
  assert weighted and all(r["weight_lbs"] > 100 for r in weighted)
  assert all(r["horse_id"] and r["trainer_id"] for r in uk)
  assert any(r["lifetime_runs"] is not None for r in uk)


def test_unrecorded_positions_are_null_not_zero(tables):
  fr = _rows(tables["runners"], race_id=FR_RACE)
  assert all(r["finish_position"] != 0 for r in fr)
  assert any(r["status"] == "RUNNER" and r["finish_position"] is None for r in fr)


def test_prizes_have_amount_and_currency(tables):
  for prize in tables["prizes"].collect():
    assert prize["amount"] > 0
    assert prize["currency"] in {"GBP", "EUR", "USD", "ZAR", "AED"}
  us = _rows(tables["prizes"], race_id=US_RACE)
  assert {p["currency"] for p in us} == {"USD"}


def test_horse_form(tables):
  form = tables["horse_form"]
  raw_pairs = {
    (ride["horse"]["horse_reference"]["id"], pr["race_id"])
    for race in (_raw_json(r) for r in (UK_RACE, FR_RACE, US_RACE))
    for ride in race["rides"]
    for pr in ride["horse"].get("previous_results") or []
  }
  assert form.count() == len(raw_pairs)
  assert form.where("finish_position = 0").count() == 0
  assert form.where("race_date IS NULL").count() == 0
  assert form.where("odds IS NOT NULL AND odds_decimal IS NULL").count() == 0
  assert form.where("distance IS NOT NULL AND distance_yards IS NULL").count() == 0


@pytest.mark.parametrize("fixture", ["tables", "snapshot_tables"])
def test_race_type_matches_source_run_type(request, fixture):
  """The source only gives a race's type in each runner's previous_results,
  which for a past race includes the race itself: race_type (from the name)
  must agree with it."""
  built = request.getfixturevalue(fixture)
  run_types = built["horse_form"].select("race_id", "run_type").distinct()
  checked = built["races"].join(run_types, "race_id").where("run_type IS NOT NULL").collect()
  assert checked
  for race in checked:
    assert race["race_type"] == race["run_type"], race["name"]


def test_race_type_prefers_source_run_type(spark):
  """The source's run_type wins once the race is run (when its form rows agree on
  a usual value); the name rule covers the rest."""
  from data_jockey.build.races import source_run_types, with_race_type

  races = spark.createDataFrame(
    [
      (1, "Paddy Power Irish Gold Cup (Grade 1)"),  # a chase without the word
      (2, "Chase Distillery EBF Fillies' Handicap"),  # flat, a sponsor's "Chase"
      (3, "Racing TV Handicap Hurdle"),  # form disagrees: name rule
      (4, "Some Novices' Chase"),  # not run yet: name rule
      (5, "Prix Presto - Attele"),  # trotting, no source type
      (6, "Odd Hurdle"),  # only an unusual source value: name rule
    ],
    "race_id bigint, name string",
  )
  form = spark.createDataFrame(
    [
      (1, "CHASE"), (1, "CHASE"), (1, None),
      (2, "FLAT"),
      (3, "HURDLE"), (3, "FLAT"),
      (5, None),
      (6, "JUMP"),
    ],
    "race_id bigint, run_type string",
  )
  got = {row["race_id"]: row["race_type"] for row in with_race_type(races, source_run_types(form)).collect()}
  assert got == {1: "CHASE", 2: "FLAT", 3: "HURDLE", 4: "CHASE", 5: "TROT", 6: "HURDLE"}


@pytest.mark.parametrize("race_id, expected", [(FR_RACE, "TROT"), (US_RACE, "FLAT")])
def test_race_type_abroad(tables, race_id, expected):
  (race,) = _rows(tables["races"], race_id=race_id)
  assert race["race_type"] == expected


def test_dimension_names(tables):
  assert tables["horses"].where("name IS NULL").count() == 0
  assert tables["trainers"].where("name IS NULL").count() == 0
  assert tables["courses"].where("name IS NULL OR country_code IS NULL").count() == 0


def test_latest_keeps_most_recent_copy(spark):
  df = spark.createDataFrame(
    [(1, "old", "2026-01-01"), (1, "new", "2026-02-01"), (2, "only", "2026-01-01")],
    "id INT, name STRING, d STRING",
  )
  result = {r.id: r.name for r in build.latest(df, ["id"], [col("d").desc()]).collect()}
  assert result == {1: "new", 2: "only"}


def test_as_of_only_counts_earlier_days(spark):
  history = spark.createDataFrame(
    [
      ("a", "2026-01-01", 1),
      ("a", "2026-01-02", 0),
      ("a", "2026-01-03", 1),
      ("b", "2026-01-05", 1),
    ],
    "k STRING, d STRING, is_win INT",
  ).select("k", to_date("d").alias("race_date"), "is_win")
  targets = spark.createDataFrame(
    [("a", "2026-01-01"), ("a", "2026-01-03"), ("a", "2026-01-10"), ("b", "2026-01-05"), ("c", "2026-01-05")],
    "k STRING, d STRING",
  ).select("k", to_date("d").alias("race_date"))

  aggregates = {"runs": count("is_win"), "wins": spark_sum("is_win")}
  result = build.as_of(history, targets, ["k"], aggregates).collect()
  totals = {(r.k, str(r.race_date)): (r.runs, r.wins) for r in result}
  assert totals == {
    ("a", "2026-01-01"): (0, None),  # nothing earlier
    ("a", "2026-01-03"): (2, 1),  # the 3rd itself doesn't count
    ("a", "2026-01-10"): (3, 2),  # earlier target rows don't count as runs
    ("b", "2026-01-05"): (0, None),  # same day only
    ("c", "2026-01-05"): (0, None),  # no history at all
  }


def test_as_of_with_days_counts_only_that_window(spark):
  history = spark.createDataFrame(
    [("a", "2026-01-01", 1), ("a", "2026-01-08", 1), ("a", "2026-01-09", 0)],
    "k STRING, d STRING, is_win INT",
  ).select("k", to_date("d").alias("race_date"), "is_win")
  targets = spark.createDataFrame([("a", "2026-01-10")], "k STRING, d STRING").select("k", to_date("d").alias("race_date"))
  aggregates = {"runs": count("is_win"), "wins": spark_sum("is_win")}
  (row,) = build.as_of(history, targets, ["k"], aggregates, days=2).collect()
  assert (row.runs, row.wins) == (2, 1)  # the 8th and 9th; the 1st is outside the 2 days
  (row,) = build.as_of(history, targets, ["k"], aggregates).collect()
  assert (row.runs, row.wins) == (3, 2)


def test_conform_rejects_missing_columns(spark, target_schemas):
  df = spark.createDataFrame([(1,)], "jockey_id BIGINT")
  with pytest.raises(ValueError, match="name"):
    build.conform(df, target_schemas["jockeys"])


# --- Snapshots --------------------------------------------------------------


@pytest.mark.parametrize("name", list(TABLE_KEYS))
def test_snapshot_keys_are_unique(snapshot_tables, name):
  df = snapshot_tables[name]
  keys = TABLE_KEYS[name]
  assert df.select(*keys).distinct().count() == df.count()


def test_past_beats_today_and_earlier_snapshots(snapshot_tables):
  (race,) = _rows(snapshot_tables["races"], race_id=SETTLED_RACE)
  assert race["snapshot"] == "past"
  assert race["result_status"] == "complete"
  assert race["winning_time_seconds"] > 0
  assert race["country_code"] == "Eire"

  runners = _rows(snapshot_tables["runners"], race_id=SETTLED_RACE)
  starting_prices = {
    ride["ride_reference"]["id"]: ride["betting"].get("current_odds")
    for ride in _snapshot_json(SETTLED_RACE, "past")["rides"]
  }
  assert {r["ride_id"]: r["odds"] for r in runners} == starting_prices
  assert {r["snapshot"] for r in runners} == {"past"}
  assert any(r["finish_position"] == 1 for r in runners)


def test_upcoming_race_uses_latest_snapshot_only(snapshot_tables):
  (race,) = _rows(snapshot_tables["races"], race_id=UPCOMING_RACE)
  assert race["snapshot"] == "t-1"
  assert race["result_status"] == "incomplete"
  assert race["course_id"]

  t1_rides = {r["ride_reference"]["id"] for r in _snapshot_json(UPCOMING_RACE, "t-1")["rides"]}
  t3_rides = {r["ride_reference"]["id"] for r in _snapshot_json(UPCOMING_RACE, "t-3")["rides"]}
  assert t3_rides - t1_rides, "fixture should have entries dropped by t-1"

  runners = _rows(snapshot_tables["runners"], race_id=UPCOMING_RACE)
  assert {r["ride_id"] for r in runners} == t1_rides
  assert all(r["odds_decimal"] for r in runners if r["status"] == "RUNNER")
  assert all(r["finish_position"] is None for r in runners)


def test_betting_forecast_is_the_race_morning_line(tables, snapshot_tables):
  # Once run, the source swaps the forecast for the SPs: a settled race keeps today's line.
  (settled,) = _rows(snapshot_tables["races"], race_id=SETTLED_RACE)
  today = _snapshot_json(SETTLED_RACE, "today")["betting_forecast"]
  past = _snapshot_json(SETTLED_RACE, "past")["betting_forecast"]
  assert today != past
  assert settled["snapshot"] == "past"
  assert settled["betting_forecast"] == today

  # t-2 and t-3 say "No Forecast Available.": t-1's line.
  (upcoming,) = _rows(snapshot_tables["races"], race_id=UPCOMING_RACE)
  assert upcoming["betting_forecast"] == _snapshot_json(UPCOMING_RACE, "t-1")["betting_forecast"]

  # Only a past file (as the backfill): no forecast.
  (past_only,) = _rows(tables["races"], race_id=UK_RACE)
  assert past_only["betting_forecast"] is None


def test_meetings_come_from_latest_racecard(snapshot_tables):
  t1_card = json.loads(
    (FIXTURES / "future/racecards/date=2026-11-14/racecards-t-1.json").read_text()
  )
  t1_meetings = {m["meeting_summary"]["meeting_reference"]["id"] for m in t1_card}
  upcoming = snapshot_tables["meetings"].where("meeting_date = DATE'2026-11-14'")
  assert {r.meeting_id for r in upcoming.collect()} == t1_meetings


def test_results_only_come_from_past(spark, target_schemas, tmp_path):
  """The 2026-11-10 UK race (a full result) saved as if it were a today/ crawl."""
  (source,) = [f for f in RACE_FILES if f.stem == str(UK_RACE)]
  today_file = tmp_path / "today/races/date=2026-11-10" / source.name
  today_file.parent.mkdir(parents=True)
  shutil.copy(source, today_file)

  built = build_tables(spark, target_schemas, CARD_FILES, [today_file])
  (race,) = _rows(built["races"], race_id=UK_RACE)
  assert race["snapshot"] == "today"
  assert race["result_status"] == "incomplete"
  assert race["winning_time"] is None and race["winning_time_seconds"] is None

  runners = _rows(built["runners"], race_id=UK_RACE)
  assert runners
  assert all(r["finish_position"] is None for r in runners)
  assert all(r["non_finisher_reason"] is None for r in runners)


# --- Odds -------------------------------------------------------------------


def _prices(race_json):
  return {
    ride["ride_reference"]["id"]: ride["betting"].get("current_odds")
    for ride in race_json["rides"]
    if ride["betting"].get("current_odds")
  }


def test_odds_snapshots_keep_every_priced_crawl(snapshot_tables):
  rows = _rows(snapshot_tables["odds_snapshots"], race_id=SETTLED_RACE)
  by_snapshot = {}
  for row in rows:
    by_snapshot.setdefault(row["snapshot"], {})[row["ride_id"]] = row["odds"]

  assert set(by_snapshot) == {"t-1", "today", "past"}
  for snapshot, prices in by_snapshot.items():
    assert prices == _prices(_snapshot_json(SETTLED_RACE, snapshot))
  assert all(row["odds_decimal"] > 1 for row in rows)
  ranks = {row["snapshot"]: row["snapshot_rank"] for row in rows}
  assert ranks == {"past": 0, "today": 1, "t-1": 2}


def test_odds_snapshots_skip_unpriced_crawls(snapshot_tables):
  rows = _rows(snapshot_tables["odds_snapshots"], race_id=UPCOMING_RACE)
  assert {row["snapshot"] for row in rows} == {"t-1"}
  assert {row["ride_id"] for row in rows} == set(_prices(_snapshot_json(UPCOMING_RACE, "t-1")))


def test_odds_history_follows_the_on_course_market(snapshot_tables):
  rows = _rows(snapshot_tables["odds_history"], race_id=SETTLED_RACE)
  expected = {
    ride["ride_reference"]["id"]: ride["betting"]["historical_odds"]
    for ride in _snapshot_json(SETTLED_RACE, "past")["rides"]
    if ride["betting"].get("historical_odds")
  }
  assert expected, "fixture should have on-course prices"

  actual = {}
  for row in sorted(rows, key=lambda r: (r["ride_id"], r["seq"])):
    actual.setdefault(row["ride_id"], []).append(row["odds"])
  assert actual == expected
  assert min(row["seq"] for row in rows) == 1


def test_odds_history_only_from_past(snapshot_tables):
  upcoming = _rows(snapshot_tables["odds_history"], race_id=UPCOMING_RACE)
  assert upcoming == []


# --- Model features ---------------------------------------------------------

# Columns that may be NULL in runner_features: ids and raw context. Every
# other column is a model input and must always have a value.
NULLABLE_FEATURE_COLUMNS = {
  "jockey_id",
  "distance_band",
  "going_group",
  "official_rating",
  "weight_lbs",
  "finish_position",
  "best_speed_figure",
}
# Built from earlier races only, so the same for every snapshot of a ride.
HISTORY_COLUMNS = [
  "horse_runs",
  "has_last_own_run",
  "has_run_style",
  "recent_run_style",
  "led_share",
  "has_speed_figure",
  "best_speed_figure",
  "has_beaten_lengths",
  "last_beaten_lengths",
  "recent_beaten_lengths",
  "last_trouble",
  "recent_trouble_runs",
  "has_sp_history",
  "last_sp_prob",
  "recent_sp_prob",
  "has_class_change",
  "class_drop",
  "has_lifetime_stats",
  "lifetime_runs",
  "lifetime_wins",
  "lifetime_win_rate",
  "code_runs",
  "code_last_form",
  "code_recent_form",
  "switched_code",
  "horse_wins",
  "horse_places",
  "days_since_run",
  "last_form",
  "recent_form",
  "type_runs",
  "type_wins",
  "course_runs",
  "course_wins",
  "distance_runs",
  "distance_wins",
  "going_runs",
  "going_wins",
  "trainer_runs",
  "trainer_win_rate",
  "trainer_rides_14d",
  "trainer_win_rate_14d",
  "trainer_rides_30d",
  "trainer_win_rate_30d",
]


@pytest.mark.parametrize("fixture", ["tables", "snapshot_tables"])
def test_runner_features_model_inputs_never_null(request, fixture):
  features = request.getfixturevalue(fixture)["runner_features"]
  assert features.count() > 0
  for column in features.columns:
    if column not in NULLABLE_FEATURE_COLUMNS:
      assert features.where(col(column).isNull()).count() == 0, column


def test_runner_features_one_row_per_runner_in_modelled_regions(tables):
  """The UK and US races (regions UK_IRE and USA), not the French one: one row per RUNNER."""
  features = tables["runner_features"]
  assert {r.race_id for r in features.select("race_id").distinct().collect()} == {UK_RACE, US_RACE}
  for race_id in (UK_RACE, US_RACE):
    runners = _rows(tables["runners"], race_id=race_id)
    assert features.where(col("race_id") == race_id).count() == sum(1 for r in runners if r["status"] == "RUNNER")


def test_runner_features_dont_see_the_race_itself(snapshot_tables):
  """The past file's form already includes the race (Fratas: 948004 is its
  first previous result there); features must match the t-1 crawl's."""
  features = snapshot_tables["runner_features"].where(col("race_id") == SETTLED_RACE)
  by_snapshot = {}
  for row in features.collect():
    by_snapshot.setdefault(row.ride_id, {})[row.snapshot] = row

  past_form = _snapshot_json(SETTLED_RACE, "past")["rides"]
  fratas = next(r for r in past_form if r["horse"]["name"] == "Fratas")
  assert fratas["horse"]["previous_results"][0]["race_id"] == SETTLED_RACE

  compared = 0
  for snapshots in by_snapshot.values():
    if "past" not in snapshots:
      continue
    for column in HISTORY_COLUMNS:
      assert snapshots["past"][column] == snapshots["t-1"][column], column
    assert snapshots["t-1"].finish_position is None
    compared += 1
  assert compared == 10


def test_runner_features_carry_has_handicap(tables, snapshot_tables):
  (race,) = _rows(tables["races"], race_id=UK_RACE)
  features = _rows(tables["runner_features"], race_id=UK_RACE)
  assert {r["has_handicap"] for r in features} == {race["has_handicap"]}
  # 948004 is a handicap hurdle.
  settled = _rows(snapshot_tables["runner_features"], race_id=SETTLED_RACE)
  assert {r["has_handicap"] for r in settled} == {True}


def test_prize_levels(spark):
  """ln(winner's prize / median for its area and year): British and Irish races
  share a country but not a currency; each year has its own median; trotting,
  no race type and no prize are left out."""
  from data_jockey.build.runner_features import prize_levels

  races = spark.createDataFrame(
    [
      (1, "ENG", "FLAT", "2026-05-01"),
      (2, "Scot", "HURDLE", "2026-06-01"),
      (3, "Wale", "CHASE", "2026-07-01"),
      (4, "Eire", "FLAT", "2026-05-01"),  # EUR: its own median
      (5, "Nort", "HURDLE", "2026-05-01"),  # EUR too: with Ireland
      (6, "ENG", "FLAT", "2025-05-01"),  # another year
      (7, "FR", "TROT", "2026-05-01"),
      (8, "ENG", None, "2026-05-01"),
      (9, "USA", "FLAT", "2026-05-01"),
      (10, "ENG", "FLAT", "2026-08-01"),  # no winner's prize
    ],
    "race_id bigint, country_code string, race_type string, race_date string",
  ).withColumn("race_date", to_date("race_date"))
  prizes = spark.createDataFrame(
    [
      (1, 1, 4000.0, "GBP"), (1, 2, 1500.0, "GBP"),
      (2, 1, 8000.0, "GBP"),
      (3, 1, 2000.0, "GBP"),
      (4, 1, 10000.0, "EUR"),
      (5, 1, 2500.0, "EUR"),
      (6, 1, 3000.0, "GBP"),
      (7, 1, 9000.0, "EUR"),
      (8, 1, 5000.0, "GBP"),
      (9, 1, 20000.0, "USD"),
      (10, 2, 900.0, "GBP"),
    ],
    "race_id bigint, position int, amount double, currency string",
  )
  got = {row["race_id"]: row["prize_level"] for row in prize_levels(races, prizes).collect()}
  assert set(got) == {1, 2, 3, 4, 5, 6, 9}
  assert got[1] == pytest.approx(0.0)  # the 2026 GBP median
  assert got[2] == pytest.approx(math.log(2))
  assert got[3] == pytest.approx(math.log(0.5))
  # percentile_approx's median of two is the lower one.
  assert got[5] == pytest.approx(0.0)
  assert got[4] == pytest.approx(math.log(4))
  assert got[6] == pytest.approx(0.0)
  assert got[9] == pytest.approx(0.0)


@pytest.mark.parametrize("fixture", ["tables", "snapshot_tables"])
def test_runner_features_prize_drop(request, fixture):
  features = request.getfixturevalue(fixture)["runner_features"]
  # Every UK/IRE race has a winner's prize, so a level.
  assert features.where("prize_level IS NULL").count() == 0
  assert features.where("NOT has_prize_change AND prize_drop <> 0").count() == 0
  assert features.where("prize_drop IS NULL").count() == 0


def test_runner_features_regions(tables):
  """UK/IRE and US races are in runner_features, each with its region;
  French (and other) races aren't."""
  features = tables["runner_features"]
  regions = {r["race_id"]: r["region"] for r in features.select("race_id", "region").distinct().collect()}
  assert regions[UK_RACE] == "UK_IRE"
  assert regions[US_RACE] == "USA"
  assert FR_RACE not in regions
  assert features.where("region IS NULL").count() == 0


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


def test_runner_features_ratings_compare_within_race_type(snapshot_tables):
  # Fratas: rated 115 over hurdles; last ran on the flat (76), last hurdle 112.
  (row,) = _rows(snapshot_tables["runner_features"], race_id=SETTLED_RACE, snapshot="t-1", horse_id=1082171)
  assert row["official_rating"] == 115
  assert row["rating_change"] == 3


def test_runner_features_form_in_the_same_code(snapshot_tables):
  # Fratas in 948004 (a hurdle): last ran on the flat (3rd of 11); its known
  # jumps runs are 2nd of 20 (29 Jul 2026) and 15th of 16 (30 Jul 2025, only
  # in the t-1/today files' form).
  (row,) = _rows(snapshot_tables["runner_features"], race_id=SETTLED_RACE, snapshot="t-1", horse_id=1082171)
  assert row["last_form"] == pytest.approx(2 / 10)
  assert row["switched_code"]
  assert row["code_runs"] == 2
  assert row["code_last_form"] == pytest.approx(1 / 19)
  assert row["code_recent_form"] == pytest.approx((1 / 19 + 14 / 15) / 2)


def test_runner_features_lifetime_counts_leave_out_the_race(snapshot_tables):
  # Fratas: 31 runs / 6 wins in the t-1 file, 32 / 7 in the past file (it won 948004).
  rows = {r["snapshot"]: r for r in _rows(snapshot_tables["runner_features"], race_id=SETTLED_RACE, horse_id=1082171)}
  for snapshot in ("t-1", "today", "past"):
    assert (rows[snapshot]["lifetime_runs"], rows[snapshot]["lifetime_wins"]) == (31, 6), snapshot
    assert rows[snapshot]["has_lifetime_stats"]
  assert rows["past"]["lifetime_win_rate"] == pytest.approx((6 + 0.3) / (31 + 3))


@pytest.mark.parametrize("fixture", ["tables", "snapshot_tables"])
def test_runner_features_lifetime_falls_back_to_known_runs(request, fixture):
  for row in request.getfixturevalue(fixture)["runner_features"].collect():
    if not row.has_lifetime_stats:
      assert (row.lifetime_runs, row.lifetime_wins) == (row.horse_runs, row.horse_wins)


def test_runner_features_insight_flags(tables):
  # Cinnodin (947829, past file): HOT_JOCKEY and HOT_TRAINER; nobody else has insights.
  rows = _rows(tables["runner_features"], race_id=UK_RACE)
  runners = {r["horse_id"]: r for r in _rows(tables["runners"], race_id=UK_RACE)}
  flagged = [r for r in rows if r["hot_jockey"] or r["hot_trainer"]]
  assert len(flagged) == 1
  (row,) = flagged
  assert row["hot_jockey"] and row["hot_trainer"]
  assert set(runners[row["horse_id"]]["insights"]) == {"HOT_JOCKEY", "HOT_TRAINER"}
  for r in rows:
    assert not (r["first_time_headgear"] or r["wind_surgery"] or r["ahead_of_handicapper"] or r["travellers_check"])


@pytest.mark.parametrize("fixture", ["tables", "snapshot_tables"])
def test_runner_features_recent_rates_fall_back_to_the_long_run_rate(request, fixture):
  rows = request.getfixturevalue(fixture)["runner_features"].collect()
  for row in rows:
    for prefix, long_run in [("jockey", row.jockey_win_rate), ("trainer", row.trainer_win_rate)]:
      for days in (14, 30):
        rides = row[f"{prefix}_rides_{days}d"]
        rate = row[f"{prefix}_win_rate_{days}d"]
        assert 0 <= rate <= 1
        if rides == 0:
          assert rate == pytest.approx(long_run)
  # 946551 (14 Nov) can see 948004 (12 Nov) and 947829 (10 Nov) inside 14 days.
  if fixture == "snapshot_tables":
    assert any(r.trainer_rides_14d > 0 for r in rows if r.race_id == UPCOMING_RACE)


def test_runner_features_no_draw_outside_flat_races(request):
  # The fixtures' UK/IRE races are all jumps: no stalls, so no draw features.
  # The US race is flat: its runners are drawn.
  for fixture in ("tables", "snapshot_tables"):
    features = request.getfixturevalue(fixture)["runner_features"]
    for row in features.where(col("region") == "UK_IRE").collect():
      assert not row.has_draw
      assert row.draw_position == 0.0
      assert row.draw_bias == 0.0
  us_rows = request.getfixturevalue("tables")["runner_features"].where(col("race_id") == US_RACE).collect()
  assert us_rows and all(row.has_draw for row in us_rows)


def test_draw_bias_learns_the_slope_of_form_on_stall(spark):
  """Three earlier flat races at one course where the finishing order is the
  stall order (stall 1 wins, stall 4 last): form score = draw position + 0.5,
  a slope of exactly 1. A different distance band at the course sees none."""
  from data_jockey.build.runner_features import draw_bias, draw_history

  races = spark.createDataFrame(
    [(race_id, "ENG", "complete", "FLAT", 7, "ALLWEATHER", 1100) for race_id in (1, 2, 3)],
    "race_id BIGINT, country_code STRING, result_status STRING, race_type STRING, course_id BIGINT, surface STRING, distance_yards INT",
  )
  runners = spark.createDataFrame(
    [
      (race_id * 10 + stall, race_id, f"2026-11-0{race_id}", "past", "RUNNER", stall, stall, None)
      for race_id in (1, 2, 3)
      for stall in (1, 2, 3, 4)
    ],
    "ride_id BIGINT, race_id BIGINT, d STRING, snapshot STRING, status STRING, draw INT, finish_position INT, non_finisher_reason STRING",
  ).withColumn("race_date", to_date("d")).drop("d")
  history = draw_history(runners, races)
  band = conversions.distance_band(expr("1100"))
  targets = spark.createDataFrame(
    [(7, "ALLWEATHER", "2026-11-10"), (7, "ALLWEATHER", "2026-11-02")],
    "course_id BIGINT, surface STRING, d STRING",
  ).select("course_id", "surface", band.alias("distance_band"), to_date("d").alias("race_date"))
  other_band = targets.select("course_id", "surface", expr("'20f+'").alias("distance_band"), "race_date")

  result = {str(r.race_date): r for r in draw_bias(history, targets.unionByName(other_band)).collect() if r.distance_band != "20f+"}
  assert result["2026-11-10"].draw_races == 3
  assert result["2026-11-10"].draw_slope == pytest.approx(1.0)
  assert result["2026-11-02"].draw_races == 1  # only race 1 is earlier
  others = [r for r in draw_bias(history, other_band).collect()]
  assert all(r.draw_slope is None for r in others)


def test_runner_features_field_follows_each_snapshot(snapshot_tables):
  features = snapshot_tables["runner_features"].where(col("race_id") == UPCOMING_RACE)
  for snapshot in ("t-3", "t-2", "t-1"):
    raw_runners = [r for r in _snapshot_json(UPCOMING_RACE, snapshot)["rides"] if r["ride_status"] == "RUNNER"]
    rows = features.where(col("snapshot") == snapshot).collect()
    assert len(rows) == len(raw_runners)
    assert {r.field_size for r in rows} == {len(raw_runners)}
    assert abs(sum(r.rating_diff for r in rows if not r.is_unrated)) < 1e-6
    rated = sum(1 for r in raw_runners if r.get("official_rating") is not None)
    assert {r.field_rated for r in rows} == {rated}


def test_runner_features_before_jockeys_are_booked(snapshot_tables):
  t3 = snapshot_tables["runner_features"].where((col("race_id") == UPCOMING_RACE) & (col("snapshot") == "t-3"))
  unbooked = [r for r in t3.collect() if r.jockey_id is None]
  assert unbooked, "fixture should have rides with no jockey yet at t-3"
  for row in unbooked:
    assert not row.has_jockey
    assert row.jockey_rides == 0
    assert row.jockey_win_rate == pytest.approx(0.1)


def test_runner_features_dropped_entries_keep_their_form(snapshot_tables):
  t1_rides = {r["ride_reference"]["id"] for r in _snapshot_json(UPCOMING_RACE, "t-1")["rides"]}
  dropped = [
    r for r in _snapshot_json(UPCOMING_RACE, "t-3")["rides"]
    if r["ride_reference"]["id"] not in t1_rides and r["horse"].get("previous_results")
  ]
  assert dropped
  features = snapshot_tables["runner_features"].where((col("race_id") == UPCOMING_RACE) & (col("snapshot") == "t-3"))
  runs = {r.ride_id: r.horse_runs for r in features.collect()}
  for ride in dropped:
    assert runs[ride["ride_reference"]["id"]] > 0


def test_own_runs_match_the_source_listing(tables):
  """Our own result for a crawled race reads like the source's previous_results
  entry for it, so history from backfilled races (whose files list later runs)
  is like-for-like with listed history."""
  ours = own_runs(tables["runners"], tables["races"], tables["courses"])
  ours = {(r.horse_id, r.race_id): r.asDict() for r in ours.collect()}
  assert {race_id for _, race_id in ours} == {UK_RACE, US_RACE}

  # The listing has no beaten distances or times: everything else should agree.
  shared = [name for name in KNOWN_RUN_COLUMNS if name not in ("beaten_lengths", "speed_figure")]
  listed = tables["horse_form"].where(col("race_id").isin(UK_RACE, US_RACE)).select(shared)
  listed = {(r.horse_id, r.race_id): r.asDict() for r in listed.collect()}
  assert ours
  assert set(ours) <= set(listed)
  for key, run in ours.items():
    assert {name: run[name] for name in shared} == listed[key], key


def test_known_runs_prefer_our_result(spark, tables):
  races_raw = raw_schemas.read_raw(spark, raw_schemas.RACE, RACE_FILES)
  # Mark our results, to see which source each known run came from.
  runners = tables["runners"].withColumn("finish_position", lit(99))
  known = known_runs(races_raw, runners, tables["races"], tables["courses"])

  assert known.groupBy("horse_id", "race_id").count().where(col("count") > 1).count() == 0
  uk_race = known.where(col("race_id") == UK_RACE).collect()
  assert uk_race
  assert all(run.finish_position == 99 for run in uk_race)
  # Earlier runs only the source lists are still there.
  assert known.where(col("race_date") < "2026-11-10").count() > 0


def test_lifetime_counts_take_off_every_later_run(spark):
  """Horse 7 ran on 1 May, 1 Jun (this race, won), 1 Jul (won), 1 Sep and 1 Jan."""
  day = datetime.date.fromisoformat
  runs = spark.createDataFrame(
    [(7, day(d), won) for d, won in [
      ("2025-05-01", 0), ("2025-06-01", 1), ("2025-07-01", 1), ("2025-09-01", 0), ("2026-01-01", 0),
    ]],
    "horse_id bigint, run_date date, is_win int",
  )
  targets = spark.createDataFrame(
    [
      # Past file crawled in Oct (latest listed run 1 Sep): its 20 runs / 5 wins count this race and
      # the July and Sept runs, not January's.
      (1, "past", 7, day("2025-06-01"), 20, 5, day("2025-09-01"), 1, 1),
      # Past file crawled the next day: only the race itself comes off.
      (2, "past", 7, day("2025-06-01"), 18, 4, day("2025-06-01"), 1, 1),
      # Race-morning file: nothing comes off.
      (3, "today", 7, day("2025-06-01"), 17, 3, day("2025-05-01"), 0, 0),
      # No counts from the source: still none.
      (4, "past", 7, day("2025-06-01"), None, None, day("2025-09-01"), 1, 1),
    ],
    "ride_id bigint, snapshot string, horse_id bigint, race_date date, _file_runs int, _file_wins int, "
    "_counted_to date, _this_race int, _won_this_race int",
  )
  rows = {r.ride_id: (r.lifetime_runs, r.lifetime_wins) for r in with_lifetime_counts(targets, runs).collect()}
  assert rows == {1: (17, 3), 2: (17, 3), 3: (17, 3), 4: (None, None)}
def _beaten_by_position(runners, race_id):
  rows = runners.where(col("race_id") == race_id).collect()
  runners = [(r.finish_position, r.non_finisher_reason, r.beaten_lengths) for r in rows if r.status == "RUNNER"]
  # Finishers in order, then non-finishers.
  return sorted(runners, key=lambda runner: (runner[0] is None, runner[0] or 0))


def test_beaten_lengths_add_up_the_gaps(tables):
  # 947829: won, nk, 1 ¾, 20, then pulled up.
  assert _beaten_by_position(tables["runners"], UK_RACE) == [
    (1, None, 0.0),
    (2, None, pytest.approx(0.3)),
    (3, None, pytest.approx(2.05)),
    (4, None, pytest.approx(22.05)),
    (None, "PulledUp", None),
  ]
  # 948441 (France): positions but no distances, so nothing past the winner.
  french = [lengths for position, _, lengths in _beaten_by_position(tables["runners"], FR_RACE) if position]
  assert french[0] == 0.0 and all(lengths is None for lengths in french[1:])


def test_beaten_lengths_follow_the_line_not_the_amended_result(snapshot_tables):
  """948004: Fratas was beaten a neck by Shoda and awarded the race."""
  fratas = 1082171
  rows = snapshot_tables["runners"].where(col("race_id") == SETTLED_RACE).collect()
  beaten = {r.horse_id: r.beaten_lengths for r in rows}
  position = {r.horse_id: r.finish_position for r in rows}
  shoda = next(horse for horse, place in position.items() if place == 2)
  assert (position[fratas], beaten[fratas]) == (1, pytest.approx(0.3))
  assert beaten[shoda] == 0.0
  # Then ¾, 5 ½, 4 ¼, 1 ½, 7 ½ further back.
  finishers = sorted(lengths for lengths in beaten.values() if lengths is not None)
  assert finishers == pytest.approx([0.0, 0.3, 1.05, 6.55, 10.8, 12.3, 19.8])


def test_known_runs_beaten_lengths(spark, tables):
  races_raw = raw_schemas.read_raw(spark, raw_schemas.RACE, RACE_FILES)
  known = known_runs(races_raw, tables["runners"], tables["races"], tables["courses"])
  uk_race = {r.finish_position: r.beaten_lengths for r in known.where(col("race_id") == UK_RACE).collect()}
  # Ours: the pulled-up runner counts as the cap.
  assert uk_race == {1: 0.0, 2: pytest.approx(0.3), 3: pytest.approx(2.05), 4: pytest.approx(22.05), None: 30.0}
  # Listed only (not our UK or US results): no distances, even for a non-finisher.
  listed = known.where(~col("race_id").isin(UK_RACE, US_RACE))
  assert listed.where(col("beaten_lengths").isNotNull()).count() == 0


KNOWN_RUN_SCHEMA = (
  "horse_id bigint, race_id bigint, race_date date, run_type string, course_shortcode string, "
  "distance_yards int, going_shortcode string, official_rating int, runner_count int, finish_position int, "
  "non_finisher_reason string, beaten_lengths double, ride_description string, odds_decimal double, "
  "race_class int, speed_figure double, prize_level double"
)


def _history(spark, runs):
  """horse_history for one horse's runs: (race_id, date, beaten lengths, comment[, SP decimal[, class[, speed]]])."""
  padded = [tuple(run) + (None,) * (7 - len(run)) for run in runs]
  rows = [
    (7, race_id, datetime.date.fromisoformat(day), "FLAT", "LIN", 1760, "GD", 70, 10, 3, None, lengths, comment,
     sp, race_class, speed, None)
    for race_id, day, lengths, comment, sp, race_class, speed in padded
  ]
  return horse_history(spark.createDataFrame(rows, KNOWN_RUN_SCHEMA)).orderBy("race_date").collect()


def test_horse_history_beaten_lengths(spark):
  runs = [
    # race_id, date, beaten lengths (None = a listed run)
    (1, "2026-01-01", 2.0),
    (2, "2026-02-01", None),
    (3, "2026-03-01", 45.0),  # capped at 30
    (4, "2026-04-01", 4.0),
  ]
  history = _history(spark, [(race_id, day, lengths, None) for race_id, day, lengths in runs])
  assert [r.beaten for r in history] == [2.0, None, 30.0, 4.0]
  # The last 3 runs' average, of those with a distance: (30 + 4) / 2.
  assert history[-1].recent_beaten == pytest.approx(17.0)


def test_horse_history_trouble_in_running(spark):
  history = _history(spark, [
    (1, "2026-01-01", None, "Slowly away, headway 2f out, kept on"),
    (2, "2026-02-01", None, None),
    (3, "2026-03-01", None, "Led, headed 1f out, no extra"),
    (4, "2026-04-01", None, "Midfield, short of room over 1f out, ran on"),
  ])
  assert [r.trouble for r in history] == [1, None, 0, 1]
  # The last 3 runs: no comment, none, trouble.
  assert history[-1].recent_trouble == 1


def test_horse_history_sp(spark):
  history = _history(spark, [
    (1, "2026-01-01", None, None, 5.0),  # 4/1
    (2, "2026-02-01", None, None, None),  # no price
    (3, "2026-03-01", None, None, 11.0),  # 10/1
    (4, "2026-04-01", None, None, 2.0),  # evens
  ])
  assert history[0].sp_prob == pytest.approx(0.2)
  assert history[1].sp_prob is None
  assert history[3].sp_prob == pytest.approx(0.5)
  # The last 3 runs, of those with a price: (1/11 + 1/2) / 2.
  assert history[-1].recent_sp_prob == pytest.approx((1 / 11 + 0.5) / 2)


def test_horse_history_best_recent_speed_figure(spark):
  history = _history(spark, [
    (1, "2026-01-01", None, None, None, None, 120.0),
    (2, "2026-02-01", None, None, None, None, 90.0),
    (3, "2026-03-01", None, None, None, None, None),
    (4, "2026-04-01", None, None, None, None, 100.0),
  ])
  assert [r.code_best_speed for r in history] == [120.0, 120.0, 120.0, 100.0]


def test_horse_history_run_style(spark):
  history = _history(spark, [
    (1, "2026-01-01", None, "Made all, kept on strongly"),
    (2, "2026-02-01", None, "Held up in rear, never a factor"),
    (3, "2026-03-01", None, "Refused to race"),  # says nothing: doesn't count
    (4, "2026-04-01", None, "Led, headed 2f out, weakened"),
  ])
  assert [r.run_style for r in history] == [1, 4, None, 1]
  # The last 3 runs, of those with a style: (4 + 1) / 2, led 1 of 2.
  assert history[-1].recent_run_style == pytest.approx(2.5)
  assert history[-1].recent_led == pytest.approx(0.5)
  assert history[0].recent_led == pytest.approx(1.0)


def test_runner_features_other_leaders_leave_out_the_runner(snapshot_tables):
  features = snapshot_tables["runner_features"]
  for race in features.select("race_id", "snapshot").distinct().collect():
    rows = _rows(features.where(col("snapshot") == race.snapshot), race_id=race.race_id)
    total = sum(r["led_share"] for r in rows)
    for r in rows:
      assert r["other_leaders"] == pytest.approx(total - r["led_share"])


CHANGE_SCHEMA = (
  "own_runs bigint, trainer_id bigint, last_trainer_id bigint, jockey_id bigint, last_jockey_id bigint, "
  "headgear string, last_headgear string, jockey_win_rate double, trainer_win_rate double, "
  "last_jockey_runs bigint, last_jockey_wins bigint, last_trainer_runs bigint, last_trainer_wins bigint"
)


def _changes(spark, **row):
  base = {
    "own_runs": 3, "trainer_id": 1, "last_trainer_id": 1, "jockey_id": 5, "last_jockey_id": 5,
    "headgear": None, "last_headgear": "", "jockey_win_rate": 0.1, "trainer_win_rate": 0.1,
    "last_jockey_runs": 0, "last_jockey_wins": 0, "last_trainer_runs": 0, "last_trainer_wins": 0,
  }
  base.update(row)
  df = spark.createDataFrame([tuple(base.values())], CHANGE_SCHEMA)
  signals = change_signals(col("jockey_win_rate"), col("trainer_win_rate"))
  return df.select(*[signal.alias(name) for name, signal in signals.items()]).collect()[0]


def test_change_signals(spark):
  same = _changes(spark)
  assert not any([same.trainer_changed, same.jockey_changed, same.headgear_changed])
  assert same.jockey_upgrade == 0.0 and same.has_last_own_run

  moved = _changes(spark, trainer_id=2, trainer_win_rate=0.2, last_trainer_runs=80, last_trainer_wins=4)
  assert moved.trainer_changed and not moved.jockey_changed
  # New stable 20% against the old one's 4 wins in 80, shrunk: (4 + 2) / (80 + 20) = 6%.
  assert moved.trainer_upgrade == pytest.approx(0.2 - 0.06)

  rebooked = _changes(spark, jockey_id=6, jockey_win_rate=0.15, last_jockey_runs=0, last_jockey_wins=0)
  assert rebooked.jockey_changed and rebooked.jockey_upgrade == pytest.approx(0.15 - 0.1)
  # No jockey booked yet (t-3): not a change.
  assert not _changes(spark, jockey_id=None).jockey_changed

  on = _changes(spark, headgear="t,b")
  assert on.headgear_on and on.headgear_changed and not on.headgear_off
  off = _changes(spark, last_headgear="b")
  assert off.headgear_off and off.headgear_changed and not off.headgear_on
  # Same items in another order: no change.
  assert not _changes(spark, headgear="t,b", last_headgear="b,t").headgear_changed

  first_run = _changes(spark, own_runs=None, trainer_id=2, headgear="b", last_trainer_id=None, last_headgear=None)
  assert not any([first_run.has_last_own_run, first_run.trainer_changed, first_run.headgear_on])


def test_headgear_set(spark):
  df = spark.createDataFrame([("t,b",), (None,), ("v",)], "headgear string")
  assert [r.s for r in df.select(headgear_set(col("headgear")).alias("s")).collect()] == ["b,t", "", "v"]


def test_horse_history_class_and_winning_mark(spark):
  # Every run in _history is 3rd off 70: no winning mark, the class carried.
  history = _history(spark, [(1, "2026-01-01", None, None, None, 4), (2, "2026-02-01", None, None, None, None)])
  assert [r.run_class for r in history] == [4, None]
  assert all(r.win_rating is None for r in history)


def test_runner_features_class_drop_and_winning_mark(tables):
  """947829 (UK, a class 5 handicap hurdle): each runner against its own previous_results."""
  race = json.loads(next(path for path in RACE_FILES if path.name == f"{UK_RACE}.json").read_text())
  race_date = race["race_summary"]["date"]
  this_class = int(race["race_summary"]["race_class"])
  features = {r["horse_id"]: r for r in _rows(tables["runner_features"], race_id=UK_RACE)}
  assert features
  checked_marks = 0
  for ride in race["rides"]:
    horse_id = ride["horse"]["horse_reference"]["id"]
    if horse_id not in features:
      continue
    row = features[horse_id]
    earlier = sorted(
      (run for run in ride["horse"]["previous_results"] if run["date"] < race_date),
      key=lambda run: run["date"],
    )
    classes = [int(run["race_class"]) for run in earlier if (run.get("race_class") or "").isdigit()]
    if classes:
      assert (row["has_class_change"], row["class_drop"]) == (True, this_class - classes[-1]), horse_id
    else:
      assert (row["has_class_change"], row["class_drop"]) == (False, 0), horse_id
    wins = [run for run in earlier if run.get("position") == 1 and run["run_type"] == "HURDLE" and run.get("bha")]
    if wins and ride.get("official_rating"):
      assert row["winning_mark_gap"] == int(wins[-1]["bha"]) - ride["official_rating"], horse_id
      checked_marks += 1
    else:
      assert (row["has_winning_mark"], row["winning_mark_gap"]) == (False, 0), horse_id
  assert checked_marks > 0


def test_amended_result_is_used(snapshot_tables):
  """948004: Shoda passed the post first, Fratas was awarded the race."""
  fratas = 1082171
  past = _snapshot_json(SETTLED_RACE, "past")["rides"]
  shoda = next(r for r in past if r["horse"]["name"] == "Shoda")["horse"]["horse_reference"]["id"]

  runners = {r["horse_id"]: r["finish_position"] for r in _rows(snapshot_tables["runners"], race_id=SETTLED_RACE)}
  assert runners[fratas] == 1
  assert runners[shoda] == 2

  (form,) = _rows(snapshot_tables["horse_form"], race_id=SETTLED_RACE, horse_id=fratas)
  assert form["finish_position"] == 1

  (features,) = _rows(snapshot_tables["runner_features"], race_id=SETTLED_RACE, snapshot="past", horse_id=fratas)
  assert features["finish_position"] == 1


# --- Model odds -------------------------------------------------------------


def _plan_cutting_spy(spark, kept):
  """A keep for build_all that runs nothing. Like a checkpoint it cuts the plan
  (an empty table with the same columns): uncut, every table carries the whole
  chain and analysing runner_features ran the 2 GB driver out of memory."""

  def keep(df):
    cut = spark.createDataFrame([], df.schema)
    kept.append(cut)
    return cut

  return keep


def test_no_models_means_no_model_odds(spark):
  cards = raw_schemas.read_raw(spark, raw_schemas.RACECARD_MEETING, CARD_FILES)
  races = raw_schemas.read_raw(spark, raw_schemas.RACE, RACE_FILES)
  built = build.build_all(cards, races, keep=_plan_cutting_spy(spark, []))
  assert "model_odds" not in built
  assert "runner_features" in built
  spark.catalog.clearCache()  # build_all registers caches even though nothing ran


def test_build_all_keeps_every_table_others_are_built_from(spark):
  cards = raw_schemas.read_raw(spark, raw_schemas.RACECARD_MEETING, CARD_FILES)
  races = raw_schemas.read_raw(spark, raw_schemas.RACE, RACE_FILES)
  kept = []
  built = build.build_all(cards, races, [MODEL], keep=_plan_cutting_spy(spark, kept))
  tables = ["horse_form", "races", "runners", "odds_snapshots", "runner_features", "model_odds", "model_value"]
  for name in tables:
    assert any(df is built[name] for df in kept), name
  # Plus the source run types races are built from, the prize levels
  # runner_features is built from, and the graded rows the scorecard and
  # calibration share.
  assert len(kept) == 10
  spark.catalog.clearCache()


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
  # Both regions have a model (conftest: MODEL, US_MODEL): every runner is priced.
  assert odds.count() == built["runner_features"].count()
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
  fratas = 1082171
  assert {settled[(fratas, s)].won for s in ("t-1", "today", "past")} == {True}
  assert settled[(fratas, "t-1")].finish_position == 1

  past = _snapshot_json(SETTLED_RACE, "past")["rides"]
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


def test_scorecard_numbers_match_the_rows(out_of_sample):
  _, graded = out_of_sample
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
