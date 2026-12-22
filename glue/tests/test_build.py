"""Builds every clean table from the fixtures and checks the results.

Most tests use one day's past racecard (2026-11-10) and three of its races:
947829 (a UK jumps race with non-runners and fallers), 948441 (French, with
unplaced positions not recorded) and 948466 (USA).

The snapshot tests use every crawl of two more races, with their racecards:
948004 (Thurles, 2026-11-12: t-1, today and past) and 946551 (2026-11-14:
t-3, t-2 and t-1, with four entries dropped by t-1).
"""

import json
import shutil

import pytest
from pyspark.sql.functions import col, count, to_date
from pyspark.sql.functions import sum as spark_sum

from conftest import CARD_FILES, FIXTURES, FR_RACE, MODEL, RACE_FILES, SETTLED_RACE, UK_RACE, UPCOMING_RACE, US_RACE
from conftest import build_tables, raw_json, snapshot_json, table_rows
from data_jockey import build, raw_schemas
from data_jockey.tables import TABLE_KEYS, TABLES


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
  raw = [raw_json(r) for r in (UK_RACE, FR_RACE, US_RACE)]
  assert tables["races"].count() == 3
  assert tables["runners"].count() == sum(len(r["rides"]) for r in raw)
  assert tables["prizes"].count() == sum(len(r["prizes"]["prize"]) for r in raw)
  cards = json.loads(CARD_FILES[0].read_text())
  assert tables["meetings"].count() == len(cards)


def test_races_get_racecard_fields_and_conversions(tables):
  (race,) = table_rows(tables["races"], race_id=UK_RACE)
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
  uk = table_rows(tables["runners"], race_id=UK_RACE)
  raw = {r["ride_reference"]["id"]: r for r in raw_json(UK_RACE)["rides"]}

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
  uk = table_rows(tables["runners"], race_id=UK_RACE)
  priced = [r for r in uk if r["odds"]]
  assert priced and all(r["odds_decimal"] > 1 for r in priced)
  weighted = [r for r in uk if r["weight"] and r["weight"] != "0-0"]
  assert weighted and all(r["weight_lbs"] > 100 for r in weighted)
  assert all(r["horse_id"] and r["trainer_id"] for r in uk)
  assert any(r["lifetime_runs"] is not None for r in uk)


def test_unrecorded_positions_are_null_not_zero(tables):
  fr = table_rows(tables["runners"], race_id=FR_RACE)
  assert all(r["finish_position"] != 0 for r in fr)
  assert any(r["status"] == "RUNNER" and r["finish_position"] is None for r in fr)


def test_prizes_have_amount_and_currency(tables):
  for prize in tables["prizes"].collect():
    assert prize["amount"] > 0
    assert prize["currency"] in {"GBP", "EUR", "USD", "ZAR", "AED"}
  us = table_rows(tables["prizes"], race_id=US_RACE)
  assert {p["currency"] for p in us} == {"USD"}


def test_horse_form(tables):
  form = tables["horse_form"]
  raw_pairs = {
    (ride["horse"]["horse_reference"]["id"], pr["race_id"])
    for race in (raw_json(r) for r in (UK_RACE, FR_RACE, US_RACE))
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
  (race,) = table_rows(tables["races"], race_id=race_id)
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
  (race,) = table_rows(snapshot_tables["races"], race_id=SETTLED_RACE)
  assert race["snapshot"] == "past"
  assert race["result_status"] == "complete"
  assert race["winning_time_seconds"] > 0
  assert race["country_code"] == "Eire"

  runners = table_rows(snapshot_tables["runners"], race_id=SETTLED_RACE)
  starting_prices = {
    ride["ride_reference"]["id"]: ride["betting"].get("current_odds")
    for ride in snapshot_json(SETTLED_RACE, "past")["rides"]
  }
  assert {r["ride_id"]: r["odds"] for r in runners} == starting_prices
  assert {r["snapshot"] for r in runners} == {"past"}
  assert any(r["finish_position"] == 1 for r in runners)


def test_upcoming_race_uses_latest_snapshot_only(snapshot_tables):
  (race,) = table_rows(snapshot_tables["races"], race_id=UPCOMING_RACE)
  assert race["snapshot"] == "t-1"
  assert race["result_status"] == "incomplete"
  assert race["course_id"]

  t1_rides = {r["ride_reference"]["id"] for r in snapshot_json(UPCOMING_RACE, "t-1")["rides"]}
  t3_rides = {r["ride_reference"]["id"] for r in snapshot_json(UPCOMING_RACE, "t-3")["rides"]}
  assert t3_rides - t1_rides, "fixture should have entries dropped by t-1"

  runners = table_rows(snapshot_tables["runners"], race_id=UPCOMING_RACE)
  assert {r["ride_id"] for r in runners} == t1_rides
  assert all(r["odds_decimal"] for r in runners if r["status"] == "RUNNER")
  assert all(r["finish_position"] is None for r in runners)


def test_betting_forecast_is_the_race_morning_line(tables, snapshot_tables):
  # Once run, the source swaps the forecast for the SPs: a settled race keeps today's line.
  (settled,) = table_rows(snapshot_tables["races"], race_id=SETTLED_RACE)
  today = snapshot_json(SETTLED_RACE, "today")["betting_forecast"]
  past = snapshot_json(SETTLED_RACE, "past")["betting_forecast"]
  assert today != past
  assert settled["snapshot"] == "past"
  assert settled["betting_forecast"] == today

  # t-2 and t-3 say "No Forecast Available.": t-1's line.
  (upcoming,) = table_rows(snapshot_tables["races"], race_id=UPCOMING_RACE)
  assert upcoming["betting_forecast"] == snapshot_json(UPCOMING_RACE, "t-1")["betting_forecast"]

  # Only a past file (as the backfill): no forecast.
  (past_only,) = table_rows(tables["races"], race_id=UK_RACE)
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
  (race,) = table_rows(built["races"], race_id=UK_RACE)
  assert race["snapshot"] == "today"
  assert race["result_status"] == "incomplete"
  assert race["winning_time"] is None and race["winning_time_seconds"] is None

  runners = table_rows(built["runners"], race_id=UK_RACE)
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
  rows = table_rows(snapshot_tables["odds_snapshots"], race_id=SETTLED_RACE)
  by_snapshot = {}
  for row in rows:
    by_snapshot.setdefault(row["snapshot"], {})[row["ride_id"]] = row["odds"]

  assert set(by_snapshot) == {"t-1", "today", "past"}
  for snapshot, prices in by_snapshot.items():
    assert prices == _prices(snapshot_json(SETTLED_RACE, snapshot))
  assert all(row["odds_decimal"] > 1 for row in rows)
  ranks = {row["snapshot"]: row["snapshot_rank"] for row in rows}
  assert ranks == {"past": 0, "today": 1, "t-1": 2}


def test_odds_snapshots_skip_unpriced_crawls(snapshot_tables):
  rows = table_rows(snapshot_tables["odds_snapshots"], race_id=UPCOMING_RACE)
  assert {row["snapshot"] for row in rows} == {"t-1"}
  assert {row["ride_id"] for row in rows} == set(_prices(snapshot_json(UPCOMING_RACE, "t-1")))


def test_odds_history_follows_the_on_course_market(snapshot_tables):
  rows = table_rows(snapshot_tables["odds_history"], race_id=SETTLED_RACE)
  expected = {
    ride["ride_reference"]["id"]: ride["betting"]["historical_odds"]
    for ride in snapshot_json(SETTLED_RACE, "past")["rides"]
    if ride["betting"].get("historical_odds")
  }
  assert expected, "fixture should have on-course prices"

  actual = {}
  for row in sorted(rows, key=lambda r: (r["ride_id"], r["seq"])):
    actual.setdefault(row["ride_id"], []).append(row["odds"])
  assert actual == expected
  assert min(row["seq"] for row in rows) == 1


def test_odds_history_only_from_past(snapshot_tables):
  upcoming = table_rows(snapshot_tables["odds_history"], race_id=UPCOMING_RACE)
  assert upcoming == []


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


def test_amended_result_is_used(snapshot_tables):
  """948004: Shoda passed the post first, Fratas was awarded the race."""
  fratas = 1082171
  past = snapshot_json(SETTLED_RACE, "past")["rides"]
  shoda = next(r for r in past if r["horse"]["name"] == "Shoda")["horse"]["horse_reference"]["id"]

  runners = {r["horse_id"]: r["finish_position"] for r in table_rows(snapshot_tables["runners"], race_id=SETTLED_RACE)}
  assert runners[fratas] == 1
  assert runners[shoda] == 2

  (form,) = table_rows(snapshot_tables["horse_form"], race_id=SETTLED_RACE, horse_id=fratas)
  assert form["finish_position"] == 1

  (features,) = table_rows(snapshot_tables["runner_features"], race_id=SETTLED_RACE, snapshot="past", horse_id=fratas)
  assert features["finish_position"] == 1


# --- build_all -----------------------------------------------------------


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
