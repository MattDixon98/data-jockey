"""runner_features (data_jockey/build/runner_features/): point-in-time model
inputs, built from the fixtures (see conftest.py) and from small hand-made
histories."""

import datetime
import json
import math

import pytest
from pyspark.sql.functions import col, expr, lit, to_date

from conftest import FR_GALLOP_RACE, FR_TROT_RACE, FRATAS, RACE_FILES, SETTLED_RACE, UK_RACE, UPCOMING_RACE, US_RACE, snapshot_json, table_rows
from data_jockey import conversions, raw_schemas
from data_jockey.build.runner_features.draw import draw_bias, draw_history
from data_jockey.build.runner_features.horse_history import KNOWN_RUN_COLUMNS, horse_history, known_runs, own_runs
from data_jockey.build.runner_features.horse_history import prize_levels
from data_jockey.build.runner_features.riders import change_signals, headgear_set
from data_jockey.build.runner_features.targets import with_lifetime_counts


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
  """The UK, US and French flat races (regions UK_IRE, USA and FR), not the
  French trot: one row per RUNNER."""
  features = tables["runner_features"]
  modelled = {UK_RACE, US_RACE, FR_GALLOP_RACE}
  assert {r.race_id for r in features.select("race_id").distinct().collect()} == modelled
  for race_id in modelled:
    runners = table_rows(tables["runners"], race_id=race_id)
    assert features.where(col("race_id") == race_id).count() == sum(1 for r in runners if r["status"] == "RUNNER")


def test_runner_features_dont_see_the_race_itself(snapshot_tables):
  """The past file's form already includes the race (Fratas: 948004 is its
  first previous result there); features must match the t-1 crawl's."""
  features = snapshot_tables["runner_features"].where(col("race_id") == SETTLED_RACE)
  by_snapshot = {}
  for row in features.collect():
    by_snapshot.setdefault(row.ride_id, {})[row.snapshot] = row

  past_form = snapshot_json(SETTLED_RACE, "past")["rides"]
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
  (race,) = table_rows(tables["races"], race_id=UK_RACE)
  features = table_rows(tables["runner_features"], race_id=UK_RACE)
  assert {r["has_handicap"] for r in features} == {race["has_handicap"]}
  # 948004 is a handicap hurdle.
  settled = table_rows(snapshot_tables["runner_features"], race_id=SETTLED_RACE)
  assert {r["has_handicap"] for r in settled} == {True}


def test_prize_levels(spark):
  """ln(winner's prize / median for its area and year): British and Irish races
  share a country but not a currency; each year has its own median; trotting,
  no race type and no prize are left out."""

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
  """UK/IRE, US and French gallops are in runner_features, each with its
  region; French trotting (and other countries) isn't."""
  features = tables["runner_features"]
  regions = {r["race_id"]: r["region"] for r in features.select("race_id", "region").distinct().collect()}
  assert regions[UK_RACE] == "UK_IRE"
  assert regions[US_RACE] == "USA"
  assert regions[FR_GALLOP_RACE] == "FR"
  assert FR_TROT_RACE not in regions
  assert features.where("region IS NULL").count() == 0


def test_runner_features_ratings_compare_within_race_type(snapshot_tables):
  # Fratas: rated 115 over hurdles; last ran on the flat (76), last hurdle 112.
  (row,) = table_rows(snapshot_tables["runner_features"], race_id=SETTLED_RACE, snapshot="t-1", horse_id=FRATAS)
  assert row["official_rating"] == 115
  assert row["rating_change"] == 3


def test_runner_features_form_in_the_same_code(snapshot_tables):
  # Fratas in 948004 (a hurdle): last ran on the flat (3rd of 11); its known
  # jumps runs are 2nd of 20 (29 Jul 2026) and 15th of 16 (30 Jul 2025, only
  # in the t-1/today files' form).
  (row,) = table_rows(snapshot_tables["runner_features"], race_id=SETTLED_RACE, snapshot="t-1", horse_id=FRATAS)
  assert row["last_form"] == pytest.approx(2 / 10)
  assert row["switched_code"]
  assert row["code_runs"] == 2
  assert row["code_last_form"] == pytest.approx(1 / 19)
  assert row["code_recent_form"] == pytest.approx((1 / 19 + 14 / 15) / 2)


def test_runner_features_lifetime_counts_leave_out_the_race(snapshot_tables):
  # Fratas: 31 runs / 6 wins in the t-1 file, 32 / 7 in the past file (it won 948004).
  rows = {r["snapshot"]: r for r in table_rows(snapshot_tables["runner_features"], race_id=SETTLED_RACE, horse_id=FRATAS)}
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
  rows = table_rows(tables["runner_features"], race_id=UK_RACE)
  runners = {r["horse_id"]: r for r in table_rows(tables["runners"], race_id=UK_RACE)}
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
    raw_runners = [r for r in snapshot_json(UPCOMING_RACE, snapshot)["rides"] if r["ride_status"] == "RUNNER"]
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
  t1_rides = {r["ride_reference"]["id"] for r in snapshot_json(UPCOMING_RACE, "t-1")["rides"]}
  dropped = [
    r for r in snapshot_json(UPCOMING_RACE, "t-3")["rides"]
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
  assert {race_id for _, race_id in ours} == {UK_RACE, US_RACE, FR_GALLOP_RACE}

  # The listing has no beaten distances or times: everything else should agree.
  shared = [name for name in KNOWN_RUN_COLUMNS if name not in ("beaten_lengths", "speed_figure")]
  listed = tables["horse_form"].where(col("race_id").isin(UK_RACE, US_RACE, FR_GALLOP_RACE)).select(shared)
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


def test_known_runs_beaten_lengths(spark, tables):
  races_raw = raw_schemas.read_raw(spark, raw_schemas.RACE, RACE_FILES)
  known = known_runs(races_raw, tables["runners"], tables["races"], tables["courses"])
  uk_race = {r.finish_position: r.beaten_lengths for r in known.where(col("race_id") == UK_RACE).collect()}
  # Ours: the pulled-up runner counts as the cap.
  assert uk_race == {1: 0.0, 2: pytest.approx(0.3), 3: pytest.approx(2.05), 4: pytest.approx(22.05), None: 30.0}
  # Listed only (not our own results): no distances, even for a non-finisher.
  listed = known.where(~col("race_id").isin(UK_RACE, US_RACE, FR_GALLOP_RACE))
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
    rows = table_rows(features.where(col("snapshot") == race.snapshot), race_id=race.race_id)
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
  features = {r["horse_id"]: r for r in table_rows(tables["runner_features"], race_id=UK_RACE)}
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
