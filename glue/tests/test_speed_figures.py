import datetime

import pytest

from data_jockey.build.speed_figures import WFA_SCALE, weight_for_age, with_speed_figures, with_standard_times

RACE_SCHEMA = (
  "race_id bigint, meeting_id bigint, course_id bigint, surface string, race_type string, distance_yards int, "
  "race_date date, winning_time_seconds double, result_status string, snapshot string"
)
RUNNER_SCHEMA = (
  "ride_id bigint, race_id bigint, race_date date, horse_age int, weight_lbs int, beaten_lengths double"
)
MILE = 1760  # 8 furlongs: 2 lb a length


def _race(race_id, meeting_id, day, seconds, course_id=1, status="complete", snapshot="past"):
  return (race_id, meeting_id, course_id, "TURF", "FLAT", MILE, datetime.date.fromisoformat(day), seconds, status,
          snapshot)


@pytest.fixture(scope="module")
def figured(spark):
  races = [
    # January: 10 races at course 1 in 100 s, the standard for later months; 9 at course 2, too few.
    *[_race(i, 100 + i, f"2026-01-{i + 1:02d}", 100.0) for i in range(10)],
    *[_race(20 + i, 200 + i, f"2026-01-{i + 1:02d}", 90.0, course_id=2) for i in range(9)],
    # One February meeting: 2, 4 and 3 s slow (0.25, 0.5, 0.375 s a furlong), and a time 30% off.
    _race(50, 500, "2026-02-10", 102.0),
    _race(51, 500, "2026-02-10", 104.0),
    _race(52, 500, "2026-02-10", 103.0),
    _race(53, 500, "2026-02-10", 130.0),
    _race(60, 600, "2026-02-11", 80.0, course_id=2),
    # Not run yet: a standard, no allowance.
    _race(70, 700, "2026-03-01", None, status="incomplete", snapshot="t-1"),
  ]
  race_df = with_standard_times(spark.createDataFrame(races, RACE_SCHEMA))
  feb_10 = datetime.date(2026, 2, 10)
  runners = [
    (1, 51, feb_10, 5, 130, 0.0),
    (2, 51, feb_10, 5, 126, 2.0),
    (3, 51, feb_10, 5, 130, 40.0),
    (4, 51, feb_10, 5, 130, None),
    (5, 53, feb_10, 5, 130, 0.0),
    (6, 60, datetime.date(2026, 2, 11), 5, 130, 0.0),
    # A 3-year-old over a mile on 10 Feb is deemed 19 lb short of maturity.
    (7, 51, feb_10, 3, 111, 0.0),
  ]
  runner_df = with_speed_figures(spark.createDataFrame(runners, RUNNER_SCHEMA), race_df)
  return (
    {r.race_id: r for r in race_df.collect()},
    {r.ride_id: r.speed_figure for r in runner_df.collect()},
  )


def test_standard_from_earlier_months_only(figured):
  races, _ = figured
  assert all(races[i].standard_time_seconds is None for i in range(10))
  assert races[51].standard_time_seconds == 100.0
  assert races[70].standard_time_seconds == 100.0


def test_no_standard_with_too_few_races(figured):
  races, _ = figured
  assert races[60].standard_time_seconds is None
  assert races[60].going_allowance is None


def test_going_allowance_is_the_meetings_median(figured):
  races, _ = figured
  for race_id in (50, 51, 52):
    assert races[race_id].going_allowance == pytest.approx(0.375)
  # 30% off standard: left out of the allowance, and none of its own.
  assert races[53].going_allowance is None
  assert races[70].going_allowance is None


def test_speed_figures(figured):
  _, figures = figured
  # 104 s - 100 standard - 0.375 x 8 furlongs = 1 s slow = 5 lengths = 10 lb at 2 lb a length.
  assert figures[1] == pytest.approx(130 - 10)
  assert figures[2] == pytest.approx(126 - 10 - 2 * 2)
  # Beaten distances capped at 30 lengths.
  assert figures[3] == pytest.approx(130 - 10 - 30 * 2)
  assert figures[4] is None
  assert figures[5] is None
  assert figures[6] is None
  assert figures[7] == pytest.approx(111 - 10 + 19)


WFA_SCHEMA = "horse_age int, race_type string, distance_yards int, race_date date"


@pytest.mark.parametrize(
  ("age", "race_type", "yards", "day", "expected"),
  [
    (3, "FLAT", MILE, "2026-05-10", 13),  # 1-15 May, 8f row
    (3, "FLAT", MILE, "2026-03-15", 18),  # 1-15 March
    (3, "FLAT", MILE, "2026-03-16", 17),  # 16-31 March
    (3, "FLAT", 1100, "2026-11-20", 0),  # 5f: off the scale by November
    (2, "FLAT", 1100, "2026-03-01", 47),  # before a 2-year-old's first value: that value
    (2, "FLAT", 1100, "2026-04-01", 44),
    (2, "FLAT", 2200, "2026-09-20", 28),  # 10f: the 8f row, a 2-year-old's longest
    (3, "FLAT", 3740, "2026-06-20", 21),  # 17f rounds up to the 18f row
    (4, "FLAT", 2640, "2026-01-10", 4),
    (4, "FLAT", MILE, "2026-01-10", 0),  # 4-year-olds only get an allowance over 9f+
    (5, "FLAT", 2640, "2026-01-10", 0),
    (4, "HURDLE", 3520, "2026-01-10", 0),  # flat only
  ],
)
def test_weight_for_age(spark, age, race_type, yards, day, expected):
  row = (age, race_type, yards, datetime.date.fromisoformat(day))
  (result,) = spark.createDataFrame([row], WFA_SCHEMA).select(weight_for_age().alias("wfa")).collect()
  assert result.wfa == expected


def test_weight_for_age_scale_is_complete():
  for rows in WFA_SCALE.values():
    assert all(len(values) == 24 for values in rows.values())
