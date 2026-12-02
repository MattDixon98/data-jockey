import datetime

import pytest

from data_jockey.build.speed_figures import with_speed_figures, with_standard_times

RACE_SCHEMA = (
  "race_id bigint, meeting_id bigint, course_id bigint, surface string, race_type string, distance_yards int, "
  "race_date date, winning_time_seconds double, result_status string, snapshot string"
)
RUNNER_SCHEMA = "ride_id bigint, race_id bigint, weight_lbs int, beaten_lengths double"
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
  runners = [
    (1, 51, 130, 0.0),
    (2, 51, 126, 2.0),
    (3, 51, 130, 40.0),
    (4, 51, 130, None),
    (5, 53, 130, 0.0),
    (6, 60, 130, 0.0),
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
