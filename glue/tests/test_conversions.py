"""Conversion tests. Inputs are real values from the crawler output, plus the
empty and "unknown" markers the source uses.

Each case puts the raw value in a one-row DataFrame, applies the conversion's
column expression and checks what Spark returns.
"""

import math
from decimal import Decimal

import pytest
from pyspark.sql.functions import aggregate, col, lit, posexplode

from data_jockey import conversions as c

HEADGEAR_TYPE = "array<struct<symbol:string,name:string,count:bigint>>"
LIFETIME_TYPE = "array<struct<ride_id:bigint,run_count:string,win_count:string,place_count:string>>"


def convert(spark, conversion, raw, dtype="string"):
  """Apply `conversion` to a single raw value and return the result."""
  df = spark.createDataFrame([(raw,)], f"v {dtype}")
  return df.select(conversion(col("v"))).first()[0]


@pytest.mark.parametrize(
  "raw, expected",
  [
    ("9/2", 5.5),
    ("1/3", 1.3333),
    ("10/11", 1.9091),
    ("100/30", 4.3333),
    ("50/1", 51.0),
    ("Evs", 2.0),
    ("evens", 2.0),
    ("1/0", None),
    ("SP", None),
    ("", None),
    (None, None),
  ],
)
def test_odds_decimal(spark, raw, expected):
  assert convert(spark, c.odds_decimal, raw) == expected


@pytest.mark.parametrize(
  "raw, expected",
  [
    ("6f", 1320),
    ("1m", 1760),
    ("5f 110y", 1210),
    ("1m 4f 148y", 2788),
    ("2m 4f", 4400),
    ("1m 70y", 1830),
    ("2m 2f 132y", 4092),
    ("0m 0f 110y", 110),
    ("1 mile", None),
    ("", None),
    (None, None),
  ],
)
def test_distance_yards(spark, raw, expected):
  assert convert(spark, c.distance_yards, raw) == expected


@pytest.mark.parametrize(
  "raw, expected",
  [
    ("1m 45.20s", 105.2),
    ("1m 9.31s", 69.31),
    ("58.31s", 58.31),
    ("4m 2s", 242.0),
    ("", None),
    (None, None),
    ("n/a", None),
  ],
)
def test_time_seconds(spark, raw, expected):
  assert convert(spark, c.time_seconds, raw) == expected


@pytest.mark.parametrize(
  "raw, expected",
  [
    ("8-12", 124),
    ("9-2", 128),
    ("10-9", 149),
    ("0-0", None),
    ("", None),
    (None, None),
  ],
)
def test_weight_lbs(spark, raw, expected):
  assert convert(spark, c.weight_lbs, raw) == expected


@pytest.mark.parametrize(
  "raw, amount, currency",
  [
    ("1500.0 EUR", Decimal("1500.00"), "EUR"),
    ("4187.0 GBP", Decimal("4187.00"), "GBP"),
    ("29700.0 USD", Decimal("29700.00"), "USD"),
    ("1,679.5 GBP", Decimal("1679.50"), "GBP"),
    ("250.0", Decimal("250.00"), None),
    ("TBC GBP", None, None),
    ("", None, None),
    (None, None, None),
  ],
)
def test_prize(spark, raw, amount, currency):
  assert convert(spark, c.prize_amount, raw) == amount
  assert convert(spark, c.prize_currency, raw) == currency


@pytest.mark.parametrize(
  "status, position, expected",
  [
    ("RUNNER", 1, 1),
    ("RUNNER", 12, 12),
    ("RUNNER", 0, None),  # pulled up, fell, or not recorded
    ("NONRUNNER", 0, None),
    ("WITHDRAWN", 0, None),
    ("RUNNER", None, None),
  ],
)
def test_finish_position(spark, status, position, expected):
  df = spark.createDataFrame([(status, position)], "status string, position bigint")
  result = df.select(c.finish_position(col("status"), col("position"))).first()[0]
  assert result == expected


@pytest.mark.parametrize(
  "raw, expected",
  [
    ({"reason": "PulledUp"}, "PulledUp"),
    ({"reason": "UnseatedRider"}, "UnseatedRider"),
    ({}, None),
    (None, None),
  ],
)
def test_non_finisher_reason(spark, raw, expected):
  assert convert(spark, c.non_finisher_reason, raw, "struct<reason:string>") == expected


@pytest.mark.parametrize(
  "raw, expected",
  [
    ("4", 4),
    ("1", 1),
    ("7", 7),
    ("0", None),
    ("18", None),
    ("34392", None),
    ("", None),
    (None, None),
    ("A", None),
  ],
)
def test_race_class(spark, raw, expected):
  assert convert(spark, c.race_class, raw) == expected


@pytest.mark.parametrize(
  "position, amended_position, expected",
  [
    (2, 1, 1),  # awarded the race
    (1, 2, 2),  # demoted
    (3, 3, 3),
    (4, None, 4),  # most races: no amended_position
    (0, None, 0),  # still 0; finish_position turns it into NULL
    (5, 0, 5),
  ],
)
def test_official_position(spark, position, amended_position, expected):
  df = spark.createDataFrame([(position, amended_position)], "p bigint, a bigint")
  assert df.select(c.official_position(col("p"), col("a"))).first()[0] == expected


@pytest.mark.parametrize(
  "decimal, expected",
  [
    (4.3333, "10/3"),  # exactly on the ladder
    (7.69, "13/2"),  # 6.69/1 is nearer 13/2 (7.5) than 7/1 (8.0)
    (7.8, "7/1"),
    (2.0, "Evens"),
    (1.96, "Evens"),  # Evens (2.0) and 10/11 (1.909) split at 1.9545
    (1.95, "10/11"),
    (1.5, "1/2"),
    (1.01, "1/10"),  # shorter than the ladder
    (5000.0, "500/1"),  # longer than the ladder
    (None, None),
  ],
)
def test_fractional_odds(spark, decimal, expected):
  assert convert(spark, c.fractional_odds, decimal, "double") == expected


def test_fractional_odds_round_trip_the_whole_ladder(spark):
  """Every ladder price's own decimal comes back as that price."""
  for price in c.ODDS_LADDER:
    decimal = 2.0 if price == "Evens" else int(price.split("/")[0]) / int(price.split("/")[1]) + 1
    assert convert(spark, c.fractional_odds, decimal, "double") == price


def _python_shin(decimals, iterations=30):
  """Shin's method in plain Python, to check the Spark version against."""
  implied = [1 / d for d in decimals]
  book = sum(implied)
  z = 0.0
  for _ in range(iterations):
    roots = sum(math.sqrt(z * z + 4 * (1 - z) * p * p / book) for p in implied)
    z = min(max((roots - 2) / (len(implied) - 2), 0.0), 0.5)
  probs = [(math.sqrt(z * z + 4 * (1 - z) * p * p / book) - z) / (2 * (1 - z)) for p in implied]
  return z, probs


def _spark_shin(spark, decimals):
  implied = [1 / d for d in decimals]
  df = spark.createDataFrame([(implied,)], "implied array<double>")
  df = df.withColumn("z", c.shin_z(col("implied")))
  df = df.withColumn("book", aggregate(col("implied"), lit(0.0), lambda total, p: total + p))
  rows = df.select("z", "book", posexplode("implied").alias("i", "p")).orderBy("i")
  rows = rows.select("z", c.shin_probability(col("p"), col("book"), col("z")).alias("prob")).collect()
  return rows[0].z, [row.prob for row in rows]


# An 8-runner race at a 124% book: 6/4 fav down to 50/1.
SHIN_RACE = [2.5, 3.5, 5.0, 7.0, 11.0, 15.0, 26.0, 51.0]


def test_shin_matches_plain_python(spark):
  z, probs = _spark_shin(spark, SHIN_RACE)
  expected_z, expected_probs = _python_shin(SHIN_RACE)
  assert z == pytest.approx(expected_z, abs=1e-12)
  assert probs == pytest.approx(expected_probs, abs=1e-12)
  assert sum(probs) == pytest.approx(1.0, abs=1e-9)


def test_shin_takes_more_margin_off_longshots(spark):
  _, probs = _spark_shin(spark, SHIN_RACE)
  book = sum(1 / d for d in SHIN_RACE)
  proportional = [1 / d / book for d in SHIN_RACE]
  assert probs[0] > proportional[0]  # favourite: higher than an even split of the margin
  assert probs[-1] < proportional[-1]  # 50/1 shot: lower


def test_shin_two_runner_race_is_proportional(spark):
  z, probs = _spark_shin(spark, [1.5, 2.5])
  book = 1 / 1.5 + 1 / 2.5
  assert z == 0.0
  assert probs == pytest.approx([1 / 1.5 / book, 1 / 2.5 / book])


def test_shin_no_margin_leaves_prices_alone(spark):
  fair = [2.0, 4.0, 8.0, 8.0]  # 1/2 + 1/4 + 1/8 + 1/8 = 1
  z, probs = _spark_shin(spark, fair)
  assert z == pytest.approx(0.0, abs=1e-12)
  assert probs == pytest.approx([0.5, 0.25, 0.125, 0.125])


@pytest.mark.parametrize(
  "yards, expected",
  [
    (1100, "5-6f"),
    (1320, "5-6f"),
    (1760, "7-8f"),
    (2200, "9-11f"),
    (2788, "12-14f"),
    (4400, "19-22f"),
    (7040, "23f+"),
    (None, None),
  ],
)
def test_distance_band(spark, yards, expected):
  assert convert(spark, c.distance_band, yards, "int") == expected


@pytest.mark.parametrize(
  "raw, expected",
  [
    ("GD", "GOOD"),
    ("GS", "GOOD_TO_SOFT"),
    ("YLD", "GOOD_TO_SOFT"),
    ("SFT", "SOFT"),
    ("HVY", "HEAVY"),
    ("GF", "FIRM"),
    ("FM", "FIRM"),
    (" fm ", "FIRM"),
    ("ST", "STANDARD"),
    ("STS", "STANDARD"),
    ("SLW", "STANDARD"),
    ("FST", "DIRT_FAST"),
    ("SLP", "DIRT_WET"),
    ("XYZ", None),
    ("", None),
    (None, None),
  ],
)
def test_going_group(spark, raw, expected):
  assert convert(spark, c.going_group, raw) == expected


@pytest.mark.parametrize(
  "name, expected",
  [
    ("Tips For Every Race At raceday-ready.com Handicap Hurdle", "HURDLE"),
    ("Railway Bar Lismullen Hurdle (grade 2)", "HURDLE"),
    ("Boyle Sports Handicap Chase (GBB Race)", "CHASE"),
    ("INHSC Supporting Point-To-Points Hunters Chase", "CHASE"),
    ("Grand Steeplechase", "CHASE"),
    ("Paper Chase Handicap Hurdle", "HURDLE"),
    ("1664 Biere Open NH Flat Race (GBB Race)", "N_H_FLAT"),
    ("Sky Sports Racing Sky 415 Open NH Flat Race (AWT) (GBB Race)", "N_H_FLAT"),
    ("BAR 1 Betting Best Odds Guaranteed Overnight (Pro/Am) Flat Race", "N_H_FLAT"),
    ("Fairyhouse Christmas Party December 12th Point-To-Point Flat Race", "N_H_FLAT"),
    ("Kempton Bumper", "N_H_FLAT"),
    ("Irish Stallion Farms EBF Maiden", "FLAT"),
    ("Racing TV Handicap", "FLAT"),
    # Abroad: France (gallops, jumps, trotting), the US, Hong Kong.
    ("Prix De Vaumas - Attele - Group 3", "TROT"),
    ("Prix Hommage Bernard Bancaud - Attele", "TROT"),
    ("Prix De Marans - Monte", "TROT"),
    ("Prix De Boadilla Del Monte Handicap", "FLAT"),
    ("Prix Le Globe Trotteur Maiden Stakes", "FLAT"),
    ("Prix Docteur Roger Simon Claiming Stakes - Awt", "FLAT"),
    ("Prix Des Aconites Chase", "CHASE"),
    ("Hubert De Navailles Cross Country Chase", "CHASE"),
    ("Prix De Coye Claiming Hurdle", "HURDLE"),
    ("Race 1 - Claiming", "FLAT"),
    ("Race 3 - Peapack Handicap - Grade 2 Hurdle", "HURDLE"),
    ("Bochk Cross-Border Services Handicap", "FLAT"),
    (None, None),
  ],
)
def test_race_type(spark, name, expected):
  df = spark.createDataFrame([(name,)], "name string")
  assert df.select(c.race_type(col("name"))).first()[0] == expected


@pytest.mark.parametrize(
  "race_type, expected",
  [
    ("FLAT", "FLAT"),
    ("HURDLE", "JUMPS"),
    ("CHASE", "JUMPS"),
    ("N_H_FLAT", "JUMPS"),
    ("TROT", None),
    (None, None),
  ],
)
def test_race_code(spark, race_type, expected):
  assert convert(spark, c.race_code, race_type) == expected


@pytest.mark.parametrize(
  "country_code, race_type, expected",
  [
    ("ENG", "HURDLE", "UK_IRE"),
    ("Eire", "FLAT", "UK_IRE"),
    ("USA", "FLAT", "USA"),
    ("FR", "FLAT", "FR"),
    ("FR", "CHASE", "FR"),
    ("FR", "TROT", None),
    ("ENG", None, "UK_IRE"),
    ("HK", "FLAT", None),
    (None, "FLAT", None),
  ],
)
def test_model_region(spark, country_code, race_type, expected):
  df = spark.createDataFrame([(country_code, race_type)], "country_code string, race_type string")
  assert df.select(c.model_region(col("country_code"), col("race_type"))).first()[0] == expected


@pytest.mark.parametrize(
  "raw, expected",
  [
    ("WEIGHEDIN", "complete"),
    ("RESULT", "complete"),
    ("FINISHED", "complete"),
    ("ABANDONED", "abandoned"),
    ("RACEVOID", "abandoned"),
    ("DORMANT", "incomplete"),
    ("OFF", "incomplete"),
    ("GOINGBEHIND", "incomplete"),
    ("", None),
    (None, None),
  ],
)
def test_result_status(spark, raw, expected):
  assert convert(spark, c.result_status, raw) == expected


@pytest.mark.parametrize(
  "raw, expected",
  [
    (
      "<p>A case of sorts can be made for all 5 but <b>RIDE LIKE A GIRL</b> continued"
      " the excellent work.</p><p><b>Kamille Au Kanada</b> next.</p>",
      "A case of sorts can be made for all 5 but RIDE LIKE A GIRL continued"
      " the excellent work. Kamille Au Kanada next.",
    ),
    ("<ol><li>First</li><li>Second</li></ol>", "First Second"),
    ("<b>A BOY NAMED SUSIE</b>'s run", "A BOY NAMED SUSIE's run"),
    ("Fish &amp; Chips&nbsp;won", "Fish & Chips won"),
    ("line one<br>line two", "line one line two"),
    ("won over C&D", "won over C&D"),
    ("<p></p>", None),
    ("", None),
    (None, None),
  ],
)
def test_strip_html(spark, raw, expected):
  assert convert(spark, c.strip_html, raw) == expected


@pytest.mark.parametrize(
  "raw, expected",
  [
    ([{"symbol": "b", "name": "Blinkers", "count": 1}], "b"),
    ([{"symbol": "b"}, {"symbol": "t"}], "b,t"),
    ([{"symbol": ""}, {"symbol": "t"}], "t"),
    ([], None),
    (None, None),
  ],
)
def test_headgear_symbols(spark, raw, expected):
  assert convert(spark, c.headgear_symbols, raw, HEADGEAR_TYPE) == expected


@pytest.mark.parametrize(
  "raw, expected",
  [
    ([{"ride_id": 1, "run_count": "23", "win_count": "9", "place_count": "16"}], (23, 9, 16)),
    ([{"run_count": "5", "win_count": "", "place_count": None}], (5, None, None)),
    ([], (None, None, None)),
    (None, (None, None, None)),
  ],
)
def test_lifetime_stat(spark, raw, expected):
  results = tuple(
    convert(spark, lambda col, f=field: c.lifetime_stat(col, f), raw, LIFETIME_TYPE)
    for field in ("run_count", "win_count", "place_count")
  )
  assert results == expected


@pytest.mark.parametrize(
  "raw, expected",
  [
    ("1 ¾", 1.75),
    ("20", 20.0),
    ("½", 0.5),
    ("3 ¼", 3.25),
    ("nk", 0.3),
    ("NK", 0.3),
    ("hd", 0.2),
    ("sh", 0.1),
    ("nse", 0.05),
    ("dh", 0.0),
    ("dist", 30.0),
    ("", None),
    ("unknown", None),
    (None, None),
  ],
)
def test_lengths(spark, raw, expected):
  result = convert(spark, c.lengths, raw)
  if expected is None:
    assert result is None
  else:
    assert result == pytest.approx(expected)


@pytest.mark.parametrize(
  "raw, expected",
  [
    ("Slowly away, headway 2f out, kept on", True),
    ("Midfield, short of room over 1f out, ran on", True),
    ("Held up, not clear run 2f out, switched left, finished well", True),
    ("Towards rear, badly hampered 3rd, ridden 4 out", True),
    ("Dwelt, always behind", True),
    ("Missed the break, soon recovered", True),
    ("Led, headed 3 out, soon ridden, regained lead 2 out", False),
    ("In rear, mistake 1st, pulled up before 3 out", False),  # the horse's own error
    ("Towards rear, switched to outer over 1f out, kept on", False),
    ("Unchecked progress", False),  # word boundaries
    ("", None),
    (None, None),
  ],
)
def test_had_trouble(spark, raw, expected):
  assert convert(spark, c.had_trouble, raw) == expected


@pytest.mark.parametrize(
  "raw, expected",
  [
    ("Made all, ridden over 2f out, kept on strongly", 1),
    ("Led, headed over 2f out, soon weakened", 1),
    ("Soon led, ridden 2f out, headed final 200 yards", 1),
    ("Led until 3rd, led 5th, headed next", 1),
    ("Tracked leaders, 3rd halfway, weakened", 2),
    ("Wore hood to post, prominent, ridden over 2f out", 2),  # a non-position clause first
    ("Raced keenly tracking leaders on inside, faded", 2),  # modifier stripped
    ("Soon raced in close second, led 2f out", 2),
    ("Midfield, led 6th, weakened before 2 out", 3),  # led later: a move, not the style
    ("Rear of mid-division, mistake 4th", 3),
    ("Never better than midfield", 3),
    ("Held up in rear, headway over 1f out, kept on", 4),
    ("Dwelt and towards rear, never a factor", 4),
    ("Always behind, tailed off", 4),
    ("Slowly into stride, ridden 2f out, led 1f out", None),  # "led 1f out" is a move
    ("Refused to race", None),
    ("", None),
    (None, None),
  ],
)
def test_run_style(spark, raw, expected):
  assert convert(spark, c.run_style, raw) == expected


@pytest.mark.parametrize("raw, expected", [("Good", "Good"), ("", None), ("   ", None), (None, None)])
def test_empty_to_null(spark, raw, expected):
  assert convert(spark, c.empty_to_null, raw) == expected


@pytest.mark.parametrize(
  "raw, expected",
  [
    ("s3://data-jockey-raw-2026-11-11/past/races/date=2026-11-12/948004.json", "past"),
    ("s3://data-jockey-raw-2026-11-11/today/races/date=2026-11-12/948004.json", "today"),
    ("s3://data-jockey-raw-2026-11-11/future/races/date=2026-11-14/946551-t-1.json", "t-1"),
    ("s3://data-jockey-raw-2026-11-11/future/races/date=2026-11-14/946551-t-3.json", "t-3"),
    ("file:///raw/future/racecards/date=2026-11-14/racecards-t-2.json", "t-2"),
    ("file:///raw/past/racecards/date=2026-11-12/racecards.json", "past"),
    ("s3://bucket/other/races/date=2026-11-12/948004.json", None),
    ("", None),
    (None, None),
  ],
)
def test_snapshot(spark, raw, expected):
  assert convert(spark, c.snapshot, raw) == expected


@pytest.mark.parametrize(
  "raw, expected",
  [
    ("past", 0),
    ("today", 1),
    ("t-1", 2),
    ("t-2", 3),
    ("t-3", 4),
    ("future", None),
    (None, None),
  ],
)
def test_snapshot_rank(spark, raw, expected):
  assert convert(spark, c.snapshot_rank, raw) == expected



def test_market_probabilities_are_shin_per_race_and_snapshot(spark):
  """model_value.with_market_probabilities (windows) gives what solving each
  race and snapshot on its own and joining back gave (the old self-join,
  which Spark 3.5 failed to plan on the job's data)."""
  from pyspark.sql import Window
  from pyspark.sql.functions import collect_list
  from pyspark.sql.functions import sum as spark_sum

  from data_jockey.build.model_value import with_market_probabilities

  markets = {(1, "past"): SHIN_RACE, (1, "t-1"): [2.0, 3.0, 9.0, 9.0], (2, "past"): [1.5, 4.0, 6.0], (3, "past"): [1.8, 2.2]}
  rows = [
    (race_id * 100 + i, race_id, snapshot, decimal)
    for (race_id, snapshot), decimals in markets.items()
    for i, decimal in enumerate(decimals)
  ]
  df = spark.createDataFrame(rows, "ride_id long, race_id long, snapshot string, market_odds_decimal double")

  implied = df.withColumn("_implied", lit(1.0) / col("market_odds_decimal"))
  races = implied.groupBy("race_id", "snapshot").agg(
    collect_list("_implied").alias("_all"),
    spark_sum("_implied").alias("_book"),
  )
  races = races.withColumn("_z", c.shin_z(col("_all"))).drop("_all")
  expected = implied.join(races, ["race_id", "snapshot"])
  shin = expected.withColumn("_shin", c.shin_probability(col("_implied"), col("_book"), col("_z")))
  field = Window.partitionBy("race_id", "snapshot")
  expected = shin.withColumn("market_prob", col("_shin") / spark_sum("_shin").over(field))
  expected = {(row.ride_id, row.snapshot): (row._z, row.market_prob, row._book * 100) for row in expected.collect()}

  result = with_market_probabilities(df).collect()
  assert len(result) == len(rows)
  for row in result:
    z, prob, book = expected[(row.ride_id, row.snapshot)]
    assert (row._z, row.market_prob, row.book_percentage) == pytest.approx((z, prob, book), abs=1e-12)
  # Every runner carries its own race's z: 8 runners, 4, 3, 2 (proportional).
  assert len({(row.race_id, row.snapshot, row._z) for row in result}) == len(markets)


@pytest.mark.parametrize(
  "field_size, has_handicap, places, fraction",
  [
    (4, False, None, None),
    (5, False, 2, 0.25),
    (7, True, 2, 0.25),
    (8, False, 3, 0.2),
    (11, True, 3, 0.2),
    (12, True, 3, 0.25),
    (15, False, 3, 0.2),
    (16, False, 3, 0.2),
    (16, True, 4, 0.25),
  ],
)
def test_each_way_terms(spark, field_size, has_handicap, places, fraction):
  df = spark.createDataFrame([(field_size, has_handicap)], "field_size int, has_handicap boolean")
  terms = [
    c.each_way_places(col("field_size"), col("has_handicap")),
    c.each_way_fraction(col("field_size"), col("has_handicap")),
  ]
  assert tuple(df.select(*terms).first()) == (places, fraction)
