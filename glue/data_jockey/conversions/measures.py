"""Measurements in the source's display formats: distances, beaten lengths,
times, weights and prize money."""

from pyspark.sql import Column
from pyspark.sql.functions import coalesce, lit, lower, regexp_replace, trim, upper, when
from pyspark.sql.functions import round as spark_round

from data_jockey.conversions.parsing import extract_regex, lookup

YARDS_PER_MILE = 1760
YARDS_PER_FURLONG = 220
LBS_PER_STONE = 14

DISTANCE_PATTERN = r"^\s*(\d+[mfy]\s*)+$"
TIME_PATTERN = r"^\s*(?:(\d+)m\s*)?(\d+(?:\.\d+)?)s\s*$"
WEIGHT_PATTERN = r"^\s*(\d+)-(\d+)\s*$"
PRIZE_PATTERN = r"^\s*([\d,]+(?:\.\d+)?)(?:\s+([A-Za-z]{3}))?\s*$"
# A beaten distance in lengths: '1 ¾', '20', '½'.
LENGTHS_PATTERN = r"^\s*(\d+)?\s*([¼½¾])?\s*$"
LENGTH_FRACTIONS = {"¼": 0.25, "½": 0.5, "¾": 0.75}
# The source's short distances, in lengths (the usual conversions).
LENGTH_WORDS = {
  "dh": 0.0,  # dead heat
  "nse": 0.05,  # nose
  "sh": 0.1,  # short head
  "shd": 0.1,
  "hd": 0.2,  # head
  "snk": 0.25,  # short neck
  "nk": 0.3,  # neck
  "dist": 30.0,  # distance: too far to measure
}
# Distance bands for "has won at this sort of trip": (upper limit in yards,
# label), limits half a furlong above each band's longest trip.
DISTANCE_BANDS = [
  (1430, "5-6f"),
  (1870, "7-8f"),
  (2530, "9-11f"),
  (3190, "12-14f"),
  (4070, "15-18f"),
  (4950, "19-22f"),
]
LONGEST_DISTANCE_BAND = "23f+"


def _distance_part(distance: Column, unit: str) -> Column:
  """The number before `unit` ('m', 'f' or 'y') in a distance, or 0 if that unit isn't there."""
  number = extract_regex(distance, rf"(\d+){unit}", 1).cast("int")
  return coalesce(number, lit(0))


def distance_yards(distance: Column) -> Column:
  """'1m 4f 148y' -> 2788. Any mix of miles, furlongs and yards."""
  is_distance = distance.rlike(DISTANCE_PATTERN)
  miles = _distance_part(distance, "m") * YARDS_PER_MILE
  furlongs = _distance_part(distance, "f") * YARDS_PER_FURLONG
  yards = _distance_part(distance, "y")
  total_yards = (miles + furlongs + yards).cast("int")

  return (
    when(is_distance, total_yards)
    .otherwise(lit(None))
  )


def distance_band(yards: Column) -> Column:
  """Distance in yards -> band label, e.g. 2200 (1m 2f) -> '9-11f'; NULL stays NULL."""
  band = when(yards.isNull(), lit(None))
  for upper_limit, label in DISTANCE_BANDS:
    band = band.when(yards <= upper_limit, lit(label))
  return band.otherwise(lit(LONGEST_DISTANCE_BAND))


def lengths(distance: Column) -> Column:
  """A beaten distance to lengths: '1 ¾' -> 1.75, '20' -> 20.0, '½' -> 0.5,
  'nk' -> 0.3. The winner's (no distance), and anything unrecognised -> NULL."""
  word_lengths = lookup(lower(trim(distance)), LENGTH_WORDS)
  whole = extract_regex(distance, LENGTHS_PATTERN, 1).cast("double")
  fraction_symbol = extract_regex(distance, LENGTHS_PATTERN, 2)
  fraction = coalesce(lookup(fraction_symbol, LENGTH_FRACTIONS), lit(0.0))
  has_number = whole.isNotNull() | fraction_symbol.isNotNull()
  number_lengths = coalesce(whole, lit(0.0)) + fraction

  return (
    when(word_lengths.isNotNull(), word_lengths)
    .when(has_number, number_lengths)
    .otherwise(lit(None))
  )


def time_seconds(time: Column) -> Column:
  """Winning time to seconds: '1m 45.20s' -> 105.2, '58.31s' -> 58.31."""
  minutes = extract_regex(time, TIME_PATTERN, 1).cast("int")
  minutes = coalesce(minutes, lit(0))  # '58.31s' has no minutes part
  seconds = extract_regex(time, TIME_PATTERN, 2).cast("double")

  is_time = time.rlike(TIME_PATTERN)
  total_seconds = spark_round(minutes * 60 + seconds, 2)

  return (
    when(is_time, total_seconds)
    .otherwise(lit(None))
  )


def weight_lbs(weight: Column) -> Column:
  """Stones-pounds to pounds: '8-12' -> 124. '0-0' means unknown -> NULL."""
  stones = extract_regex(weight, WEIGHT_PATTERN, 1).cast("int")
  pounds = extract_regex(weight, WEIGHT_PATTERN, 2).cast("int")

  lbs = stones * LBS_PER_STONE + pounds
  is_known = lbs > 0

  return (
    when(is_known, lbs)
    .otherwise(lit(None))
  )


def prize_amount(prize: Column) -> Column:
  """'1,500.0 EUR' -> 1500.00 (DECIMAL(12,2))."""
  amount = extract_regex(prize, PRIZE_PATTERN, 1)
  without_commas = regexp_replace(amount, ",", "")
  return without_commas.cast("decimal(12,2)")


def prize_currency(prize: Column) -> Column:
  """'1500.0 EUR' -> 'EUR'; NULL if the amount isn't valid or there's no currency."""
  currency = extract_regex(prize, PRIZE_PATTERN, 2)
  return upper(currency)
