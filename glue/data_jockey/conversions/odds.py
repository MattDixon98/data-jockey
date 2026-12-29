"""Odds: fractional <-> decimal, fair probabilities from a race's prices
(Shin's method, which takes the bookmakers' margin off), and each-way terms."""

from pyspark.sql import Column
from pyspark.sql.functions import aggregate, greatest, least, lit, lower, sequence, size, sqrt, trim, when
from pyspark.sql.functions import round as spark_round

from data_jockey.conversions.parsing import extract_regex

ODDS_PATTERN = r"^\s*(\d+)\s*/\s*(\d+)\s*$"
EVENS = ["evs", "evens", "evn"]
# The standard prices bookmakers quote, shortest first. Our own odds are
# exact (1 / probability) and get shown as the nearest of these.
ODDS_LADDER = [
  "1/10", "1/9", "1/8", "2/15", "1/7", "2/13", "1/6", "2/11", "1/5", "2/9", "1/4", "2/7", "3/10",
  "1/3", "4/11", "2/5", "4/9", "1/2", "8/15", "4/7", "8/13", "4/6", "8/11", "4/5", "5/6", "10/11",
  "Evens", "11/10", "6/5", "5/4", "11/8", "6/4", "13/8", "7/4", "15/8", "2/1", "9/4", "5/2", "11/4",
  "3/1", "10/3", "7/2", "4/1", "9/2", "5/1", "11/2", "6/1", "13/2", "7/1", "15/2", "8/1", "17/2",
  "9/1", "10/1", "11/1", "12/1", "14/1", "16/1", "18/1", "20/1", "22/1", "25/1", "28/1", "33/1",
  "40/1", "50/1", "66/1", "80/1", "100/1", "125/1", "150/1", "200/1", "250/1", "500/1",
]
# Shin's method: repeats of the update for z (30 settle a real race to ~1e-13)
# and the range z is kept in, so odd prices can't push it towards 1.
SHIN_ITERATIONS = 30
SHIN_MAX_Z = 0.5


def odds_decimal(odds: Column) -> Column:
  """Fractional odds to decimal (stake included): '9/2' -> 5.5, 'Evs' -> 2.0."""
  numerator = extract_regex(odds, ODDS_PATTERN, 1).cast("double")
  denominator = extract_regex(odds, ODDS_PATTERN, 2).cast("double")

  is_evens = lower(trim(odds)).isin(EVENS)
  is_fraction = denominator > 0
  decimal = spark_round(numerator / denominator + 1, 4)

  return (
    when(is_evens, lit(2.0))
    .when(is_fraction, decimal)
    .otherwise(lit(None))
  )


def _ladder_decimal(price: str) -> float:
  if price == "Evens":
    return 2.0
  numerator, denominator = price.split("/")
  return int(numerator) / int(denominator) + 1


def fractional_odds(decimal: Column) -> Column:
  """Decimal odds -> the nearest price on ODDS_LADDER: 5.4 -> '9/2'."""
  decimals = [_ladder_decimal(price) for price in ODDS_LADDER]
  price = when(decimal.isNull(), lit(None))
  for index, ladder_price in enumerate(ODDS_LADDER[:-1]):
    halfway = (decimals[index] + decimals[index + 1]) / 2
    price = price.when(decimal < halfway, lit(ladder_price))

  return price.otherwise(lit(ODDS_LADDER[-1]))


def _shin_root(implied: Column, book: Column, z: Column) -> Column:
  """sqrt(z^2 + 4(1 - z) p^2 / B): the part of Shin's formula shared by z and the probabilities."""
  return sqrt(z * z + lit(4.0) * (lit(1.0) - z) * implied * implied / book)


def shin_z(implied: Column) -> Column:
  """Shin's z for one race, from the array of its runners' 1/decimal odds.

  z is how lopsided the bookmakers' margin is: 0 spreads it evenly
  (proportional), higher takes more of it off the longshots. It has no
  closed form, so the update z = (sum of roots - 2) / (runners - 2) is
  repeated SHIN_ITERATIONS times, inside Spark (aggregate over a sequence).
  Two-runner races can't be solved this way and get 0 (proportional)."""
  book = aggregate(implied, lit(0.0), lambda total, p: total + p)
  runners = size(implied)

  def update(z: Column, _: Column) -> Column:
    roots = aggregate(implied, lit(0.0), lambda total, p: total + _shin_root(p, book, z))
    next_z = (roots - lit(2.0)) / (runners - lit(2))
    return least(greatest(next_z, lit(0.0)), lit(SHIN_MAX_Z))

  iterated = aggregate(sequence(lit(1), lit(SHIN_ITERATIONS)), lit(0.0), update)
  has_enough_runners = runners > 2

  return (
    when(has_enough_runners, iterated)
    .otherwise(lit(0.0))
  )


def shin_probability(implied: Column, book: Column, z: Column) -> Column:
  """One runner's fair win probability under Shin's method, from its 1/odds,
  the race's book (sum of 1/odds) and the race's z. The race's runners add up
  to 1 (to ~1e-13; build/model_value.py rescales away the remainder).
  z = 0 (two runners, or no margin to take off) is an even split: 1/odds over
  the book. Shin's formula gives 1/odds over sqrt(book) there, which doesn't add up to 1."""
  root = _shin_root(implied, book, z)
  shin = (root - z) / (lit(2.0) * (lit(1.0) - z))
  proportional = implied / book
  is_even_split = z == lit(0.0)

  return (
    when(is_even_split, proportional)
    .otherwise(shin)
  )


# --- Each-way terms -----------------------------------------------------------
# The bookmakers' standard UK/IRE terms, by runners at the off. The source's own
# races.placed_count agrees with each_way_places on every UK/IRE race (29 Dec 2026).

# Never more than 4 places (16+ runner handicaps).
MAX_EACH_WAY_PLACES = 4


def each_way_places(field_size: Column, has_handicap: Column) -> Column:
  """How many places pay: none under 5 runners (win only, NULL), 2 for 5-7,
  3 for 8+, 4 in a 16+ runner handicap."""
  is_win_only = field_size < 5
  is_small_field = field_size < 8
  is_big_handicap = has_handicap & (field_size >= 16)
  return (
    when(is_win_only, lit(None).cast("int"))
    .when(is_small_field, lit(2))
    .when(is_big_handicap, lit(MAX_EACH_WAY_PLACES))
    .otherwise(lit(3))
  )


def each_way_fraction(field_size: Column, has_handicap: Column) -> Column:
  """The share of the win odds a place pays: 1/4 for 5-7 runners and in
  handicaps of 12+, 1/5 otherwise (8+ non-handicaps, 8-11 runner handicaps);
  NULL under 5 runners (win only)."""
  is_win_only = field_size < 5
  is_small_field = field_size < 8
  is_big_handicap = has_handicap & (field_size >= 12)
  return (
    when(is_win_only, lit(None).cast("double"))
    .when(is_small_field | is_big_handicap, lit(0.25))
    .otherwise(lit(0.2))
  )
