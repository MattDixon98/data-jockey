"""Jockeys and trainers: every ride of ours for their win rates, and what
changed since the horse's last run (trainer, jockey, headgear)."""

from pyspark.sql import Column, DataFrame
from pyspark.sql.functions import array_join, array_sort, coalesce, col, lit, split, when
from pyspark.sql.functions import sum as spark_sum

from data_jockey.build.utilities import as_of, complete_runs, fill

# Shrinkage: a win rate is (wins + PRIOR_WIN_RATE * n) / (runs + n), so a small
# sample stays close to the average (about one winner per ten runners) and
# no history at all gives exactly the average.
PRIOR_WIN_RATE = 0.1
JOCKEY_PRIOR_RIDES = 20
TRAINER_PRIOR_RUNS = 20


def shrunk_win_rate(wins: Column, runs: Column, prior_runs: int) -> Column:
  prior_wins = lit(PRIOR_WIN_RATE * prior_runs)
  return (wins + prior_wins) / (runs + lit(prior_runs))


def ride_history(runners: DataFrame, races: DataFrame) -> DataFrame:
  """Every ride of ours (complete races in a modelled region), for jockey and
  trainer win rates (across regions: a jockey or trainer is the same one
  abroad), and each horse's trainer, jockey and headgear at its last run (the
  source's listing of earlier runs has none of them). Headgear as sorted
  symbols, '' for none, so 'none' isn't skipped as NULL."""
  is_win = coalesce((col("finish_position") == 1).cast("int"), lit(0))
  return complete_runs(runners, races).select(
    "horse_id",
    "jockey_id",
    "trainer_id",
    "race_date",
    lit(1).alias("run"),
    is_win.alias("is_win"),
    headgear_set(col("headgear")).alias("headgear_worn"),
  )


def headgear_set(headgear: Column) -> Column:
  """Headgear symbols ('t,b') sorted ('b,t'), '' for none: comparable between runs."""
  symbols = array_sort(split(coalesce(headgear, lit("")), ","))
  return array_join(symbols, ",")


def change_signals(jockey_win_rate: Column, trainer_win_rate: Column) -> dict[str, Column]:
  """What changed since the horse's last run in our own results: trainer
  (a new stable), jockey, headgear (on, off or different), and how much
  better the new jockey's or trainer's win rate is than the last one's (as of
  today; 0 when unchanged). All FALSE / 0 without a last run of ours. Headgear
  is declared late: t-2/t-3 rows may not have it yet."""
  has_last_run = coalesce(col("own_runs") > 0, lit(False))

  def changed(now: str, before: str) -> Column:
    is_known = col(now).isNotNull() & col(before).isNotNull()
    return coalesce(has_last_run & is_known & (col(now) != col(before)), lit(False))

  trainer_changed = changed("trainer_id", "last_trainer_id")
  jockey_changed = changed("jockey_id", "last_jockey_id")
  headgear_now = headgear_set(col("headgear"))
  last_headgear = col("last_headgear")
  headgear_on = coalesce(has_last_run & (headgear_now != "") & (last_headgear == ""), lit(False))
  headgear_off = coalesce(has_last_run & (headgear_now == "") & (last_headgear != ""), lit(False))
  headgear_changed = coalesce(has_last_run & (headgear_now != last_headgear), lit(False))

  last_jockey_rate = shrunk_win_rate(fill("last_jockey_wins"), fill("last_jockey_runs"), JOCKEY_PRIOR_RIDES)
  last_trainer_rate = shrunk_win_rate(fill("last_trainer_wins"), fill("last_trainer_runs"), TRAINER_PRIOR_RUNS)
  jockey_upgrade = (
    when(jockey_changed, jockey_win_rate - last_jockey_rate)
    .otherwise(lit(0.0))
  )
  trainer_upgrade = (
    when(trainer_changed, trainer_win_rate - last_trainer_rate)
    .otherwise(lit(0.0))
  )
  return {
    "has_last_own_run": has_last_run,
    "trainer_changed": trainer_changed,
    "jockey_changed": jockey_changed,
    "headgear_on": headgear_on,
    "headgear_off": headgear_off,
    "headgear_changed": headgear_changed,
    "jockey_upgrade": jockey_upgrade,
    "trainer_upgrade": trainer_upgrade,
  }


def recent_rides(rider_runs: DataFrame, rides: DataFrame, key: str, prefix: str, days: int) -> DataFrame:
  """<prefix>_rides_<days>d and <prefix>_wins_<days>d in the `days` days before each race day."""
  history = rider_runs.where(col(key).isNotNull())
  aggregates = {
    f"{prefix}_rides_{days}d": spark_sum("run"),
    f"{prefix}_wins_{days}d": spark_sum("is_win"),
  }
  return as_of(history, rides, [key], aggregates, days=days)
