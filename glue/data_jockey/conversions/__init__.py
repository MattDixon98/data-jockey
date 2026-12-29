"""Conversions from the source's display strings to clean values.

Each function takes Spark column(s) and returns a column expression built from
Spark's own functions, so everything runs inside Spark (no Python UDFs). The
build modules call these as `conv.odds_decimal(ride.betting.current_odds)`.

Empty strings, unparseable values and the source's "unknown" markers (`0-0`
weight, position 0) all become NULL rather than failing the run. Formats are
the ones seen in the real crawler output.

One module per subject, everything re-exported here: parsing (shared helpers,
file paths, HTML), odds, comments (in-running), measures (distances, lengths,
times, weights, prizes), races (race type, going, region, results).
"""

from data_jockey.conversions.comments import had_trouble, run_style
from data_jockey.conversions.measures import distance_band, distance_yards, lengths, prize_amount, prize_currency
from data_jockey.conversions.measures import time_seconds, weight_lbs
from data_jockey.conversions.odds import MAX_EACH_WAY_PLACES, ODDS_LADDER, each_way_fraction, each_way_places
from data_jockey.conversions.odds import fractional_odds, odds_decimal, shin_probability, shin_z
from data_jockey.conversions.parsing import empty_to_null, headgear_symbols, lifetime_stat, snapshot, snapshot_rank
from data_jockey.conversions.parsing import strip_html
from data_jockey.conversions.races import MODEL_REGIONS, UK_IRE_COUNTRY_CODES, finish_position, form_score, going_group
from data_jockey.conversions.races import model_region, non_finisher_reason, official_position, race_class, race_code
from data_jockey.conversions.races import race_type, result_status

__all__ = [
  "MAX_EACH_WAY_PLACES",
  "MODEL_REGIONS",
  "ODDS_LADDER",
  "UK_IRE_COUNTRY_CODES",
  "distance_band",
  "distance_yards",
  "each_way_fraction",
  "each_way_places",
  "empty_to_null",
  "finish_position",
  "form_score",
  "fractional_odds",
  "going_group",
  "had_trouble",
  "headgear_symbols",
  "lengths",
  "lifetime_stat",
  "model_region",
  "non_finisher_reason",
  "odds_decimal",
  "official_position",
  "prize_amount",
  "prize_currency",
  "race_class",
  "race_code",
  "race_type",
  "result_status",
  "run_style",
  "shin_probability",
  "shin_z",
  "snapshot",
  "snapshot_rank",
  "strip_html",
  "time_seconds",
  "weight_lbs",
]
