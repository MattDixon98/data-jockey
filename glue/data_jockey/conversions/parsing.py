"""Shared parsing helpers, and the source's generic formats: file paths
(snapshots), HTML, headgear and lifetime-stats lists."""

from pyspark.sql import Column
from pyspark.sql.functions import array_join, concat, create_map, get, lit, regexp_extract, regexp_replace, transform
from pyspark.sql.functions import trim, when
from pyspark.sql.functions import filter as spark_filter

# {past|today|future}/{racecards|races}/date=YYYY-MM-DD/{name}[-t-N].json
SNAPSHOT_PATH_PATTERN = r"/(past|today|future)/(?:racecards|races)/date=[^/]+/[^/]*?(?:-t-(\d+))?\.json$"

# Verdicts only use <b>, <p>, <ol> and <li> and (so far) no entities; these
# cover the common ones in case that changes.
HTML_ENTITIES = {
  "&nbsp;": " ",
  "&lt;": "<",
  "&gt;": ">",
  "&quot;": '"',
  "&#39;": "'",
  "&amp;": "&",  # last, so "&amp;lt;" doesn't become "<"
}
BLOCK_TAG_PATTERN = r"(?i)</?\s*(p|br|div|li|ol|ul)\b[^>]*>"


def empty_to_null(value: Column) -> Column:
  """'' or whitespace -> NULL; anything else unchanged."""
  has_text = trim(value) != ""

  return (
    when(has_text, value)
    .otherwise(lit(None))
  )


def extract_regex(value: Column, pattern: str, group: int) -> Column:
  """The text matched by capture group `group` of `pattern`, or NULL if it didn't match."""
  extracted = regexp_extract(value, pattern, group)  # '' when there's no match
  return empty_to_null(extracted)


def lookup(value: Column, mapping: dict) -> Column:
  """mapping[value]; NULL for a value that isn't a key (or NULL)."""
  pairs = [lit(item) for pair in mapping.items() for item in pair]
  return create_map(*pairs)[value]


def snapshot(source_file: Column) -> Column:
  """Which crawl a raw file is from, by its path: 'past', 'today' or 't-N'
  (future files, N days before the race). Any other path -> NULL."""
  phase = extract_regex(source_file, SNAPSHOT_PATH_PATTERN, 1)
  days_ahead = extract_regex(source_file, SNAPSHOT_PATH_PATTERN, 2)
  is_future = phase == "future"
  future_snapshot = concat(lit("t-"), days_ahead)

  return (
    when(is_future, future_snapshot)
    .when(phase.isNotNull(), phase)
    .otherwise(lit(None))
  )


def snapshot_rank(snapshot_name: Column) -> Column:
  """Order of trust, lowest first: past 0, today 1, t-1 2, t-2 3, t-3 4.
  Results only exist in past; later snapshots have fresher odds and entries."""
  days_ahead = extract_regex(snapshot_name, r"^t-(\d+)$", 1).cast("int")
  is_past = snapshot_name == "past"
  is_today = snapshot_name == "today"
  is_future = days_ahead.isNotNull()

  return (
    when(is_past, lit(0))
    .when(is_today, lit(1))
    .when(is_future, days_ahead + 1)
    .otherwise(lit(None))
  )


def strip_html(html: Column) -> Column:
  """Verdict HTML to plain text, entities decoded and whitespace collapsed."""
  # Block tags separate sentences/list items, so they become a space; inline
  # tags like <b> sit inside words ("<b>SUSIE</b>'s") and are just removed.
  text = regexp_replace(html, BLOCK_TAG_PATTERN, " ")
  text = regexp_replace(text, r"<[^>]*>", "")
  for entity, char in HTML_ENTITIES.items():
    text = regexp_replace(text, entity, char)
  text = regexp_replace(text, r"\s+", " ")
  text = trim(text)
  return empty_to_null(text)


def headgear_symbols(headgear: Column) -> Column:
  """headgear array [{'symbol': 'b'}, {'symbol': 't'}] -> 'b,t'; [] -> NULL."""
  symbols = transform(headgear, lambda item: item.getField("symbol"))
  non_empty_symbols = spark_filter(symbols, lambda symbol: symbol.isNotNull() & (symbol != ""))
  joined = array_join(non_empty_symbols, ",")
  return empty_to_null(joined)


def lifetime_stat(stats: Column, field: str) -> Column:
  """One count from horse_lifetime_stats, e.g. field='run_count'. The source
  sends a one-element list with the counts as strings; [] -> NULL."""
  first_entry = get(stats, 0)
  return first_entry.getField(field).cast("int")
