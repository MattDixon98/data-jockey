import json
from pathlib import Path

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.functions import col

from data_jockey import build, models, raw_schemas
from data_jockey.conversions import MODEL_REGIONS
from data_jockey.tables import TABLES, local_ddl

# Real crawler output in the raw bucket's layout: {past,today,future}/{racecards,races}/date=*/
FIXTURES = Path(__file__).parent / "fixtures"

# One day's past racecard (2026-11-10) and four of its races: 947829 (UK
# jumps), 948441 (French trotting), 948432 (a French flat race) and 948466
# (USA). See test_build.py's docstring.
RACE_FILES = sorted(FIXTURES.glob("past/races/date=2026-11-10/*.json"))
CARD_FILES = sorted(FIXTURES.glob("past/racecards/date=2026-11-10/*.json"))

SNAPSHOT_DATES = ("2026-11-12", "2026-11-14")
SNAPSHOT_RACE_FILES = sorted(
  path for date in SNAPSHOT_DATES for path in FIXTURES.glob(f"*/races/date={date}/*.json")
)
SNAPSHOT_CARD_FILES = sorted(
  path for date in SNAPSHOT_DATES for path in FIXTURES.glob(f"*/racecards/date={date}/*.json")
)

UK_RACE, FR_TROT_RACE, FR_GALLOP_RACE, US_RACE = 947829, 948441, 948432, 948466
SETTLED_RACE, UPCOMING_RACE = 948004, 946551
# Fratas: second past the post in 948004 and awarded the race.
FRATAS = 1082171

# The real first model (trained on races up to 2026-11-12), so its SQL inputs
# are checked against Spark here as well as Athena in training.
MODEL = json.loads((FIXTURES / "model" / "2026-11-13.json").read_text())
# The same weights as a USA model (same version, as both regions train the same
# day), with one weight changed so the two regions' prices differ.
US_MODEL = json.loads(json.dumps({**MODEL, "region": "USA"}))
US_MODEL["inputs"][0]["weight"] *= 2


# The live settings: USA and FR switched off (24 Dec 2026), UK/IRE only.
LIVE_MODEL_REGIONS = dict(MODEL_REGIONS)
LIVE_MODEL_FOLDERS = dict(models.MODEL_FOLDERS)
# Every region the code supports. The tests run with all of them on, so the
# per-region machinery (and the US and French fixtures) stay covered, and
# turning a region back on needs no test changes.
ALL_MODEL_REGIONS = {"UK_IRE": LIVE_MODEL_REGIONS["UK_IRE"], "USA": ["USA"], "FR": ["FR"]}
ALL_MODEL_FOLDERS = {"UK_IRE": "", "USA": "usa/", "FR": "fr/"}


@pytest.fixture(scope="session", autouse=True)
def all_regions_on():
  """Turns every region on for the session, in place (other modules hold the
  same dicts), and puts the live settings back after."""
  for live, every in [(MODEL_REGIONS, ALL_MODEL_REGIONS), (models.MODEL_FOLDERS, ALL_MODEL_FOLDERS)]:
    live.clear()
    live.update(every)
  yield
  for live, saved in [(MODEL_REGIONS, LIVE_MODEL_REGIONS), (models.MODEL_FOLDERS, LIVE_MODEL_FOLDERS)]:
    live.clear()
    live.update(saved)


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
  session = (
    SparkSession.builder.master("local[1]")
    .appName("data-jockey-tests")
    .config("spark.ui.enabled", "false")
    # Building every table (model_odds/model_value/scorecard have big plans)
    # ran the default 1g out of heap.
    .config("spark.driver.memory", "2g")
    # Plan text (for the UI/listeners, built on every action) is uncapped by default, and
    # on pyspark 3.5.4 the model tables' plans render to more than the 2g heap (OOM in
    # QueryExecution.explainString). Only the description is cut; results are the same.
    .config("spark.sql.maxPlanStringLength", "1m")
    .config("spark.sql.shuffle.partitions", "1")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.warehouse.dir", str(tmp_path_factory.mktemp("warehouse")))
    .getOrCreate()
  )
  yield session
  session.stop()


@pytest.fixture(scope="session")
def target_schemas(spark):
  """Each table's schema, from its DDL created as a local table."""
  spark.sql("CREATE DATABASE IF NOT EXISTS build_check")
  schemas = {}
  for name in TABLES:
    spark.sql(local_ddl(name, "build_check"))
    schemas[name] = spark.table(f"build_check.{name}").schema
  yield schemas
  spark.sql("DROP DATABASE build_check CASCADE")


def build_tables(spark, target_schemas, card_files, race_files):
  """Every table, built once and checkpointed: the data is kept but the long
  query plan behind it (raw JSON -> ... -> model_scorecard) is dropped, so each
  test runs on a small table instead of re-planning the whole chain."""
  cards = raw_schemas.read_raw(spark, raw_schemas.RACECARD_MEETING, card_files)
  races = raw_schemas.read_raw(spark, raw_schemas.RACE, race_files)
  # keep=checkpoint, as the job does: the model tables plan from checkpoints.
  built = build.build_all(cards, races, [MODEL, US_MODEL], keep=build.checkpoint)
  checkpointed = {
    name: build.conform(df, target_schemas[name]).localCheckpoint() for name, df in built.items()
  }
  # build_all's own caches were only needed to build the checkpoints.
  spark.catalog.clearCache()
  return checkpointed


@pytest.fixture(scope="session")
def tables(spark, target_schemas):
  return build_tables(spark, target_schemas, CARD_FILES, RACE_FILES)


@pytest.fixture(scope="session")
def snapshot_tables(spark, target_schemas):
  return build_tables(spark, target_schemas, SNAPSHOT_CARD_FILES, SNAPSHOT_RACE_FILES)


def raw_json(race_id):
  return json.loads(next(f for f in RACE_FILES if f.stem == str(race_id)).read_text())


def snapshot_json(race_id, snapshot):
  suffix = "" if snapshot in ("past", "today") else f"-{snapshot}"
  phase = "future" if snapshot.startswith("t-") else snapshot
  (path,) = FIXTURES.glob(f"{phase}/races/*/{race_id}{suffix}.json")
  return json.loads(path.read_text())


def table_rows(df, **where):
  for column, value in where.items():
    df = df.where(col(column) == value)
  return [r.asDict() for r in df.collect()]
