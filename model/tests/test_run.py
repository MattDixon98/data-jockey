"""run(): one model per region, each in its own S3 folder, with Athena and S3
faked (the queries answered with synthetic races)."""

import json
import re
from datetime import date

import pandas as pd
import pytest

from conftest import FAST, TRUE_WEIGHTS, interaction_winners, make_rows
from data_jockey_model import run as running
from data_jockey_model.boosted import FeatureSet
from data_jockey_model.data import input_aliases

BLEND_COLUMNS = ["market", "race_id", "ride_id", "race_date", "model_prob", "market_prob", "won"]

# USA and FR are switched off in run.REGIONS; the per-region machinery is still
# tested with all three, so turning one back on needs no test changes.
MULTI_REGIONS = [
  running.RegionSetup("UK_IRE", "", running.pipeline.TEST_DAYS),
  running.RegionSetup("USA", "usa/", 42),
  running.RegionSetup("FR", "fr/", 42),
]


class FakeS3:
  def __init__(self, documents=None):
    self.documents = dict(documents or {})
    self.deleted = []

  def read_json(self, s3, bucket, key):
    return self.documents.get(key)

  def write_text(self, s3, bucket, key, text, content_type):
    self.documents[key] = json.loads(text) if key.endswith(".json") else text

  def write_bytes(self, s3, bucket, key, body, content_type="application/octet-stream"):
    self.documents[key] = body

  def delete(self, s3, bucket, key):
    self.deleted.append(key)


@pytest.fixture
def fake(monkeypatch, small_inputs):
  s3 = FakeS3()
  failing = set()

  def query(athena, s3_client, sql, output):
    if "model_value" in sql:
      if "blend" in failing:
        raise RuntimeError("COLUMN_NOT_FOUND: region")
      return pd.DataFrame(columns=BLEND_COLUMNS)
    region = re.search(r"region IN \('(\w+)'\)", sql).group(1)
    if region in failing:
      raise RuntimeError(f"{region} query failed")
    aliases = input_aliases(small_inputs)
    rows = make_rows(small_inputs, TRUE_WEIGHTS, aliases, seed=2)
    if region in s3.interaction:
      rows = interaction_winners(rows, aliases)
    rows["region"] = region
    return rows

  monkeypatch.setattr(running, "REGIONS", MULTI_REGIONS)
  monkeypatch.setattr(running, "INPUTS", small_inputs)
  monkeypatch.setattr(running, "EXTENDED", FeatureSet("small", small_inputs))
  monkeypatch.setattr(running, "CATBOOST_SETTINGS", FAST)
  monkeypatch.setattr(running, "write_bytes", s3.write_bytes)
  monkeypatch.setattr(running, "query", query)
  monkeypatch.setattr(running, "read_json", s3.read_json)
  monkeypatch.setattr(running, "write_text", s3.write_text)
  monkeypatch.setattr(running, "delete", s3.delete)
  s3.failing = failing
  s3.interaction = set()  # regions whose winners need trees (CatBoost wins there)
  return s3


def _run():
  return running.run(None, None, "bucket", "data_jockey", "s3://bucket/tmp/")


def test_only_uk_ire_is_trained():
  assert [setup.region for setup in running.REGIONS] == ["UK_IRE"]


def test_each_region_is_published_in_its_own_folder(fake):
  results = _run()
  assert set(results) == {"UK_IRE", "USA", "FR"}
  uk = fake.documents["model/current.json"]
  usa = fake.documents["model/usa/current.json"]
  fr = fake.documents["model/fr/current.json"]
  assert (uk["region"], usa["region"], fr["region"]) == ("UK_IRE", "USA", "FR")
  assert uk["version"] == usa["version"] == fr["version"]
  assert f"model/usa/promoted/{usa['version']}.json" in fake.documents
  assert f"model/fr/promoted/{fr['version']}.json" in fake.documents
  # The test window is each region's own.
  assert pd.Timestamp(usa["test"]["to"]) - pd.Timestamp(usa["test"]["from"]) == pd.Timedelta(days=41)
  assert pd.Timestamp(uk["test"]["to"]) - pd.Timestamp(uk["test"]["from"]) == pd.Timedelta(days=83)
  # The blend is UK_IRE's only: in its report, removed (too few races) at the top.
  assert "## Blend" in fake.documents[f"model/versions/{uk['version']}.md"]
  assert "## Blend" not in fake.documents[f"model/usa/versions/{usa['version']}.md"]
  assert fake.deleted == ["model/blend.json"]


def test_a_failing_region_does_not_stop_the_others(fake):
  fake.failing.add("USA")
  with pytest.raises(RuntimeError, match="Training failed for USA"):
    _run()
  assert "model/current.json" in fake.documents
  assert "model/usa/current.json" not in fake.documents
  assert "model/fr/current.json" in fake.documents


def test_a_current_model_from_another_region_is_refused(fake, small_inputs):
  fake.documents["model/usa/current.json"] = {"region": "UK_IRE", "inputs": []}
  with pytest.raises(RuntimeError, match="USA"):
    _run()
  assert "model/current.json" in fake.documents


def test_a_failing_blend_does_not_stop_the_models(fake):
  fake.failing.add("blend")
  with pytest.raises(RuntimeError, match="Training failed for blend"):
    _run()
  assert "model/current.json" in fake.documents
  assert "model/usa/current.json" in fake.documents
  assert fake.deleted == []


def test_backfill_trains_earlier_models_on_earlier_races_only(fake, tmp_path):
  _run()
  current = fake.documents["model/usa/current.json"]
  cutoffs = [date(2026, 12, 5), date(2026, 12, 12)]
  results = running.backfill_region(
    None, None, "bucket", "data_jockey", "s3://bucket/tmp/", "USA", cutoffs, str(tmp_path), publish=True,
  )
  assert list(results) == ["2026-12-06", "2026-12-13"]
  for cutoff, version in zip(cutoffs, results):
    model = fake.documents[f"model/usa/promoted/{version}.json"]
    assert model["region"] == "USA"
    assert model["trained_on"]["to"] == f"{cutoff}"
    assert f"model/usa/versions/{version}.md" in fake.documents
    assert (tmp_path / "usa" / f"{version}.json").exists()
  assert fake.documents["model/usa/current.json"] == current


def test_backfill_without_publish_writes_nothing_to_s3(fake, tmp_path):
  _run()
  before = dict(fake.documents)
  running.backfill_region(None, None, "bucket", "data_jockey", "s3://bucket/tmp/", "USA", [date(2026, 12, 5)], str(tmp_path))
  assert fake.documents == before
  assert (tmp_path / "usa" / "2026-12-06.json").exists()


def test_backfill_refuses_cutoffs_the_current_model_covers(fake, tmp_path):
  _run()
  current_to = date.fromisoformat(fake.documents["model/usa/current.json"]["trained_on"]["to"])
  with pytest.raises(ValueError, match="not before the current model"):
    running.backfill_region(None, None, "bucket", "data_jockey", "s3://bucket/tmp/", "USA", [current_to], str(tmp_path))


def test_a_catboost_winner_is_published_with_its_trees(fake):
  fake.interaction.add("USA")
  _run()
  usa = fake.documents["model/usa/current.json"]
  uk = fake.documents["model/current.json"]
  assert (usa["type"], uk["type"]) == ("catboost", "linear")
  # The trees sit in the region's models/ folder, where model_file points.
  assert usa["model_file"] == f"models/{usa['version']}.cbm"
  assert isinstance(fake.documents[f"model/usa/{usa['model_file']}"], bytes)
  assert fake.documents[f"model/usa/promoted/{usa['version']}.json"] == usa
  assert not any(key.startswith("model/models/") for key in fake.documents)


def test_a_dry_run_saves_the_trees_locally(fake, tmp_path):
  fake.interaction.add("USA")
  running.run(None, None, "bucket", "data_jockey", "s3://bucket/tmp/", local_dir=str(tmp_path))
  (usa_json,) = (tmp_path / "usa").glob("*.json")
  model = json.loads(usa_json.read_text())
  assert (tmp_path / "usa" / model["model_file"]).stat().st_size > 0
  assert not any(isinstance(value, bytes) for value in fake.documents.values())
