"""Unit tests for the extract step and the new-data sensor's decision.

No Kaggle account, GCS bucket or dbt profile is needed: Kaggle is replaced by
a fake API object, the GCS copy is switched off, and the sensor's decision is
tested as the plain function the sensor calls.
"""

import json
import sys
from pathlib import Path

import pytest
from dagster import SensorResult, SkipReason

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "ingestion"))
sys.path.insert(0, str(ROOT / "orchestration"))

import extract_olist  # noqa: E402
from load_olist import SOURCE_FILES  # noqa: E402
from sensor_logic import VERSION_TAG, new_data_decision  # noqa: E402


@pytest.fixture
def raw(tmp_path, monkeypatch):
    """A data/raw/ with all nine files, and no Kaggle or GCS settings."""
    directory = tmp_path / "raw"
    directory.mkdir()
    for name in SOURCE_FILES:
        (directory / name).write_text(f"id\n{name}\n")
    monkeypatch.setattr(extract_olist, "raw_dir", lambda: directory)
    monkeypatch.setattr(extract_olist, "_load_env", lambda: None)
    for var in ("KAGGLE_USERNAME", "KAGGLE_KEY", "GCP_PROJECT_ID", "GCS_RAW_BUCKET"):
        monkeypatch.delenv(var, raising=False)
    return directory


class FakeKaggle:
    def __init__(self, version=3, files=None):
        self.version = version
        self.files = files if files is not None else list(SOURCE_FILES)
        self.downloads = 0

    def dataset_status(self, dataset, format=None):
        assert dataset == extract_olist.KAGGLE_DATASET
        return json.dumps({"current_version_number": self.version})

    def dataset_download_files(self, dataset, path, unzip, quiet):
        self.downloads += 1
        for name in self.files:
            (Path(path) / name).write_text(f"id\nfrom-kaggle-{name}\n")


# --------------------------------------------------------------------------- #
# credentials
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize(
    "user,key,expected",
    [("alice", "abc", True), ("alice", "", False), ("", "abc", False), ("  ", "  ", False)],
)
def test_kaggle_credentials_need_both_values(raw, monkeypatch, user, key, expected):
    monkeypatch.setenv("KAGGLE_USERNAME", user)
    monkeypatch.setenv("KAGGLE_KEY", key)
    assert extract_olist.kaggle_credentials_present() is expected


# --------------------------------------------------------------------------- #
# local fallback
# --------------------------------------------------------------------------- #
def test_without_a_kaggle_key_the_local_csvs_are_used(raw, monkeypatch):
    monkeypatch.setattr(extract_olist, "_kaggle_api", lambda: pytest.fail("Kaggle was called"))
    result = extract_olist.extract(upload=False)
    assert result.source == "local"
    assert result.version.startswith("local-")
    assert set(result.files) == set(SOURCE_FILES)
    assert result.gcs_uri is None


def test_local_version_is_stable_and_changes_with_any_file(raw):
    first = extract_olist.current_version()
    assert extract_olist.current_version() == first
    (raw / "olist_sellers_dataset.csv").write_text("id\nchanged\n")
    assert extract_olist.current_version() != first


def test_local_fingerprint_ignores_dict_order():
    a = {"x.csv": "1", "y.csv": "2"}
    b = {"y.csv": "2", "x.csv": "1"}
    assert extract_olist.local_fingerprint(a) == extract_olist.local_fingerprint(b)


def test_missing_local_file_is_a_clear_error(raw):
    (raw / "olist_orders_dataset.csv").unlink()
    with pytest.raises(FileNotFoundError, match="olist_orders_dataset.csv"):
        extract_olist.current_version()


def test_gcs_copy_is_skipped_when_gcs_is_not_configured(raw):
    result = extract_olist.extract(upload=True)
    assert result.gcs_uri is None


# --------------------------------------------------------------------------- #
# Kaggle
# --------------------------------------------------------------------------- #
def test_with_a_kaggle_key_the_dataset_is_downloaded(raw, monkeypatch):
    monkeypatch.setenv("KAGGLE_USERNAME", "alice")
    monkeypatch.setenv("KAGGLE_KEY", "abc")
    fake = FakeKaggle(version=7)
    monkeypatch.setattr(extract_olist, "_kaggle_api", lambda: fake)

    assert extract_olist.current_version() == "kaggle-v7"
    result = extract_olist.extract(upload=False)
    assert (result.source, result.version, fake.downloads) == ("kaggle", "kaggle-v7", 1)
    assert (raw / "olist_orders_dataset.csv").read_text().startswith("id\nfrom-kaggle-")


def test_incomplete_kaggle_download_leaves_existing_files_alone(raw, monkeypatch):
    monkeypatch.setenv("KAGGLE_USERNAME", "alice")
    monkeypatch.setenv("KAGGLE_KEY", "abc")
    before = (raw / "olist_orders_dataset.csv").read_text()
    fake = FakeKaggle(files=["olist_orders_dataset.csv"])  # eight files missing
    monkeypatch.setattr(extract_olist, "_kaggle_api", lambda: fake)

    with pytest.raises(RuntimeError, match="missing"):
        extract_olist.extract(upload=False)
    assert (raw / "olist_orders_dataset.csv").read_text() == before
    assert not list(raw.parent.glob(".kaggle_dl_*"))  # temp dir cleaned up


# --------------------------------------------------------------------------- #
# sensor decision
# --------------------------------------------------------------------------- #
def test_first_tick_starts_a_run_keyed_by_version():
    result = new_data_decision(cursor=None, version="kaggle-v2")
    assert isinstance(result, SensorResult)
    assert result.cursor == "kaggle-v2"
    (request,) = result.run_requests
    assert request.run_key == "kaggle-v2"
    assert request.tags[VERSION_TAG] == "kaggle-v2"


def test_same_version_is_skipped_with_no_new_data():
    result = new_data_decision(cursor="kaggle-v2", version="kaggle-v2")
    assert isinstance(result, SkipReason)
    assert result.skip_message.startswith("no new data")


def test_new_version_after_an_old_cursor_starts_a_run():
    result = new_data_decision(cursor="kaggle-v2", version="kaggle-v3")
    assert isinstance(result, SensorResult)
    assert result.cursor == "kaggle-v3"
