"""Unit tests for the extract step and the new-data sensor's decision.

No Kaggle account, GCS bucket or dbt profile is needed: Kaggle and Cloud
Storage are replaced by fake objects, and the sensor's decision is tested as
the plain function the sensor calls.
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
    for var in ("KAGGLE_API_TOKEN", "KAGGLE_USERNAME", "KAGGLE_KEY",
                "GCP_PROJECT_ID", "GCS_RAW_BUCKET", "SOURCE_MODE"):
        monkeypatch.delenv(var, raising=False)
    return directory


@pytest.fixture
def local(raw, monkeypatch):
    """SOURCE_MODE=local: the explicit opt-in to the CSVs already in data/raw/."""
    monkeypatch.setenv("SOURCE_MODE", "local")
    return raw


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


@pytest.mark.parametrize("token,expected", [("KGAT_abc123", True), ("", False), ("   ", False)])
def test_kaggle_api_token_alone_is_enough(raw, monkeypatch, token, expected):
    monkeypatch.setenv("KAGGLE_API_TOKEN", token)
    assert extract_olist.kaggle_credentials_present() is expected


def test_with_a_kaggle_api_token_the_dataset_is_downloaded(raw, monkeypatch):
    monkeypatch.setenv("KAGGLE_API_TOKEN", "KGAT_abc123")
    fake = FakeKaggle(version=2)
    monkeypatch.setattr(extract_olist, "_kaggle_api", lambda: fake)
    result = extract_olist.extract(upload=False)
    assert (result.source, result.version, fake.downloads) == ("kaggle", "kaggle-v2", 1)


# --------------------------------------------------------------------------- #
# local mode (explicit opt-in only)
# --------------------------------------------------------------------------- #
def test_without_a_kaggle_key_the_default_fails_loudly(raw):
    """CSVs sit in data/raw/, but there is no Kaggle key and no opt-in."""
    with pytest.raises(RuntimeError, match="No Kaggle key.*SOURCE_MODE=gcs.*SOURCE_MODE=local"):
        extract_olist.current_version()  # what the sensor calls
    with pytest.raises(RuntimeError, match="No Kaggle key"):
        extract_olist.extract(upload=False)


def test_a_configured_bucket_is_not_an_automatic_fallback(raw, monkeypatch):
    monkeypatch.setenv("GCP_PROJECT_ID", "proj")
    monkeypatch.setenv("GCS_RAW_BUCKET", "bucket")
    monkeypatch.setattr(extract_olist, "_gcs_bucket", lambda: pytest.fail("GCS was read"))
    with pytest.raises(RuntimeError, match="No Kaggle key"):
        extract_olist.current_version()
    with pytest.raises(RuntimeError, match="No Kaggle key"):
        extract_olist.extract(upload=False)


def test_an_unknown_source_mode_is_an_error(raw, monkeypatch):
    monkeypatch.setenv("SOURCE_MODE", "csv")
    with pytest.raises(ValueError, match="SOURCE_MODE"):
        extract_olist.current_version()


def test_local_mode_uses_the_csvs_and_never_calls_kaggle(local, monkeypatch):
    monkeypatch.setattr(extract_olist, "_kaggle_api", lambda: pytest.fail("Kaggle was called"))
    result = extract_olist.extract(upload=False)
    assert result.source == "local"
    assert result.version.startswith("local-")
    assert set(result.files) == set(SOURCE_FILES)
    assert result.gcs_uri is None


def test_local_version_is_stable_and_changes_with_any_file(local):
    first = extract_olist.current_version()
    assert extract_olist.current_version() == first
    (local / "olist_sellers_dataset.csv").write_text("id\nchanged\n")
    assert extract_olist.current_version() != first


def test_local_fingerprint_ignores_dict_order():
    a = {"x.csv": "1", "y.csv": "2"}
    b = {"y.csv": "2", "x.csv": "1"}
    assert extract_olist.local_fingerprint(a) == extract_olist.local_fingerprint(b)


def test_missing_local_file_is_a_clear_error(local):
    (local / "olist_orders_dataset.csv").unlink()
    with pytest.raises(FileNotFoundError, match="olist_orders_dataset.csv"):
        extract_olist.current_version()


def test_gcs_copy_is_skipped_when_gcs_is_not_configured(local):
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


def test_downloads_only_write_inside_the_raw_dir(raw, monkeypatch):
    """In the container only data/raw/ is writable, not its parent."""
    monkeypatch.setenv("KAGGLE_API_TOKEN", "KGAT_abc123")
    monkeypatch.setattr(extract_olist, "_kaggle_api", lambda: FakeKaggle())
    raw.parent.chmod(0o555)
    try:
        assert extract_olist.extract(upload=False).source == "kaggle"
    finally:
        raw.parent.chmod(0o755)


def test_incomplete_kaggle_download_leaves_existing_files_alone(raw, monkeypatch):
    monkeypatch.setenv("KAGGLE_USERNAME", "alice")
    monkeypatch.setenv("KAGGLE_KEY", "abc")
    before = (raw / "olist_orders_dataset.csv").read_text()
    fake = FakeKaggle(files=["olist_orders_dataset.csv"])  # eight files missing
    monkeypatch.setattr(extract_olist, "_kaggle_api", lambda: fake)

    with pytest.raises(RuntimeError, match="missing"):
        extract_olist.extract(upload=False)
    assert (raw / "olist_orders_dataset.csv").read_text() == before
    assert not list(raw.glob(".kaggle_dl_*"))  # temp dir cleaned up


# --------------------------------------------------------------------------- #
# SOURCE_MODE=gcs: replay a versioned copy
# --------------------------------------------------------------------------- #
class FakeBlob:
    def __init__(self, bucket, name):
        self.bucket, self.name = bucket, name
        self.metadata = None

    @property
    def time_created(self):
        return self.bucket.created[self.name]

    def exists(self):
        return self.name in self.bucket.objects

    def download_as_text(self):
        return self.bucket.objects[self.name].decode()

    def download_to_filename(self, filename, timeout=None, retry=None):
        self.bucket.downloads += 1
        Path(filename).write_bytes(self.bucket.objects[self.name])

    def upload_from_filename(self, filename, content_type=None, timeout=None, retry=None):
        self.bucket.uploads += 1
        self.bucket.put(self.name, Path(filename).read_bytes(), self.metadata)

    def upload_from_string(self, data, content_type=None):
        self.bucket.put(self.name, data.encode())


class FakeBucket:
    name = "test-bucket"

    def __init__(self):
        self.objects, self.meta, self.created = {}, {}, {}
        self.downloads = self.uploads = 0
        self._clock = 0

    def put(self, name, data, metadata=None):
        self._clock += 1
        self.objects[name], self.meta[name], self.created[name] = data, metadata, self._clock

    def add_copy(self, folder, contents, files=None):
        """A dated copy as upload_dated_copy() writes it, under olist/extract/<folder>."""
        import hashlib

        prefix = f"olist/extract/{folder}"
        checksums = {}
        for name, text in contents.items():
            checksums[name] = hashlib.sha256(text.encode()).hexdigest()
            self.put(f"{prefix}/{name}", text.encode(), {"sha256": checksums[name]})
        record = {"files": files if files is not None else checksums}
        self.put(f"{prefix}/_extract.json", json.dumps(record).encode())

    def list_blobs(self, prefix):
        return [FakeBlob(self, n) for n in self.objects if n.startswith(prefix)]

    def blob(self, name):
        return FakeBlob(self, name)

    def get_blob(self, name):
        if name not in self.objects:
            return None
        blob = FakeBlob(self, name)
        blob.metadata = self.meta[name]
        return blob


@pytest.fixture
def gcs(raw, monkeypatch):
    """SOURCE_MODE=gcs, data/raw/ empty, a fake bucket with two dated copies."""
    monkeypatch.setenv("SOURCE_MODE", "gcs")
    for f in raw.iterdir():
        f.unlink()
    monkeypatch.setenv("GCP_PROJECT_ID", "proj")
    monkeypatch.setenv("GCS_RAW_BUCKET", FakeBucket.name)
    monkeypatch.delenv("GCS_EXTRACT_PREFIX", raising=False)
    bucket = FakeBucket()
    bucket.add_copy("2026-12-01", {n: f"id\nold-{n}\n" for n in SOURCE_FILES})  # old layout
    bucket.add_copy("2026-12-17/kaggle-v2", {n: f"id\nnew-{n}\n" for n in SOURCE_FILES})
    monkeypatch.setattr(extract_olist, "_gcs_bucket", lambda: bucket)
    return bucket


def test_empty_raw_dir_is_filled_from_the_newest_gcs_copy(raw, gcs):
    result = extract_olist.extract(upload=True)
    assert result.source == "gcs"
    assert result.gcs_uri == "gs://test-bucket/olist/extract/2026-12-17/kaggle-v2"
    assert (raw / "olist_orders_dataset.csv").read_text() == "id\nnew-olist_orders_dataset.csv\n"
    assert gcs.downloads == len(SOURCE_FILES)


def test_gcs_version_matches_the_local_version_after_download(raw, gcs):
    before = extract_olist.current_version()  # from _extract.json only
    assert gcs.downloads == 0
    result = extract_olist.extract(upload=False)
    assert result.version == before
    assert extract_olist.current_version() == before  # next tick: local files, same version


def test_gcs_mode_needs_a_bucket(raw, monkeypatch):
    monkeypatch.setenv("SOURCE_MODE", "gcs")
    with pytest.raises(RuntimeError, match="GCS_RAW_BUCKET"):
        extract_olist.current_version()


def test_gcs_mode_can_replay_a_named_copy(raw, gcs, monkeypatch):
    monkeypatch.setenv("GCS_SOURCE_COPY", "2026-12-01")  # the older one, not the newest
    result = extract_olist.extract(upload=False)
    assert result.gcs_uri == "gs://test-bucket/olist/extract/2026-12-01"
    assert (raw / "olist_orders_dataset.csv").read_text() == "id\nold-olist_orders_dataset.csv\n"


def test_a_named_copy_that_does_not_exist_is_a_clear_error(raw, gcs, monkeypatch):
    monkeypatch.setenv("GCS_SOURCE_COPY", "2026-01-01/kaggle-v9")
    with pytest.raises(FileNotFoundError, match="GCS_SOURCE_COPY"):
        extract_olist.current_version()


def test_local_mode_ignores_the_gcs_copy(raw, gcs, monkeypatch):
    monkeypatch.setenv("SOURCE_MODE", "local")
    for name in SOURCE_FILES:
        (raw / name).write_text(f"id\nlocal-{name}\n")
    result = extract_olist.extract(upload=False)
    assert (result.source, gcs.downloads) == ("local", 0)


def test_gcs_mode_replaces_stray_local_csvs_with_the_copy(raw, gcs):
    for name in SOURCE_FILES:
        (raw / name).write_text(f"id\nstray-{name}\n")
    result = extract_olist.extract(upload=False)
    assert result.source == "gcs"
    assert (raw / "olist_orders_dataset.csv").read_text() == "id\nnew-olist_orders_dataset.csv\n"


def test_files_that_already_match_the_gcs_copy_are_not_downloaded_again(raw, gcs):
    extract_olist.extract(upload=False)
    gcs.downloads = 0
    assert extract_olist.extract(upload=False).source == "gcs"
    assert gcs.downloads == 0


def test_a_gcs_replay_is_logged_as_a_warning(raw, gcs, caplog):
    with caplog.at_level("WARNING", logger="extract_olist"):
        extract_olist.extract(upload=False)
    assert "SOURCE_MODE=gcs" in caplog.text


def test_gcs_file_with_a_wrong_checksum_is_rejected(raw, gcs):
    gcs.objects["olist/extract/2026-12-17/kaggle-v2/olist_orders_dataset.csv"] = b"tampered"
    with pytest.raises(RuntimeError, match="does not match"):
        extract_olist.extract(upload=False)
    assert not list(raw.iterdir())  # nothing half-written, temp dir gone too


def test_incomplete_dated_copy_is_skipped(raw, gcs):
    gcs.add_copy("2026-12-18/kaggle-v3", {}, files={"olist_orders_dataset.csv": "abc"})
    assert extract_olist.extract(upload=False).gcs_uri.endswith("2026-12-17/kaggle-v2")


def test_newest_copy_is_chosen_by_creation_time_not_folder_name(raw, gcs):
    # Same day, two versions: "kaggle-v10" sorts before "kaggle-v9" by name,
    # but it was written later, so it is the newest.
    gcs.add_copy("2026-12-18/kaggle-v9", {n: f"id\nv9-{n}\n" for n in SOURCE_FILES})
    gcs.add_copy("2026-12-18/kaggle-v10", {n: f"id\nv10-{n}\n" for n in SOURCE_FILES})
    assert extract_olist.extract(upload=False).gcs_uri.endswith("2026-12-18/kaggle-v10")


# --------------------------------------------------------------------------- #
# dated copy: one folder per version per day, sha256-based skipping
# --------------------------------------------------------------------------- #
import datetime as dt  # noqa: E402

DAY = dt.date(2026, 12, 18)


def test_dated_copy_is_keyed_by_date_and_version(raw):
    bucket = FakeBucket()
    sums = extract_olist.local_checksums(raw)
    uri = extract_olist.upload_dated_copy(raw, "kaggle-v3", sums, DAY, bucket=bucket)
    assert uri == "gs://test-bucket/olist/extract/2026-12-18/kaggle-v3"
    assert "olist/extract/2026-12-18/kaggle-v3/olist_orders_dataset.csv" in bucket.objects
    record = json.loads(bucket.objects["olist/extract/2026-12-18/kaggle-v3/_extract.json"])
    assert record["version"] == "kaggle-v3" and record["files"] == sums


def test_two_versions_on_one_day_get_separate_folders(raw):
    bucket = FakeBucket()
    sums = extract_olist.local_checksums(raw)
    extract_olist.upload_dated_copy(raw, "kaggle-v3", sums, DAY, bucket=bucket)
    (raw / "olist_sellers_dataset.csv").write_text("id\nchanged\n")
    sums2 = extract_olist.local_checksums(raw)
    extract_olist.upload_dated_copy(raw, "kaggle-v4", sums2, DAY, bucket=bucket)
    v3 = bucket.objects["olist/extract/2026-12-18/kaggle-v3/olist_sellers_dataset.csv"]
    v4 = bucket.objects["olist/extract/2026-12-18/kaggle-v4/olist_sellers_dataset.csv"]
    assert v3 != v4  # the earlier version is not overwritten


def test_rerun_skips_files_with_the_same_sha256(raw):
    bucket = FakeBucket()
    sums = extract_olist.local_checksums(raw)
    extract_olist.upload_dated_copy(raw, "v", sums, DAY, bucket=bucket)
    first = bucket.uploads
    extract_olist.upload_dated_copy(raw, "v", sums, DAY, bucket=bucket)
    assert (first, bucket.uploads) == (len(SOURCE_FILES), len(SOURCE_FILES))


def test_same_size_but_different_content_is_uploaded_again(raw):
    bucket = FakeBucket()
    name = "olist_sellers_dataset.csv"
    (raw / name).write_text("id\naaaa\n")
    extract_olist.upload_dated_copy(raw, "v", extract_olist.local_checksums(raw), DAY, bucket=bucket)
    (raw / name).write_text("id\nbbbb\n")  # same size, different bytes
    extract_olist.upload_dated_copy(raw, "v", extract_olist.local_checksums(raw), DAY, bucket=bucket)
    assert bucket.objects[f"olist/extract/2026-12-18/v/{name}"] == b"id\nbbbb\n"


def test_extract_records_the_copy_in_data_raw(local, monkeypatch):
    raw = local
    bucket = FakeBucket()
    monkeypatch.setattr(extract_olist, "gcs_configured", lambda: True)
    monkeypatch.setattr(extract_olist, "_gcs_bucket", lambda: bucket)
    result = extract_olist.extract(upload=True, run_date=DAY)
    record = extract_olist.read_local_record(raw)
    assert record["gcs_uri"] == result.gcs_uri
    assert record["version"] == result.version and record["files"] == result.files


def test_no_dated_copy_is_a_clear_error(raw, gcs):
    gcs.objects.clear()
    with pytest.raises(FileNotFoundError, match="No complete dated copy"):
        extract_olist.current_version()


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


# --------------------------------------------------------------------------- #
# load step: BigQuery loads from the dated copy, never a second upload
# --------------------------------------------------------------------------- #
import load_olist  # noqa: E402


def _cfg(raw):
    return load_olist.Config(
        project_id="proj", location="US", bucket=FakeBucket.name, dataset_raw="olist_raw",
        local_raw_dir=raw, snapshot_date="", source_url="", licence="")


def _manifest(raw):
    sums = extract_olist.local_checksums(raw)
    return {"files": [{"file": f, "sha256": s} for f, s in sums.items()]}


def test_load_uses_the_recorded_copy_when_checksums_match(raw, monkeypatch):
    sums = extract_olist.local_checksums(raw)
    extract_olist.write_local_record(raw, "kaggle-v2", sums,
                                     "gs://test-bucket/olist/extract/2026-12-18/kaggle-v2")
    monkeypatch.setattr(load_olist.storage, "Client", lambda **kw: pytest.fail("uploaded"))
    prefix = load_olist.resolve_dated_copy(_cfg(raw), _manifest(raw))
    assert prefix == "olist/extract/2026-12-18/kaggle-v2"


def test_load_makes_a_copy_when_the_local_files_changed(raw, monkeypatch):
    sums = extract_olist.local_checksums(raw)
    extract_olist.write_local_record(raw, "kaggle-v2", sums,
                                     "gs://test-bucket/olist/extract/2026-12-18/kaggle-v2")
    (raw / "olist_sellers_dataset.csv").write_text("id\nedited-by-hand\n")
    bucket = FakeBucket()
    monkeypatch.setattr(load_olist.storage, "Client",
                        lambda **kw: type("C", (), {"bucket": lambda self, n: bucket})())
    prefix = load_olist.resolve_dated_copy(_cfg(raw), _manifest(raw))
    assert prefix.startswith("olist/extract/") and "/local-" in prefix
    assert bucket.uploads == len(SOURCE_FILES)
    assert extract_olist.read_local_record(raw)["gcs_uri"].endswith(prefix)


def test_skip_upload_refuses_when_no_copy_matches(raw):
    with pytest.raises(SystemExit, match="no dated copy"):
        load_olist.resolve_dated_copy(_cfg(raw), _manifest(raw), allow_upload=False)


def test_a_copy_in_another_bucket_is_not_used(raw, monkeypatch):
    sums = extract_olist.local_checksums(raw)
    extract_olist.write_local_record(raw, "v", sums, "gs://other-bucket/olist/extract/x/v")
    with pytest.raises(SystemExit):
        load_olist.resolve_dated_copy(_cfg(raw), _manifest(raw), allow_upload=False)
