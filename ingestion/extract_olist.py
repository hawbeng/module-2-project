"""Extract the Olist export: Kaggle by default; a Cloud Storage replay or local CSVs by opt-in.

This is the first step of the pipeline. It decides WHICH version of the source
the run is processing, puts the nine CSVs where the rest of the pipeline reads
them (LOCAL_RAW_DIR, default data/raw/), and keeps a versioned copy in Cloud
Storage so every processed version can be traced back to its exact files.
That dated copy (gs://<bucket>/<GCS_EXTRACT_PREFIX>/<date>/<version>/) is the
only copy: BigQuery loads from it directly, and data/raw/_extract.json records
where it is.

Source modes (SOURCE_MODE in .env; unset means "auto"):

    auto     The default, and the production path: the Kaggle API. A Kaggle
             key (KAGGLE_API_TOKEN, or the legacy pair KAGGLE_USERNAME and
             KAGGLE_KEY) is required, because the sensor finds new data by
             asking Kaggle for the dataset's current version number
             ("kaggle-v2"). The files are downloaded fresh and a versioned
             copy is made in Cloud Storage. With no key this fails loudly with
             a config error: there is no silent skip and no fallback.
    gcs      SOURCE_MODE=gcs, set on purpose: replay a versioned copy already
             in Cloud Storage, for a rebuild or a fresh environment. It is the
             newest complete copy, or the one named in GCS_SOURCE_COPY
             (<date>/<version>, e.g. 2026-12-17/kaggle-v2). The nine CSVs are
             checked against the sha256 checksums in its _extract.json and put
             in data/raw/ (skipped when they are already there); no new copy is
             made. The version is a "local-..." fingerprint of those checksums,
             so the sensor starts one run for it and then skips.
    local    SOURCE_MODE=local, set on purpose: use the CSVs already in
             data/raw/ as they are. For offline development and test fixtures,
             not for production. The version is a fingerprint of their sha256
             checksums ("local-1a2b3c4d5e6f"), the same checksums the manifest
             records.

The Dagster sensor calls current_version() to decide whether there is anything
new to run; the extract asset calls extract() to fetch it.

Usage
-----
    python ingestion/extract_olist.py              # extract + dated GCS copy
    python ingestion/extract_olist.py --no-upload  # extract only, no cloud
    python ingestion/extract_olist.py --version    # print the source version
"""

from __future__ import annotations

import argparse
import dataclasses
import datetime as dt
import hashlib
import json
import logging
import os
import shutil
import sys
import tempfile
from pathlib import Path
from typing import Optional

from dotenv import load_dotenv

sys.path.insert(0, str(Path(__file__).resolve().parent))

from load_olist import (  # noqa: E402
    SOURCE_FILES,
    _UPLOAD_RETRY,
    _UPLOAD_TIMEOUT,
    sha256_of,
)

REPO_ROOT = Path(__file__).resolve().parents[1]
KAGGLE_DATASET = "olistbr/brazilian-ecommerce"

log = logging.getLogger("extract_olist")


@dataclasses.dataclass(frozen=True)
class ExtractResult:
    version: str
    source: str  # "kaggle", "local" or "gcs"
    raw_dir: Path
    files: dict[str, str]  # file name -> sha256
    gcs_uri: Optional[str]  # dated copy, or None when the upload was skipped


# --------------------------------------------------------------------------- #
# configuration
# --------------------------------------------------------------------------- #
def _load_env() -> None:
    # override=False: a value already exported in the shell wins over .env.
    load_dotenv(REPO_ROOT / ".env", override=False)


def raw_dir() -> Path:
    _load_env()
    return REPO_ROOT / os.getenv("LOCAL_RAW_DIR", "data/raw")


def source_mode() -> str:
    """"auto" (Kaggle, the default), "gcs" (replay a copy) or "local" (dev only)."""
    _load_env()
    mode = os.getenv("SOURCE_MODE", "").strip().lower() or "auto"
    if mode not in ("auto", "gcs", "local"):
        raise ValueError(f"SOURCE_MODE={mode!r} is not valid: use 'auto' (the default), 'gcs' or 'local'.")
    return mode


def kaggle_credentials_present() -> bool:
    """True when a Kaggle API token is set, or BOTH legacy variables are.

    The kaggle library reads either from the environment itself: it tries
    KAGGLE_API_TOKEN first, then KAGGLE_USERNAME + KAGGLE_KEY.
    """
    _load_env()
    if os.getenv("KAGGLE_API_TOKEN", "").strip():
        return True
    return all(os.getenv(k, "").strip() for k in ("KAGGLE_USERNAME", "KAGGLE_KEY"))


def _kaggle_api():
    # Imported lazily: `import kaggle` authenticates at import time and prints
    # a page of login help when no credentials exist, which is noise in the
    # SOURCE_MODE=local, which never needs it.
    from kaggle.api.kaggle_api_extended import KaggleApi

    api = KaggleApi()
    api.authenticate()
    return api


# --------------------------------------------------------------------------- #
# source version
# --------------------------------------------------------------------------- #
def kaggle_version(api=None) -> str:
    api = api or _kaggle_api()
    payload = json.loads(
        api.dataset_status(KAGGLE_DATASET, format="json(current_version_number)")
    )
    return f"kaggle-v{payload['current_version_number']}"


def local_checksums(directory: Path) -> dict[str, str]:
    """sha256 of each of the nine source files, as the manifest computes it."""
    missing = [f for f in SOURCE_FILES if not (directory / f).exists()]
    if missing:
        raise FileNotFoundError(
            f"Missing source file(s) in {directory}: {', '.join(sorted(missing))}. "
            "SOURCE_MODE=local needs all nine CSVs in data/raw/ (data/README.md); "
            "otherwise unset SOURCE_MODE and set KAGGLE_API_TOKEN in .env."
        )
    return {f: sha256_of(directory / f) for f in sorted(SOURCE_FILES)}


def local_fingerprint(checksums: dict[str, str]) -> str:
    """One stable id for a set of file checksums. Order-independent."""
    digest = hashlib.sha256()
    for name in sorted(checksums):
        digest.update(f"{name}:{checksums[name]}\n".encode())
    return f"local-{digest.hexdigest()[:12]}"


def local_files_present(directory: Path) -> bool:
    return all((directory / f).exists() for f in SOURCE_FILES)


def gcs_configured() -> bool:
    _load_env()
    return bool(os.getenv("GCP_PROJECT_ID") and os.getenv("GCS_RAW_BUCKET"))


def _gcs_bucket():
    from google.cloud import storage

    _load_env()
    return storage.Client(project=os.environ["GCP_PROJECT_ID"]).bucket(
        os.environ["GCS_RAW_BUCKET"]
    )


def _extract_prefix() -> str:
    _load_env()
    return os.getenv("GCS_EXTRACT_PREFIX", "olist/extract").strip("/")


def named_gcs_copy() -> str:
    """GCS_SOURCE_COPY: a specific <date>/<version> to replay, or "" for the newest."""
    _load_env()
    return os.getenv("GCS_SOURCE_COPY", "").strip().strip("/")


def latest_gcs_extract(bucket) -> tuple[str, dict[str, str]]:
    """The copy to replay: GCS_SOURCE_COPY if set, else the newest complete one.

    Returns (folder prefix, checksums). Reads only the small _extract.json
    records, never the CSVs, so the sensor can call it on every tick.
    """
    root = _extract_prefix()
    named = named_gcs_copy()
    if named:
        record = f"{root}/{named}/_extract.json"
        blob = bucket.blob(record)
        if not blob.exists():
            raise FileNotFoundError(f"GCS_SOURCE_COPY={named}: no gs://{bucket.name}/{record}")
        files = json.loads(blob.download_as_text()).get("files", {})
        if not set(SOURCE_FILES) <= set(files):
            raise FileNotFoundError(f"gs://{bucket.name}/{root}/{named} does not list all nine files.")
        return f"{root}/{named}", {f: files[f] for f in sorted(SOURCE_FILES)}
    # Newest first by creation time: folder names sort by date, but not by
    # version within a day, and older copies have no version folder.
    records = [
        b.name for b in sorted(
            (b for b in bucket.list_blobs(prefix=f"{root}/")
             if b.name.endswith("/_extract.json")),
            key=lambda b: (b.time_created, b.name),
            reverse=True,
        )
    ]
    for name in records:
        files = json.loads(bucket.blob(name).download_as_text()).get("files", {})
        if set(SOURCE_FILES) <= set(files):
            return name.rsplit("/", 1)[0], {f: files[f] for f in sorted(SOURCE_FILES)}
    raise FileNotFoundError(
        f"No complete dated copy (an _extract.json listing all nine files) under "
        f"gs://{bucket.name}/{root}/. Run the pipeline once on a machine that has "
        "the CSVs, or copy the Kaggle export into data/raw/."
    )


def download_from_gcs(bucket, prefix: str, checksums: dict[str, str], target: Path) -> None:
    """Download into a temp dir, verify every sha256, then swap the files into place.

    A partial or corrupted download never overwrites files in data/raw/.
    """
    target.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=target, prefix=".gcs_dl_") as tmp:
        tmp_path = Path(tmp)
        for name in sorted(SOURCE_FILES):
            bucket.blob(f"{prefix}/{name}").download_to_filename(
                str(tmp_path / name), timeout=_UPLOAD_TIMEOUT, retry=_UPLOAD_RETRY
            )
            actual = sha256_of(tmp_path / name)
            if actual != checksums[name]:
                raise RuntimeError(
                    f"gs://{bucket.name}/{prefix}/{name} does not match its recorded "
                    f"sha256 ({actual[:12]} != {checksums[name][:12]}); not using it."
                )
            log.info("downloaded %-45s from gs://%s/%s", name, bucket.name, prefix)
        for name in SOURCE_FILES:
            os.replace(tmp_path / name, target / name)


def no_source_error() -> RuntimeError:
    return RuntimeError(
        "No Kaggle key. The sensor finds new data by asking Kaggle for the dataset's "
        "current version, so set KAGGLE_API_TOKEN (or KAGGLE_USERNAME and KAGGLE_KEY) in "
        ".env. To rebuild from a copy already in Cloud Storage, set SOURCE_MODE=gcs; for "
        "offline development only, put the CSVs in data/raw/ and set SOURCE_MODE=local."
    )


def _require_gcs() -> None:
    if not gcs_configured():
        raise RuntimeError("SOURCE_MODE=gcs needs GCP_PROJECT_ID and GCS_RAW_BUCKET in .env.")


def current_version() -> str:
    """The version the next run would process. Used by the sensor."""
    mode = source_mode()
    if mode == "local":
        return local_fingerprint(local_checksums(raw_dir()))
    if mode == "gcs":
        _require_gcs()
        _, checksums = latest_gcs_extract(_gcs_bucket())
        return local_fingerprint(checksums)
    if kaggle_credentials_present():
        return kaggle_version()
    raise no_source_error()


# --------------------------------------------------------------------------- #
# extract
# --------------------------------------------------------------------------- #
def download_from_kaggle(api, target: Path) -> None:
    """Download and unzip into a temp dir, then swap the nine files into place.

    The temp dir sits inside the target so os.replace() is a same-filesystem
    rename: a half-finished download never overwrites good CSVs. (Inside, not
    next to it: in the container only data/raw/ is writable by the pipeline.)
    """
    target.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=target, prefix=".kaggle_dl_") as tmp:
        api.dataset_download_files(KAGGLE_DATASET, path=tmp, unzip=True, quiet=True)
        tmp_path = Path(tmp)
        missing = [f for f in SOURCE_FILES if not (tmp_path / f).exists()]
        if missing:
            raise RuntimeError(
                f"Kaggle download of {KAGGLE_DATASET} is missing: {', '.join(sorted(missing))}"
            )
        for name in SOURCE_FILES:
            os.replace(tmp_path / name, target / name)


def dated_copy_prefix(version: str, run_date: dt.date) -> str:
    """<GCS_EXTRACT_PREFIX>/<date>/<version>: one folder per version per day.

    Keyed by version as well as date, so two versions on the same day (a
    source that changes more than daily) never share a folder.
    """
    return f"{_extract_prefix()}/{run_date.isoformat()}/{version}"


def upload_dated_copy(directory: Path, version: str, checksums: dict[str, str],
                      run_date: dt.date, bucket=None) -> Optional[str]:
    """Copy the files to gs://<bucket>/<GCS_EXTRACT_PREFIX>/<date>/<version>/.

    This dated copy is the ONLY copy in Cloud Storage: BigQuery loads from it
    directly (ingestion/load_olist.py). Returns the URI, or None when GCS is
    not configured (CI, a laptop with no .env). A file is skipped only when
    the object already there carries the same sha256, so rerunning costs
    nothing and a changed file of the same size is still uploaded.
    """
    if bucket is None:
        if not gcs_configured():
            log.warning("GCP_PROJECT_ID / GCS_RAW_BUCKET not set: skipping the dated GCS copy")
            return None
        bucket = _gcs_bucket()

    prefix = dated_copy_prefix(version, run_date)
    for name in sorted(SOURCE_FILES):
        blob_name = f"{prefix}/{name}"
        existing = bucket.get_blob(blob_name)
        if existing is not None and (existing.metadata or {}).get("sha256") == checksums[name]:
            log.info("skip      %-45s already in gs://%s/%s", name, bucket.name, blob_name)
            continue
        blob = bucket.blob(blob_name)
        blob.metadata = {"sha256": checksums[name]}
        blob.upload_from_filename(
            str(directory / name), content_type="text/csv",
            timeout=_UPLOAD_TIMEOUT, retry=_UPLOAD_RETRY,
        )
        log.info("uploaded  %-45s -> gs://%s/%s", name, bucket.name, blob_name)

    # A small record next to the files says which version they are, so the
    # dated folder is self-describing without the Dagster run log.
    bucket.blob(f"{prefix}/_extract.json").upload_from_string(
        json.dumps(
            {
                "version": version,
                "extracted_at": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"),
                "files": checksums,
            },
            indent=2,
        ),
        content_type="application/json",
    )
    return f"gs://{bucket.name}/{prefix}"


# --------------------------------------------------------------------------- #
# local record: which version is in data/raw/, and where its GCS copy is
# --------------------------------------------------------------------------- #
LOCAL_RECORD = "_extract.json"


def write_local_record(directory: Path, version: str, checksums: dict[str, str],
                       gcs_uri: Optional[str]) -> None:
    """Note in data/raw/ which version the files are and where their dated copy is.

    The load step reads this to load BigQuery straight from that copy instead
    of uploading the files a second time.
    """
    (directory / LOCAL_RECORD).write_text(json.dumps(
        {"version": version, "gcs_uri": gcs_uri, "files": checksums}, indent=2) + "\n")


def read_local_record(directory: Path) -> Optional[dict]:
    path = directory / LOCAL_RECORD
    return json.loads(path.read_text()) if path.exists() else None


def extract(upload: bool = True, run_date: Optional[dt.date] = None) -> ExtractResult:
    directory = raw_dir()
    mode = source_mode()
    if mode == "gcs":
        _require_gcs()
        bucket = _gcs_bucket()
        prefix, recorded = latest_gcs_extract(bucket)
        gcs_uri = f"gs://{bucket.name}/{prefix}"
        log.warning("SOURCE_MODE=gcs: replaying the versioned copy %s", gcs_uri)
        if not (local_files_present(directory) and local_checksums(directory) == recorded):
            download_from_gcs(bucket, prefix, recorded, directory)
        checksums = local_checksums(directory)
        version = local_fingerprint(checksums)
        # The files came from a versioned copy already, so do not make another:
        # the load step loads from that one.
        write_local_record(directory, version, checksums, gcs_uri)
        return ExtractResult(version, "gcs", directory, checksums, gcs_uri)
    if mode == "auto" and not kaggle_credentials_present():
        raise no_source_error()

    if mode == "local":
        log.info("SOURCE_MODE=local: using the CSVs already in %s", directory)
        checksums = local_checksums(directory)
        version = local_fingerprint(checksums)
        source = "local"
    else:
        api = _kaggle_api()
        version = kaggle_version(api)
        log.info("Kaggle key found: downloading %s (%s)", KAGGLE_DATASET, version)
        download_from_kaggle(api, directory)
        checksums = local_checksums(directory)
        source = "kaggle"

    gcs_uri = None
    if upload:
        gcs_uri = upload_dated_copy(directory, version, checksums, run_date or dt.date.today())
    write_local_record(directory, version, checksums, gcs_uri)
    return ExtractResult(version, source, directory, checksums, gcs_uri)


# --------------------------------------------------------------------------- #
def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--no-upload", action="store_true", help="skip the dated GCS copy")
    parser.add_argument("--version", action="store_true",
                        help="print the current source version and exit")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s  %(levelname)-7s %(message)s",
                        datefmt="%H:%M:%S")
    if args.version:
        print(current_version())
        return 0
    result = extract(upload=not args.no_upload)
    log.info("extract complete: %s (%s) -> %s", result.version, result.source,
             result.gcs_uri or "no GCS copy")
    return 0


if __name__ == "__main__":
    sys.exit(main())
