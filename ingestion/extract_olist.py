"""Extract the Olist export: Kaggle, local CSVs, or the last copy in Cloud Storage.

This is the first step of the pipeline. It decides WHICH version of the source
the run is processing, puts the nine CSVs where the rest of the pipeline reads
them (LOCAL_RAW_DIR, default data/raw/), and keeps a dated copy in Cloud
Storage so every processed version can be traced back to its exact files.

Three modes, tried in this order:

    Kaggle   KAGGLE_API_TOKEN (the newer single token) is set, or the legacy
             pair KAGGLE_USERNAME and KAGGLE_KEY (in .env or the environment). The dataset's current Kaggle version number is the
             source version ("kaggle-v2"), and the files are downloaded fresh.
    Local    No Kaggle key. The CSVs already in data/raw/ are used as they are,
             and the source version is a fingerprint of their sha256 checksums
             ("local-1a2b3c4d5e6f") -- the same checksums the manifest records.
    GCS      No Kaggle key and data/raw/ is missing files, but GCP_PROJECT_ID
             and GCS_RAW_BUCKET are set. The nine CSVs are downloaded from the
             newest dated copy (gs://<bucket>/<GCS_EXTRACT_PREFIX>/<date>/),
             checked against the sha256 checksums in its _extract.json, and
             put in data/raw/. The version is the same "local-..." fingerprint
             those files give, so a teammate who starts with an empty data/raw/
             processes the same version as the machine that uploaded them, and
             the next tick (now reading the local files) skips.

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
    # local-CSV mode that never needs it.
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
            "Set KAGGLE_API_TOKEN in .env to download them, set "
            "GCP_PROJECT_ID and GCS_RAW_BUCKET to fetch the last copy from Cloud "
            "Storage, or copy the Kaggle export into data/raw/ (data/README.md)."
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


def latest_gcs_extract(bucket) -> tuple[str, dict[str, str]]:
    """The newest dated copy that has all nine files: (folder prefix, checksums).

    Reads only the small _extract.json records, never the CSVs, so the sensor
    can call it on every tick.
    """
    root = _extract_prefix()
    records = sorted(
        (b.name for b in bucket.list_blobs(prefix=f"{root}/")
         if b.name.endswith("/_extract.json")),
        reverse=True,  # folders are ISO dates, so newest first
    )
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


def current_version() -> str:
    """The version the next run would process. Used by the sensor."""
    if kaggle_credentials_present():
        return kaggle_version()
    directory = raw_dir()
    if not local_files_present(directory) and gcs_configured():
        _, checksums = latest_gcs_extract(_gcs_bucket())
        return local_fingerprint(checksums)
    return local_fingerprint(local_checksums(directory))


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


def upload_dated_copy(directory: Path, version: str, checksums: dict[str, str],
                      run_date: dt.date) -> Optional[str]:
    """Copy the files to gs://<bucket>/<GCS_EXTRACT_PREFIX>/<date>/.

    Returns the URI, or None when GCS is not configured (CI, a laptop with no
    .env). Files already there at the same size are skipped, so rerunning the
    same day costs nothing.
    """
    _load_env()
    project, bucket_name = os.getenv("GCP_PROJECT_ID"), os.getenv("GCS_RAW_BUCKET")
    if not (project and bucket_name):
        log.warning("GCP_PROJECT_ID / GCS_RAW_BUCKET not set: skipping the dated GCS copy")
        return None

    from google.cloud import storage

    prefix = f"{os.getenv('GCS_EXTRACT_PREFIX', 'olist/extract').strip('/')}/{run_date.isoformat()}"
    bucket = storage.Client(project=project).bucket(bucket_name)
    for name in sorted(SOURCE_FILES):
        path = directory / name
        blob_name = f"{prefix}/{name}"
        existing = bucket.get_blob(blob_name)
        if existing is not None and existing.size == path.stat().st_size:
            log.info("skip      %-45s already in gs://%s/%s", name, bucket_name, blob_name)
            continue
        bucket.blob(blob_name).upload_from_filename(
            path, content_type="text/csv", timeout=_UPLOAD_TIMEOUT, retry=_UPLOAD_RETRY
        )
        log.info("uploaded  %-45s -> gs://%s/%s", name, bucket_name, blob_name)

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
    return f"gs://{bucket_name}/{prefix}"


def extract(upload: bool = True, run_date: Optional[dt.date] = None) -> ExtractResult:
    directory = raw_dir()
    if kaggle_credentials_present():
        api = _kaggle_api()
        version = kaggle_version(api)
        log.info("Kaggle key found: downloading %s (%s)", KAGGLE_DATASET, version)
        download_from_kaggle(api, directory)
        checksums = local_checksums(directory)
        source = "kaggle"
    elif not local_files_present(directory) and gcs_configured():
        bucket = _gcs_bucket()
        prefix, recorded = latest_gcs_extract(bucket)
        log.info("No Kaggle key and data/raw/ is incomplete: downloading the CSVs "
                 "from gs://%s/%s", bucket.name, prefix)
        download_from_gcs(bucket, prefix, recorded, directory)
        checksums = local_checksums(directory)
        version = local_fingerprint(checksums)
        # The files came from a dated copy already, so do not make another.
        return ExtractResult(version, "gcs", directory, checksums,
                             f"gs://{bucket.name}/{prefix}")
    else:
        log.info("No Kaggle key: using the CSVs already in %s", directory)
        checksums = local_checksums(directory)
        version = local_fingerprint(checksums)
        source = "local"

    gcs_uri = None
    if upload:
        gcs_uri = upload_dated_copy(directory, version, checksums, run_date or dt.date.today())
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
