"""The new-data sensor's decision, kept apart from definitions.py.

definitions.py parses the dbt project at import time, which needs a dbt
profile and is too heavy for a unit test. This function has no such
dependency, so tests/test_extract.py can check the decision directly.
"""

from typing import Optional, Union

from dagster import RunRequest, SensorResult, SkipReason

VERSION_TAG = "olist/source_version"


def new_data_decision(cursor: Optional[str], version: str) -> Union[SensorResult, SkipReason]:
    """Start a run for a version the cursor has not seen; skip otherwise.

    The new version becomes the cursor in the same SensorResult, so the next
    tick compares against it.

    run_key is the version itself, so even if the cursor were lost Dagster
    would still refuse to start a second run for the same version.
    """
    if cursor == version:
        return SkipReason(f"no new data (source version {version} already processed)")
    return SensorResult(
        run_requests=[RunRequest(run_key=version, tags={VERSION_TAG: version})],
        cursor=version,
    )
