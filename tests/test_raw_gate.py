"""Fault-injection tests for Quality Gate 1 (quality/run_raw_gate.py).

Each test writes a small CSV, breaks it in one way, and checks that the gate
refuses it. They need Great Expectations installed but no cloud credentials,
and are skipped when it is missing.
"""

import importlib.util
import json
from pathlib import Path

import pandas as pd
import pytest

gx = pytest.importorskip("great_expectations")

REPO_ROOT = Path(__file__).resolve().parents[1]
SCHEMA_DIR = REPO_ROOT / "ingestion" / "schemas"

_spec = importlib.util.spec_from_file_location(
    "run_raw_gate", REPO_ROOT / "quality" / "run_raw_gate.py"
)
run_raw_gate = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(run_raw_gate)

TABLE = "order_payments"


def _good_rows() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "order_id": ["a", "b", "c"],
            "payment_sequential": [1, 1, 1],
            "payment_type": ["credit_card", "boleto", "voucher"],
            "payment_installments": [3, 1, 1],
            "payment_value": [10.5, 20.0, 5.25],
        }
    )


def _run_gate(tmp_path: Path, df: pd.DataFrame, expected_rows: int = 3):
    df.to_csv(tmp_path / "payments.csv", index=False)
    entry = {"file": "payments.csv", "table": TABLE, "expected_rows": expected_rows}
    context = gx.get_context(mode="ephemeral")
    return run_raw_gate.validate_table(context, entry, tmp_path)


def test_expected_columns_come_from_the_load_schema():
    fields = json.loads((SCHEMA_DIR / f"{TABLE}.json").read_text())
    assert run_raw_gate.expected_columns(TABLE) == [f["name"] for f in fields]


def test_a_clean_file_passes(tmp_path: Path):
    ok, failures = _run_gate(tmp_path, _good_rows())
    assert ok, failures


def test_a_renamed_column_fails(tmp_path: Path):
    df = _good_rows().rename(columns={"payment_value": "amount"})
    ok, _ = _run_gate(tmp_path, df)
    assert not ok


def test_reordered_columns_fail(tmp_path: Path):
    # The BigQuery load maps columns by position, so order matters.
    df = _good_rows()
    df = df[list(reversed(df.columns))]
    ok, _ = _run_gate(tmp_path, df)
    assert not ok


def test_a_truncated_file_fails(tmp_path: Path):
    ok, _ = _run_gate(tmp_path, _good_rows().head(2), expected_rows=3)
    assert not ok


def test_an_unknown_payment_type_fails(tmp_path: Path):
    df = _good_rows()
    df.loc[0, "payment_type"] = "pix"
    ok, _ = _run_gate(tmp_path, df)
    assert not ok


def test_a_missing_expected_row_count_stops_the_gate():
    with pytest.raises(SystemExit):
        run_raw_gate.expected_rows({"table": TABLE})
