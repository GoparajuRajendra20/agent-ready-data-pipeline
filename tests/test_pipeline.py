import csv
import io
import json
from decimal import Decimal
from pathlib import Path

import pyarrow.parquet as pq
import pytest

from agent_ready.core import FIELDS, evaluate, explain
from agent_ready.local import decide, release, run

SAMPLE = Path(__file__).parents[1] / "data/sample_orders.csv"


def csv_bytes(**changes):
    row = dict(zip(FIELDS, ["1", "C1", "Widget", "2", "10.25", "2024-01-15", "completed"]))
    row.update(changes)
    output = io.StringIO()
    writer = csv.DictWriter(output, fieldnames=FIELDS)
    writer.writeheader()
    writer.writerow(row)
    return output.getvalue().encode()


def test_workshop_reconciliation():
    good, bad, excluded, report = evaluate(SAMPLE.read_bytes())
    assert (len(good), len(bad), len(excluded)) == (7, 2, 3)
    assert report["revenue"] == "799.74"
    assert [r["order_id"] for r in bad] == ["1011", "1012"]
    assert [r["outcome"] for r in report["rules"]] == ["Passed"] * 3 + ["Failed"] * 2 + ["Passed"]


@pytest.mark.parametrize("changes", [
    {"price": "NaN"}, {"price": "Infinity"}, {"price": "-10"}, {"price": "0"},
    {"price": "n/a"}, {"price": "1.001"}, {"quantity": "1.5"}, {"quantity": "0"},
    {"quantity": "2147483648"}, {"quantity": "-2"}, {"customer_id": ""},
    {"order_id": ""}, {"order_date": "2024-02-30"}, {"status": "unknown"},
])
def test_bad_values_never_reach_curated(changes):
    good, bad, excluded, report = evaluate(csv_bytes(**changes))
    assert not good and len(bad) == 1 and not excluded
    assert bad[0]["quality_errors"]


def test_duplicate_ids_quarantine_every_copy():
    data = csv_bytes()
    data += data.splitlines(keepends=True)[1]
    good, bad, _, _ = evaluate(data)
    assert not good and len(bad) == 2


@pytest.mark.parametrize("content", [b"wrong,schema\n1,2\n", b"", csv_bytes() + b"1,2\n"])
def test_schema_drift_fails_closed(content):
    with pytest.raises(ValueError):
        evaluate(content)


def test_approval_release_and_idempotent_replay(tmp_path):
    batch = run(SAMPLE, tmp_path)
    assert run(SAMPLE, tmp_path) == batch
    assert not (tmp_path / "released").exists()
    with pytest.raises(FileNotFoundError):
        release(batch, tmp_path)
    decide(batch, "approve", "test-reviewer")
    published = release(batch, tmp_path)
    assert release(batch, tmp_path) == published
    table = pq.read_table(published / "orders.parquet")
    assert table.num_rows == 7
    assert sum(table.column("total_amount").to_pylist()) == Decimal("799.74")
    with pytest.raises(FileExistsError):
        decide(batch, "approve", "second-reviewer")


def test_rejection_blocks_publication(tmp_path):
    batch = run(SAMPLE, tmp_path)
    decide(batch, "reject", "test-reviewer")
    with pytest.raises(ValueError, match="approval"):
        release(batch, tmp_path)


@pytest.mark.parametrize("filename", ["curated.parquet", "report.json", "profile.json", "review.txt"])
def test_artifact_changes_invalidate_release(tmp_path, filename):
    batch = run(SAMPLE, tmp_path)
    decide(batch, "approve", "test-reviewer")
    with (batch / filename).open("ab") as f:
        f.write(b"tampered")
    with pytest.raises(ValueError, match="changed"):
        release(batch, tmp_path)


def test_no_fixed_metrics_in_explanation():
    _, _, _, report = evaluate(csv_bytes())
    assert report["revenue"] == "20.50"
    summary = explain(report)
    assert "20.50" in summary and "799.74" not in summary


def test_empty_or_all_bad_batch_cannot_release(tmp_path):
    source = tmp_path / "bad.csv"
    source.write_bytes(csv_bytes(price="-1"))
    with pytest.raises(ValueError, match="No eligible"):
        run(source, tmp_path / "out")


def test_bedrock_receives_measured_facts_only():
    class Client:
        def converse(self, **kwargs):
            payload = json.loads(kwargs["messages"][0]["content"][0]["text"])
            assert payload["revenue"] == "20.50"
            assert "C1" not in json.dumps(payload)
            return {"output": {"message": {"content": [{"text": "Review required."}]}}}
    assert explain(evaluate(csv_bytes())[3], Client(), "model") == "Review required."
