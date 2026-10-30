"""Local batch staging and explicit release state machine."""
import hashlib
import json
import shutil
from datetime import datetime, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from .policy import FIELDS, POLICY_VERSION
from .quality import evaluate
from .explanation import explain
from .profiling import profile


def dump(path, value):
    """Write a human-readable JSON artifact, preserving decimal values as strings."""
    path.write_text(json.dumps(value, indent=2, default=str) + "\n")


def digest(path):
    """Hash artifact bytes so review and release refer to the same contents."""
    return hashlib.sha256(path.read_bytes()).hexdigest()


def validate_batch(batch):
    """Reject altered artifacts before reading the batch report."""
    manifest = json.loads((batch / "manifest.json").read_text())
    for name, expected in manifest["sha256"].items():
        if digest(batch / name) != expected:
            raise ValueError(f"Batch artifact changed: {name}")
    return json.loads((batch / "report.json").read_text())


def run(source, root, bedrock=None, model_id=None):
    """Stage one deterministic batch; do not publish it to consumers."""
    content = Path(source).read_bytes()
    # Content plus policy identifies the reviewable batch, so replayed input does
    # not create duplicate releases. This is file-level replay protection, not
    # business-key deduplication across different exports.
    batch_id = hashlib.sha256(content + POLICY_VERSION.encode()).hexdigest()[:20]
    batch = Path(root) / "batches" / batch_id
    if batch.exists():
        validate_batch(batch)
        return batch
    clean, bad, excluded, report = evaluate(content)
    if not clean:
        raise ValueError("No eligible records: release cannot proceed")
    batch.parent.mkdir(parents=True, exist_ok=True)
    # Publish the staging directory only after all artifacts are ready. Keeping
    # the temporary directory on the same filesystem permits an atomic rename;
    # a crash before that point must not leave a batch that appears reviewable.
    import tempfile
    temp = Path(tempfile.mkdtemp(prefix=".staging-", dir=batch.parent))
    try:
        fields = [pa.field(f, pa.int32() if f == "quantity" else
                           pa.decimal128(18, 2) if f == "price" else pa.string()) for f in FIELDS]
        schema = pa.schema(fields + [pa.field("total_amount", pa.decimal128(18, 2))])
        pq.write_table(pa.Table.from_pylist(clean, schema=schema), temp / "curated.parquet", compression="snappy")
        dump(temp / "quarantine.json", bad)
        dump(temp / "excluded.json", excluded)
        dump(temp / "report.json", report)
        dump(temp / "profile.json", profile(clean))
        (temp / "review.txt").write_text(explain(report, bedrock, model_id) + "\n")
        # Bind the review to data, quality results, and explanation together. A
        # filename alone is insufficient because its bytes could change later.
        # Checksums detect changes; they do not authenticate a malicious writer.
        dump(temp / "manifest.json", {"batch_id": batch_id, "policy_version": POLICY_VERSION,
                                    "sha256": {p.name: digest(p) for p in sorted(temp.iterdir())}})
        temp.rename(batch)
    except BaseException:
        shutil.rmtree(temp)
        raise
    return batch


def decide(batch, decision, reviewer):
    """Record a single final decision tied to the current manifest."""
    batch = Path(batch)
    report = validate_batch(batch)
    if decision not in {"approve", "reject"} or not reviewer.strip():
        raise ValueError("Provide approve/reject and a named reviewer")
    if report["curated_records"] <= 0:
        raise ValueError("Empty batches cannot be approved")
    record = {"decision": decision, "reviewer": reviewer.strip(),
              "at": datetime.now(timezone.utc).isoformat(),
              "manifest_sha256": digest(batch / "manifest.json")}
    # Exclusive creation makes a decision final: a later CLI call cannot silently
    # replace rejection with approval. A revised batch needs its own review.
    with (batch / "decision.json").open("x") as f:
        json.dump(record, f, indent=2)
    return record


def release(batch, root):
    """Publish only the exact artifacts covered by an approval."""
    batch = Path(batch)
    validate_batch(batch)
    decision = json.loads((batch / "decision.json").read_text())
    # Approval covers a manifest, not just a batch name. Reject a changed manifest
    # even if its current files are internally consistent with new checksums.
    if decision["decision"] != "approve" or decision["manifest_sha256"] != digest(batch / "manifest.json"):
        raise ValueError("Release requires approval for the exact batch manifest")
    target = Path(root) / "released" / batch.name
    target.parent.mkdir(parents=True, exist_ok=True)
    # A retry after publication should be harmless, but it must not accept a
    # pre-existing destination containing different orders as a successful release.
    if target.exists():
        if digest(target / "orders.parquet") != digest(batch / "curated.parquet"):
            raise ValueError("Released content differs from approved content")
        return target
    import tempfile
    temp = Path(tempfile.mkdtemp(prefix=".release-", dir=target.parent))
    try:
        shutil.copy2(batch / "curated.parquet", temp / "orders.parquet")
        shutil.copy2(batch / "decision.json", temp / "decision.json")
        shutil.copy2(batch / "profile.json", temp / "profile.json")
        temp.rename(target)
    except BaseException:
        shutil.rmtree(temp)
        raise
    return target
