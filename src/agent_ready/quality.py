"""CSV validation and record routing; no file writes or AWS calls."""
import csv
import hashlib
import io
from collections import Counter
from datetime import date
from decimal import Decimal, InvalidOperation

from .policy import FIELDS, POLICY_VERSION, RULES, money


def evaluate(content: bytes):
    """Return curated, quarantined, excluded rows and their reconciled report."""
    reader = csv.DictReader(io.StringIO(content.decode("utf-8-sig")))
    # Reject a malformed file as a whole: once columns cannot be assigned reliably,
    # row-level quarantine would attach error reasons to potentially wrong fields.
    if tuple(reader.fieldnames or ()) != FIELDS:
        raise ValueError(f"Schema mismatch: expected {FIELDS}, got {reader.fieldnames}")
    rows = list(reader)
    if any(None in row or any(v is None for v in row.values()) for row in rows):
        raise ValueError("Malformed CSV row: field count does not match header")
    # Reject every copy of a duplicate ID. Choosing the first or last record would
    # silently decide which vendor value is authoritative without a business rule.
    ids = Counter(r["order_id"].strip() for r in rows)
    clean, quarantine, excluded = [], [], []
    numeric = []
    for row in rows:
        row = {k: v.strip() for k, v in row.items()}
        reasons = []
        for field in ("order_id", "customer_id", "product_name"):
            if not row[field]:
                reasons.append(f"missing_{field}")
        if ids[row["order_id"]] > 1:
            reasons.append("duplicate_order_id")
        try:
            price = Decimal(row["price"])
            if not price.is_finite() or price <= 0:
                raise ValueError
            # Do not silently round an upstream price into compliance. A value with
            # more than cent precision needs source correction or a policy change.
            if price != money(price):
                reasons.append("price_precision_exceeds_cents")
        except (InvalidOperation, ValueError):
            price = None
            reasons.append("price_must_be_positive_finite_number")
        try:
            quantity = int(row["quantity"])
            # Match the int32 Parquet/Glue contract so a value cannot pass local
            # validation and fail later when the curated file is serialized.
            if quantity <= 0 or quantity > 2147483647:
                raise ValueError
        except ValueError:
            quantity = None
            reasons.append("quantity_must_be_positive_integer")
        try:
            date.fromisoformat(row["order_date"])
        except ValueError:
            reasons.append("invalid_order_date")
        if row["status"] not in {"completed", "pending", "cancelled"}:
            reasons.append("unknown_status")
        numeric.append((price, quantity))
        # Quarantine before status filtering: a cancelled order with a corrupt price
        # is still a vendor quality defect. Counting it only as an exclusion would
        # hide the defect and understate the upstream error rate.
        if reasons:
            quarantine.append({**row, "quality_errors": reasons})
        elif row["status"] != "completed":
            excluded.append({**row, "exclusion_reason": "not_completed"})
        else:
            clean.append({**row, "price": money(price), "quantity": quantity,
                          "total_amount": money(price * quantity)})
    n = len(rows)
    # Keep the six workshop metrics separate from the stricter row contract. They
    # explain the sample DQ outcomes, but a passed aggregate metric must not waive
    # duplicate-ID, date, precision, or required-field checks on individual rows.
    outcomes = [n > 0,
                bool(n) and all(r["order_id"].strip() for r in rows),
                bool(n) and sum(bool(r["customer_id"].strip()) for r in rows) / n > .95,
                bool(n) and all(p is not None for p, _ in numeric),
                bool(n) and all(q is not None for _, q in numeric), True]
    report = {
        "policy_version": POLICY_VERSION,
        "source_sha256": hashlib.sha256(content).hexdigest(),
        "input_records": n, "curated_records": len(clean),
        "quarantined_records": len(quarantine), "excluded_records": len(excluded),
        "revenue": str(sum((r["total_amount"] for r in clean), Decimal("0.00"))),
        "rules": [{"rule": rule, "outcome": "Passed" if ok else "Failed"}
                  for rule, ok in zip(RULES, outcomes)],
        "quarantine_reasons": dict(Counter(reason for row in quarantine for reason in row["quality_errors"])),
    }
    # Every input must have exactly one destination; otherwise a successful run
    # could conceal dropped records or count the same order in multiple outputs.
    assert n == len(clean) + len(quarantine) + len(excluded)
    return clean, quarantine, excluded, report

