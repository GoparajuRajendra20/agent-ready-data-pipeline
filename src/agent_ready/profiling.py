"""Aggregate metadata for consumers of the curated dataset."""
from .policy import money


def profile(rows):
    """Describe already-validated rows; empty datasets have no value/date range."""
    amounts = [r["total_amount"] for r in rows]
    return {"total_records": len(rows),
            "unique_customers": len({r["customer_id"] for r in rows}),
            "min_order": str(min(amounts)) if amounts else None,
            "max_order": str(max(amounts)) if amounts else None,
            "avg_order": str(money(sum(amounts) / len(amounts))) if amounts else None,
            "earliest_order": min((r["order_date"] for r in rows), default=None),
            "latest_order": max((r["order_date"] for r in rows), default=None)}

