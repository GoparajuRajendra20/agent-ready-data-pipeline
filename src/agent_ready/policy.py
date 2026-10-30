"""Shared input schema, six quality rules, and batch policy version."""
from decimal import Decimal, ROUND_HALF_UP

# Keep an exact, ordered contract for this vendor export. Accepting schema drift
# would make an upstream format change look like a valid batch; require an explicit
# contract revision instead. This deliberately trades flexibility for visibility.
FIELDS = ("order_id", "customer_id", "product_name", "quantity", "price", "order_date", "status")
RULES = (
    "RowCount > 0", 'Completeness "order_id" = 1.0',
    'Completeness "customer_id" > 0.95', 'ColumnValues "price" > 0',
    'ColumnValues "quantity" > 0', "ColumnCount = 7",
)
# Include this in batch identity: the same input evaluated under changed business
# rules needs a fresh review rather than inheriting an earlier approval.
POLICY_VERSION = "2026-10-v1"


def money(value):
    """Round financial values once, using decimal arithmetic rather than floats."""
    # This sample treats prices as two-decimal currency. Decimal avoids binary
    # floating-point revenue drift; HALF_UP is the chosen rounding convention,
    # not a claim that every currency or accounting policy uses the same rule.
    return Decimal(str(value)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
