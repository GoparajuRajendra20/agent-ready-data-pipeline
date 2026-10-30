"""Shared input schema, six quality rules, and batch policy version."""
from decimal import Decimal, ROUND_HALF_UP

FIELDS = ("order_id", "customer_id", "product_name", "quantity", "price", "order_date", "status")
RULES = (
    "RowCount > 0", 'Completeness "order_id" = 1.0',
    'Completeness "customer_id" > 0.95', 'ColumnValues "price" > 0',
    'ColumnValues "quantity" > 0', "ColumnCount = 7",
)
POLICY_VERSION = "2026-10-v1"


def money(value):
    """Round financial values once, using decimal arithmetic rather than floats."""
    return Decimal(str(value)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
