"""Data quality rules as SQL expressions. One place, used by the pipeline, the tests and the reports."""
ORDER_RULES = {
    "order_id_present": "order_id IS NOT NULL",
    "amount_is_valid": "amount IS NOT NULL AND amount >= 0",
    "status_is_known": "status IN ('PLACED', 'DELIVERED', 'CANCELLED')",
    "delivery_after_order": "delivered_ts IS NULL OR delivered_ts >= order_ts",
}


def failed_rules(rules: dict[str, str]) -> str:
    """An SQL expression that returns the names of all failed rules. A null result counts as failed."""
    parts = [f"IF(coalesce({sql}, false), NULL, '{name}')" for name, sql in rules.items()]
    return "array_compact(array(" + ", ".join(parts) + "))"
