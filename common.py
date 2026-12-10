import os
from decimal import Decimal, InvalidOperation
from uuid import UUID

import psycopg

TOPIC = "wallet.transactions"
MAX_AMOUNT = Decimal("999999999999999999.99")
SEED_ACCOUNTS = (
    ("11111111-1111-4111-8111-111111111111", Decimal("1000.00")),
    ("22222222-2222-4222-8222-222222222222", Decimal("500.00")),
)


def connect():
    return psycopg.connect(os.environ["DATABASE_URL"], connect_timeout=5)


def account_id(value):
    if not isinstance(value, str):
        raise ValueError("account ID must be a UUID")
    try:
        return str(UUID(value))
    except ValueError as exc:
        raise ValueError("account ID must be a UUID") from exc


def amount(value):
    if not isinstance(value, str):
        raise ValueError("amount must be a decimal string")
    try:
        result = Decimal(value)
    except InvalidOperation as exc:
        raise ValueError("amount must be a decimal string") from exc
    if not result.is_finite() or result <= 0 or result > MAX_AMOUNT:
        raise ValueError("amount must be positive and fit NUMERIC(20,2)")
    if result.as_tuple().exponent < -2:
        raise ValueError("amount must have at most two decimal places")
    return result
