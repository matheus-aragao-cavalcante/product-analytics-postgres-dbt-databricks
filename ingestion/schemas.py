"""PyArrow landing schemas and normalization helpers (the landing contract).

Conventions (shared across all portfolio repos):
- Every timestamp is naive UTC ``timestamp('us')`` (never ``ns``, never tz-aware).
- Every monetary amount is ``decimal128(18, 2)``.
- Every landed row includes ``_extracted_at`` (naive UTC timestamp) and ``_batch_id`` (string).
- ``users.email`` is NEVER landed; it is replaced by ``email_sha256`` (salted SHA-256)
  plus non-PII ``email_domain`` so staging can exclude internal ``@stridely.test`` accounts.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import ROUND_HALF_UP, Decimal
from typing import Any, Literal

import pyarrow as pa

CursorMode = Literal["updated_at_keyset", "id_hwm"]

TS_US = pa.timestamp("us")
MONEY_DEC = pa.decimal128(18, 2)
EVENT_PROPERTY_KEYS: tuple[str, ...] = (
    "workout_type",
    "paywall_variant",
    "source_screen",
    "plan_id",
)

# Dependency order (parents before children) for PostgreSQL FK loading.
TABLE_ORDER: tuple[str, ...] = (
    "plans",
    "users",
    "sessions",
    "workouts",
    "subscriptions",
    "payments",
    "events",
)


@dataclass(frozen=True)
class TableSpec:
    """Landing contract metadata for one PostgreSQL source table."""

    name: str
    primary_key: str
    pk_sql_type: Literal["uuid", "text", "bigint"]
    cursor_mode: CursorMode
    cursor_column: str
    schema: pa.Schema


def _audit_fields() -> list[pa.Field]:
    return [
        pa.field("_extracted_at", TS_US, nullable=False),
        pa.field("_batch_id", pa.string(), nullable=False),
    ]


PLANS_SCHEMA = pa.schema(
    [
        pa.field("id", pa.string(), nullable=False),
        pa.field("name", pa.string(), nullable=False),
        pa.field("billing_interval", pa.string(), nullable=False),
        pa.field("price_usd", MONEY_DEC, nullable=False),
        pa.field("trial_days", pa.int32(), nullable=False),
        pa.field("active", pa.bool_(), nullable=False),
        pa.field("updated_at", TS_US, nullable=False),
        *_audit_fields(),
    ]
)

USERS_SCHEMA = pa.schema(
    [
        pa.field("id", pa.string(), nullable=False),
        pa.field("email_sha256", pa.string(), nullable=False),
        pa.field("email_domain", pa.string(), nullable=False),
        pa.field("created_at", TS_US, nullable=False),
        pa.field("updated_at", TS_US, nullable=False),
        pa.field("country_code", pa.string(), nullable=True),
        pa.field("signup_platform", pa.string(), nullable=False),
        pa.field("acquisition_channel", pa.string(), nullable=False),
        pa.field("marketing_opt_in", pa.bool_(), nullable=False),
        pa.field("birth_year", pa.int32(), nullable=True),
        pa.field("deleted_at", TS_US, nullable=True),
        *_audit_fields(),
    ]
)

SESSIONS_SCHEMA = pa.schema(
    [
        pa.field("id", pa.string(), nullable=False),
        pa.field("user_id", pa.string(), nullable=False),
        pa.field("platform", pa.string(), nullable=False),
        pa.field("app_version", pa.string(), nullable=False),
        pa.field("started_at", TS_US, nullable=False),
        pa.field("ended_at", TS_US, nullable=True),
        pa.field("updated_at", TS_US, nullable=False),
        *_audit_fields(),
    ]
)

WORKOUTS_SCHEMA = pa.schema(
    [
        pa.field("id", pa.string(), nullable=False),
        pa.field("user_id", pa.string(), nullable=False),
        pa.field("workout_type", pa.string(), nullable=False),
        pa.field("started_at", TS_US, nullable=False),
        pa.field("completed_at", TS_US, nullable=True),
        pa.field("duration_seconds", pa.int32(), nullable=False),
        pa.field("calories", pa.int32(), nullable=False),
        pa.field("updated_at", TS_US, nullable=False),
        *_audit_fields(),
    ]
)

SUBSCRIPTIONS_SCHEMA = pa.schema(
    [
        pa.field("id", pa.string(), nullable=False),
        pa.field("user_id", pa.string(), nullable=False),
        pa.field("plan_id", pa.string(), nullable=False),
        pa.field("status", pa.string(), nullable=False),
        pa.field("trial_started_at", TS_US, nullable=True),
        pa.field("trial_ends_at", TS_US, nullable=True),
        pa.field("started_at", TS_US, nullable=False),
        pa.field("current_period_start", TS_US, nullable=False),
        pa.field("current_period_end", TS_US, nullable=False),
        pa.field("canceled_at", TS_US, nullable=True),
        pa.field("cancel_reason", pa.string(), nullable=True),
        pa.field("updated_at", TS_US, nullable=False),
        *_audit_fields(),
    ]
)

PAYMENTS_SCHEMA = pa.schema(
    [
        pa.field("id", pa.string(), nullable=False),
        pa.field("subscription_id", pa.string(), nullable=False),
        pa.field("user_id", pa.string(), nullable=False),
        pa.field("amount_usd", MONEY_DEC, nullable=False),
        pa.field("status", pa.string(), nullable=False),
        pa.field("paid_at", TS_US, nullable=False),
        pa.field("provider", pa.string(), nullable=False),
        pa.field("updated_at", TS_US, nullable=False),
        *_audit_fields(),
    ]
)

EVENTS_SCHEMA = pa.schema(
    [
        pa.field("id", pa.int64(), nullable=False),
        pa.field("user_id", pa.string(), nullable=False),
        pa.field("session_id", pa.string(), nullable=True),
        pa.field("event_name", pa.string(), nullable=False),
        pa.field("event_ts", TS_US, nullable=False),
        pa.field("workout_type", pa.string(), nullable=True),
        pa.field("paywall_variant", pa.string(), nullable=True),
        pa.field("source_screen", pa.string(), nullable=True),
        pa.field("plan_id", pa.string(), nullable=True),
        pa.field("properties_json", pa.string(), nullable=False),
        pa.field("created_at", TS_US, nullable=False),
        *_audit_fields(),
    ]
)

TABLE_SPECS: dict[str, TableSpec] = {
    "plans": TableSpec("plans", "id", "text", "updated_at_keyset", "updated_at", PLANS_SCHEMA),
    "users": TableSpec("users", "id", "uuid", "updated_at_keyset", "updated_at", USERS_SCHEMA),
    "sessions": TableSpec("sessions", "id", "uuid", "updated_at_keyset", "updated_at", SESSIONS_SCHEMA),
    "workouts": TableSpec("workouts", "id", "uuid", "updated_at_keyset", "updated_at", WORKOUTS_SCHEMA),
    "subscriptions": TableSpec("subscriptions", "id", "uuid", "updated_at_keyset", "updated_at", SUBSCRIPTIONS_SCHEMA),
    "payments": TableSpec("payments", "id", "uuid", "updated_at_keyset", "updated_at", PAYMENTS_SCHEMA),
    "events": TableSpec("events", "id", "bigint", "id_hwm", "id", EVENTS_SCHEMA),
}

SCHEMAS: dict[str, pa.Schema] = {name: spec.schema for name, spec in TABLE_SPECS.items()}


def hash_email(email: str, pii_salt: str) -> str:
    """Compute salted SHA-256 hex digest matching PostgreSQL's built-in sha256() expression.

    SQL equivalent executed inside PostgreSQL:
        encode(sha256(convert_to(%(pii_salt)s || ':' || lower(trim(email)), 'UTF8')), 'hex')
    """
    normalized = email.strip().lower()
    payload = f"{pii_salt}:{normalized}".encode()
    return hashlib.sha256(payload).hexdigest()


def extract_email_domain(email: str) -> str:
    """Return lowercased email domain part after '@'."""
    _, _, domain = email.strip().lower().partition("@")
    return domain


def to_naive_utc(value: datetime | str | None) -> datetime | None:
    """Convert tz-aware/naive datetimes or ISO-8601 strings to naive UTC datetime."""
    if value is None:
        return None
    if isinstance(value, str):
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    elif isinstance(value, datetime):
        parsed = value
    else:
        raise TypeError(f"Expected datetime or ISO string, got {type(value).__name__}")

    if parsed.tzinfo is not None:
        return parsed.astimezone(UTC).replace(tzinfo=None)
    return parsed


def to_decimal(value: Decimal | int | float | str | None) -> Decimal | None:
    """Coerce numeric value to a 2-decimal-place Decimal suitable for decimal128(18, 2)."""
    if value is None:
        return None
    dec = value if isinstance(value, Decimal) else Decimal(str(value))
    return dec.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)


def _parse_json_mapping(raw: str) -> dict[str, Any]:
    """Parse a JSON string into a dict, returning {} for invalid JSON or non-object values."""
    try:
        parsed = json.loads(raw)
    except (TypeError, json.JSONDecodeError):
        return {}
    return dict(parsed) if isinstance(parsed, Mapping) else {}


def flatten_event_properties(row: Mapping[str, Any]) -> dict[str, Any]:
    """Ensure event rows carry flattened known JSONB keys plus canonical properties_json."""
    out = dict(row)
    raw_props = out.get("properties")
    props_dict: dict[str, Any] = {}

    if isinstance(raw_props, Mapping):
        props_dict = dict(raw_props)
    elif isinstance(raw_props, str) and raw_props.strip():
        props_dict = _parse_json_mapping(raw_props)
    elif isinstance(out.get("properties_json"), str) and out["properties_json"].strip():
        props_dict = _parse_json_mapping(out["properties_json"])

    for key in EVENT_PROPERTY_KEYS:
        if key not in out or out[key] is None:
            val = props_dict.get(key)
            out[key] = None if val is None else str(val)

    if not out.get("properties_json"):
        out["properties_json"] = json.dumps(props_dict, sort_keys=True, separators=(",", ":"))
    elif isinstance(out["properties_json"], Mapping):
        out["properties_json"] = json.dumps(dict(out["properties_json"]), sort_keys=True, separators=(",", ":"))
    else:
        # Canonicalize JSON string if it came from PostgreSQL jsonb::text
        try:
            parsed = json.loads(out["properties_json"])
            out["properties_json"] = json.dumps(parsed, sort_keys=True, separators=(",", ":"))
        except (TypeError, json.JSONDecodeError):
            out["properties_json"] = str(out["properties_json"])

    return out


def _coerce_value(field: pa.Field, value: Any) -> Any:
    if value is None:
        if not field.nullable:
            raise ValueError(f"Non-nullable field '{field.name}' received None")
        return None

    dtype = field.type
    if pa.types.is_timestamp(dtype):
        return to_naive_utc(value)
    if pa.types.is_decimal(dtype):
        return to_decimal(value)
    if pa.types.is_string(dtype):
        return str(value)
    if pa.types.is_boolean(dtype):
        return bool(value)
    if pa.types.is_integer(dtype):
        return int(value)
    return value


def records_to_arrow_table(
    table_name: str,
    rows: Sequence[Mapping[str, Any]],
    *,
    extracted_at: datetime,
    batch_id: str,
) -> pa.Table:
    """Convert row dicts into a schema-validated PyArrow table with audit columns."""
    if table_name not in SCHEMAS:
        raise KeyError(f"Unknown landing table: '{table_name}'")

    schema = SCHEMAS[table_name]
    extracted_naive = to_naive_utc(extracted_at)
    if extracted_naive is None:
        raise ValueError("extracted_at must not be None")

    n = len(rows)
    if n == 0:
        empty_arrays = [pa.array([], type=field.type) for field in schema]
        return pa.Table.from_arrays(empty_arrays, schema=schema)

    prepared_rows: Sequence[Mapping[str, Any]] = (
        [flatten_event_properties(r) for r in rows] if table_name == "events" else rows
    )

    arrays: list[pa.Array] = []
    for field in schema:
        if field.name == "_extracted_at":
            values = [extracted_naive] * n
        elif field.name == "_batch_id":
            values = [batch_id] * n
        else:
            values = []
            for row in prepared_rows:
                if field.name not in row:
                    if not field.nullable:
                        raise ValueError(f"Missing required column '{field.name}' for table '{table_name}'")
                    values.append(None)
                else:
                    values.append(_coerce_value(field, row[field.name]))
        arrays.append(pa.array(values, type=field.type))

    return pa.Table.from_arrays(arrays, schema=schema)


def columns_to_arrow_table(
    table_name: str,
    columns: Mapping[str, Sequence[Any]],
    *,
    extracted_at: datetime,
    batch_id: str,
) -> pa.Table:
    """Fast columnar constructor for synthetic batches, enforcing the landing contract."""
    if table_name not in SCHEMAS:
        raise KeyError(f"Unknown landing table: '{table_name}'")

    schema = SCHEMAS[table_name]
    extracted_naive = to_naive_utc(extracted_at)
    if extracted_naive is None:
        raise ValueError("extracted_at must not be None")

    first_col = next(iter(columns.values()), [])
    n = len(first_col)

    arrays: list[pa.Array] = []
    for field in schema:
        if field.name == "_extracted_at":
            arrays.append(pa.array([extracted_naive] * n, type=field.type))
        elif field.name == "_batch_id":
            arrays.append(pa.array([batch_id] * n, type=field.type))
        else:
            if field.name not in columns:
                raise ValueError(f"Missing column '{field.name}' for table '{table_name}'")
            col_vals = columns[field.name]
            if len(col_vals) != n:
                raise ValueError(f"Column '{field.name}' length {len(col_vals)} != expected {n}")
            if not field.nullable and any(v is None for v in col_vals):
                raise ValueError(f"Non-nullable column '{field.name}' contains None")
            arrays.append(pa.array(col_vals, type=field.type))

    return pa.Table.from_arrays(arrays, schema=schema)
