"""Tests for PyArrow landing schemas, type coercion, PII hashing, and JSONB flattening."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta, timezone
from decimal import Decimal
from typing import Any

import pyarrow as pa
import pytest

from ingestion.schemas import (
    SCHEMAS,
    TABLE_ORDER,
    TABLE_SPECS,
    extract_email_domain,
    flatten_event_properties,
    hash_email,
    records_to_arrow_table,
    to_naive_utc,
)


def test_all_seven_tables_defined_with_contract_types() -> None:
    expected = ("plans", "users", "sessions", "workouts", "subscriptions", "payments", "events")
    assert expected == TABLE_ORDER
    assert set(SCHEMAS) == set(expected)
    assert set(TABLE_SPECS) == set(expected)

    for table_name, schema in SCHEMAS.items():
        field_names = schema.names
        assert "_extracted_at" in field_names, table_name
        assert "_batch_id" in field_names, table_name
        assert not schema.field("_extracted_at").nullable
        assert not schema.field("_batch_id").nullable

        for field in schema:
            if pa.types.is_timestamp(field.type):
                assert field.type == pa.timestamp("us"), f"{table_name}.{field.name} must be naive UTC us"
                assert field.type.tz is None

    assert SCHEMAS["plans"].field("price_usd").type == pa.decimal128(18, 2)
    assert SCHEMAS["payments"].field("amount_usd").type == pa.decimal128(18, 2)
    assert SCHEMAS["events"].field("id").type == pa.int64()


def test_users_schema_never_contains_raw_email() -> None:
    names = set(SCHEMAS["users"].names)
    assert "email" not in names
    assert "email_sha256" in names
    assert "email_domain" in names


def test_hash_email_is_deterministic_normalized_and_salted() -> None:
    h1 = hash_email("  Alice@Trailmint.Example ", "salt-a")
    h2 = hash_email("alice@trailmint.example", "salt-a")
    h3 = hash_email("alice@trailmint.example", "salt-b")
    assert h1 == h2
    assert h1 != h3
    assert len(h1) == 64
    assert extract_email_domain(" QA.User@Stridely.Test ") == "stridely.test"


def test_to_naive_utc_converts_non_utc_offsets() -> None:
    tz_minus_3 = timezone(timedelta(hours=-3))
    dt = datetime(2026, 6, 1, 9, 0, 0, tzinfo=tz_minus_3)
    assert to_naive_utc(dt) == datetime(2026, 6, 1, 12, 0, 0)
    assert to_naive_utc("2026-06-01T12:00:00Z") == datetime(2026, 6, 1, 12, 0, 0)
    assert to_naive_utc(None) is None


def test_records_to_arrow_table_coerces_types_and_stamps_audit(
    sample_user_row: dict[str, Any],
    sample_payment_row: dict[str, Any],
    sample_event_row: dict[str, Any],
) -> None:
    ext_at = datetime(2026, 11, 1, 0, 5, 0, tzinfo=UTC)

    users_tbl = records_to_arrow_table("users", [sample_user_row], extracted_at=ext_at, batch_id="b1")
    assert users_tbl.schema.equals(SCHEMAS["users"])
    assert users_tbl.num_rows == 1
    assert users_tbl.column("id")[0].as_py() == "11111111-1111-4111-8111-111111111111"
    assert users_tbl.column("created_at")[0].as_py() == datetime(2026, 1, 10, 12, 0, 0)
    assert users_tbl.column("_batch_id")[0].as_py() == "b1"

    pay_tbl = records_to_arrow_table("payments", [sample_payment_row], extracted_at=ext_at, batch_id="b1")
    assert pay_tbl.schema.equals(SCHEMAS["payments"])
    assert pay_tbl.column("amount_usd")[0].as_py() == Decimal("9.99")

    ev_tbl = records_to_arrow_table("events", [sample_event_row], extracted_at=ext_at, batch_id="b1")
    assert ev_tbl.schema.equals(SCHEMAS["events"])
    assert ev_tbl.column("workout_type")[0].as_py() == "run"
    assert ev_tbl.column("source_screen")[0].as_py() == "workout_complete"
    assert ev_tbl.column("plan_id")[0].as_py() is None
    parsed_json = json.loads(ev_tbl.column("properties_json")[0].as_py())
    assert parsed_json["extra"] == "kept_in_json"


def test_records_to_arrow_table_empty_and_validation_errors(sample_user_row: dict[str, Any]) -> None:
    ext_at = datetime(2026, 11, 1, 0, 5, 0)
    empty = records_to_arrow_table("users", [], extracted_at=ext_at, batch_id="b0")
    assert empty.num_rows == 0
    assert empty.schema.equals(SCHEMAS["users"])

    broken = dict(sample_user_row)
    del broken["signup_platform"]
    with pytest.raises(ValueError, match="Missing required column 'signup_platform'"):
        records_to_arrow_table("users", [broken], extracted_at=ext_at, batch_id="b0")

    null_required = dict(sample_user_row)
    null_required["acquisition_channel"] = None
    with pytest.raises(ValueError, match="Non-nullable field 'acquisition_channel'"):
        records_to_arrow_table("users", [null_required], extracted_at=ext_at, batch_id="b0")


@pytest.mark.parametrize("bad_value", ["[]", "3", "not json", None])
def test_flatten_event_properties_handles_malformed_or_non_mapping_json(bad_value: Any) -> None:
    from_props = flatten_event_properties({"id": 1, "properties": bad_value})
    assert from_props["workout_type"] is None
    assert from_props["paywall_variant"] is None
    assert from_props["source_screen"] is None
    assert from_props["plan_id"] is None
    assert from_props["properties_json"] == "{}"

    from_props_json = flatten_event_properties({"id": 2, "properties_json": bad_value})
    assert from_props_json["workout_type"] is None
    assert from_props_json["paywall_variant"] is None
    assert from_props_json["source_screen"] is None
    assert from_props_json["plan_id"] is None
    assert isinstance(from_props_json["properties_json"], str)
