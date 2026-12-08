"""Shared pytest fixtures for Trailmint ingestion tests."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest

from ingestion.schemas import extract_email_domain, hash_email

TEST_SALT = "unit-test-pii-salt"


@pytest.fixture()
def landing_dir(tmp_path: Path) -> Path:
    return tmp_path / "landing"


@pytest.fixture()
def state_dir(tmp_path: Path) -> Path:
    return tmp_path / "state"


@pytest.fixture()
def sample_user_row() -> dict[str, Any]:
    email = "Alice.Runner@Example.com"
    return {
        "id": uuid.UUID("11111111-1111-4111-8111-111111111111"),
        "email_sha256": hash_email(email, TEST_SALT),
        "email_domain": extract_email_domain(email),
        "created_at": datetime(2026, 1, 10, 12, 0, 0, tzinfo=UTC),
        "updated_at": datetime(2026, 1, 10, 12, 30, 0, tzinfo=UTC),
        "country_code": "US",
        "signup_platform": "ios",
        "acquisition_channel": "referral",
        "marketing_opt_in": True,
        "birth_year": 1994,
        "deleted_at": None,
    }


@pytest.fixture()
def sample_event_row() -> dict[str, Any]:
    return {
        "id": 1001,
        "user_id": uuid.UUID("11111111-1111-4111-8111-111111111111"),
        "session_id": uuid.UUID("22222222-2222-4222-8222-222222222222"),
        "event_name": "workout_completed",
        "event_ts": datetime(2026, 1, 10, 13, 15, 0, tzinfo=UTC),
        "properties": {"workout_type": "run", "source_screen": "workout_complete", "extra": "kept_in_json"},
        "created_at": datetime(2026, 1, 10, 13, 15, 1, tzinfo=UTC),
    }


@pytest.fixture()
def sample_payment_row() -> dict[str, Any]:
    return {
        "id": uuid.UUID("33333333-3333-4333-8333-333333333333"),
        "subscription_id": uuid.UUID("44444444-4444-4444-8444-444444444444"),
        "user_id": uuid.UUID("11111111-1111-4111-8111-111111111111"),
        "amount_usd": Decimal("9.99"),
        "status": "succeeded",
        "paid_at": datetime(2026, 1, 17, 12, 0, 0, tzinfo=UTC),
        "provider": "stripe",
        "updated_at": datetime(2026, 1, 17, 12, 0, 0, tzinfo=UTC),
    }
