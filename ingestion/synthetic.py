"""Deterministic synthetic data generator for Trailmint (fictional freemium fitness app).

Generates 18 months of realistic product & subscription data (2025-06-01 .. 2026-11-30;
default scale=1.0 produces ~6,000 users, ~77k sessions, ~50k workouts, and ~300k events):
- Growth + seasonality (January spike, mid-year June/July dip)
- Channel-dependent retention decay (referral best, paid_social worst)
- Funnel targets: ~70% onboarding completion, ~35% activation (>=3 workouts in 7 days),
  ~18% of activated start trial, ~45% trial->paid, ~25% annual share, ~6% monthly churn,
  ~3% failed payments with retries, ~1% refunds, plus plan switches & reactivations
- Deliberate data-quality traps for dbt staging to handle:
  1. SDK double-send events (same user, event_name, event_ts within 2 seconds)
  2. Late updates to subscriptions/users/workouts/payments across incremental batches
  3. Soft-deleted users (`deleted_at` populated)
  4. Lower-case / padded / blank / null country codes
  5. Internal QA/test accounts (`@stridely.test` email domain)
"""

from __future__ import annotations

import json
import random
import shutil
from dataclasses import dataclass
from datetime import datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any

import pyarrow as pa

from ingestion import SOURCE_NAME
from ingestion.config import DEV_PII_SALT
from ingestion.landing import LocalLanding
from ingestion.schemas import (
    SCHEMAS,
    TABLE_ORDER,
    columns_to_arrow_table,
    extract_email_domain,
    hash_email,
)

# Fixed 18-month simulation window (fits cleanly inside dbt's 2025-01-01..2027-01-01 time spine).
WINDOW_START = datetime(2025, 6, 1, 0, 0, 0)
WINDOW_END = datetime(2026, 11, 30, 23, 59, 59)

# Three landing batch boundaries (17m initial + two 15-day incremental windows).
BATCH_1_ID = "batch_001_initial"
BATCH_2_ID = "batch_002_inc"
BATCH_3_ID = "batch_003_inc"

CUTOFF_1 = datetime(2026, 10, 31, 23, 59, 59)
CUTOFF_2 = datetime(2026, 11, 15, 23, 59, 59)
CUTOFF_3 = WINDOW_END

EXTRACTED_AT_1 = datetime(2026, 11, 1, 0, 5, 0)
EXTRACTED_AT_2 = datetime(2026, 11, 16, 0, 5, 0)
EXTRACTED_AT_3 = datetime(2026, 12, 1, 0, 5, 0)

CHANNELS: tuple[str, ...] = ("organic", "paid_social", "search", "referral", "partnership")
CHANNEL_WEIGHTS: tuple[float, ...] = (0.34, 0.28, 0.18, 0.12, 0.08)

PLATFORMS: tuple[str, ...] = ("ios", "android", "web")
PLATFORM_WEIGHTS: tuple[float, ...] = (0.50, 0.38, 0.12)

COUNTRIES: tuple[str, ...] = ("US", "BR", "GB", "CA", "DE", "AU", "FR")
COUNTRY_WEIGHTS: tuple[float, ...] = (0.44, 0.16, 0.12, 0.10, 0.07, 0.06, 0.05)
DIRTY_COUNTRIES: tuple[str | None, ...] = ("us", " br ", "gb", "ca ", "", "   ", None)

WORKOUT_TYPES: tuple[str, ...] = ("run", "strength", "yoga", "hiit", "cycling")
WORKOUT_WEIGHTS: tuple[float, ...] = (0.30, 0.28, 0.18, 0.14, 0.10)

PROVIDERS: tuple[str, ...] = ("stripe", "app_store", "google_play")
PROVIDER_WEIGHTS: tuple[float, ...] = (0.45, 0.35, 0.20)

APP_VERSIONS: tuple[str, ...] = ("2.1.0", "2.2.0", "2.3.1", "2.4.0", "2.5.0")
PAYWALL_VARIANTS: tuple[str, ...] = ("control", "annual_highlight", "social_proof")
SOURCE_SCREENS: tuple[str, ...] = ("home", "workout_complete", "profile", "push_promo")
CANCEL_REASONS: tuple[str, ...] = (
    "too_expensive",
    "not_using_enough",
    "switched_app",
    "injury_or_break",
    "payment_failed",
)

# Channel parameters: (activation_prob, retention_base, retention_decay, retention_floor)
CHANNEL_PROFILE: dict[str, tuple[float, float, float, float]] = {
    "referral": (0.52, 0.62, 0.45, 0.12),
    "organic": (0.40, 0.50, 0.52, 0.08),
    "partnership": (0.36, 0.46, 0.55, 0.07),
    "search": (0.30, 0.40, 0.60, 0.05),
    "paid_social": (0.22, 0.30, 0.72, 0.03),
}

# Monthly signup weights across the 18 months (2025-06 .. 2026-11):
# steady growth + January 2026 fitness spike + mid-year Jun/Jul 2026 dip.
MONTH_STARTS: tuple[datetime, ...] = (
    datetime(2025, 6, 1),
    datetime(2025, 7, 1),
    datetime(2025, 8, 1),
    datetime(2025, 9, 1),
    datetime(2025, 10, 1),
    datetime(2025, 11, 1),
    datetime(2025, 12, 1),
    datetime(2026, 1, 1),
    datetime(2026, 2, 1),
    datetime(2026, 3, 1),
    datetime(2026, 4, 1),
    datetime(2026, 5, 1),
    datetime(2026, 6, 1),
    datetime(2026, 7, 1),
    datetime(2026, 8, 1),
    datetime(2026, 9, 1),
    datetime(2026, 10, 1),
    datetime(2026, 11, 1),
)
MONTH_WEIGHTS: tuple[float, ...] = (
    0.85, 0.80, 0.92, 1.00, 1.05, 1.08, 1.12,  # 2025-06 .. 2025-12
    1.90,  # 2026-01 New Year spike
    1.30, 1.25, 1.22, 1.18,  # 2026-02 .. 2026-05
    0.92, 0.88,  # 2026-06 .. 2026-07 mid-year dip
    1.28, 1.40, 1.50, 1.62,  # 2026-08 .. 2026-11 growth
)

PLAN_PRICES: dict[str, Decimal] = {
    "premium_monthly": Decimal("9.99"),
    "premium_annual": Decimal("79.99"),
}


@dataclass(frozen=True)
class SyntheticDataset:
    """In-memory synthetic output for both 3-batch Parquet landing and PostgreSQL loading."""

    batches: dict[str, dict[str, pa.Table]]
    postgres_rows: dict[str, list[dict[str, Any]]]


def _det_uuid(rng: random.Random) -> str:
    """Generate a deterministic RFC 4122 v4 UUID string."""
    b = rng.getrandbits(128)
    b = (b & ~(0xF << 76)) | (0x4 << 76)
    b = (b & ~(0x3 << 62)) | (0x2 << 62)
    h = f"{b:032x}"
    return f"{h[:8]}-{h[8:12]}-{h[12:16]}-{h[16:20]}-{h[20:]}"


def _month_duration_seconds(idx: int) -> int:
    start = MONTH_STARTS[idx]
    end = MONTH_STARTS[idx + 1] if idx + 1 < len(MONTH_STARTS) else datetime(2026, 12, 1)
    return int((end - start).total_seconds()) - 1


def _app_version_for(ts: datetime) -> str:
    days = max(0, (ts - WINDOW_START).days)
    idx = min(len(APP_VERSIONS) - 1, days // 110)
    return APP_VERSIONS[idx]


def _clamp_ts(ts: datetime) -> datetime:
    return WINDOW_END if ts > WINDOW_END else ts


def _batch_bucket(ts: datetime) -> int:
    if ts <= CUTOFF_1:
        return 1
    if ts <= CUTOFF_2:
        return 2
    return 3


def _make_plans() -> list[dict[str, Any]]:
    return [
        {
            "id": "premium_monthly",
            "name": "Trailmint Premium Monthly",
            "billing_interval": "month",
            "price_usd": Decimal("9.99"),
            "trial_days": 7,
            "active": True,
            "updated_at": datetime(2025, 6, 1, 0, 0, 0),
        },
        {
            "id": "premium_annual",
            "name": "Trailmint Premium Annual",
            "billing_interval": "year",
            "price_usd": Decimal("79.99"),
            "trial_days": 7,
            "active": True,
            "updated_at": datetime(2025, 6, 1, 0, 0, 0),
        },
    ]


def _rows_to_columns(rows: list[dict[str, Any]], keys: tuple[str, ...]) -> dict[str, list[Any]]:
    cols: dict[str, list[Any]] = {k: [] for k in keys}
    for row in rows:
        for k in keys:
            cols[k].append(row[k])
    return cols


def generate_synthetic_dataset(
    *,
    seed: int = 42,
    scale: float = 1.0,
    pii_salt: str = DEV_PII_SALT,
) -> SyntheticDataset:
    """Generate the full deterministic Trailmint synthetic universe and 3 landing batches."""
    if scale <= 0:
        raise ValueError("scale must be positive")

    rng = random.Random(seed)
    # Dedicated RNG stream for additional retained-user sessions and session-level events
    # so funnel/cohort/subscription draws remain isolated and stable.
    extra_rng = random.Random(seed + 100_003)
    total_users = max(60, int(round(6000 * scale)))
    internal_users = max(5, int(round(40 * scale)))

    # Accumulators for final PostgreSQL state (latest version per PK).
    plans = _make_plans()
    users: list[dict[str, Any]] = []
    sessions: list[dict[str, Any]] = []
    workouts: list[dict[str, Any]] = []
    subscriptions: list[dict[str, Any]] = []
    payments: list[dict[str, Any]] = []
    raw_events: list[dict[str, Any]] = []

    # Earlier CDC snapshots for records that are mutated in incremental batches 2 or 3.
    # Keyed by batch number (1 or 2) -> table_name -> list of pre-mutation row snapshots.
    pre_update_snapshots: dict[int, dict[str, list[dict[str, Any]]]] = {
        1: {t: [] for t in TABLE_ORDER},
        2: {t: [] for t in TABLE_ORDER},
    }

    def add_event(
        *,
        user_id: str,
        session_id: str | None,
        event_name: str,
        event_ts: datetime,
        props: dict[str, str] | None = None,
        allow_double_send: bool = True,
        event_rng: random.Random | None = None,
    ) -> None:
        if event_ts > WINDOW_END:
            return
        r = event_rng if event_rng is not None else rng
        prop_dict = props or {}
        raw_events.append(
            {
                "user_id": user_id,
                "session_id": session_id,
                "event_name": event_name,
                "event_ts": event_ts,
                "properties": prop_dict,
                "created_at": _clamp_ts(event_ts + timedelta(seconds=r.randint(0, 3))),
            }
        )
        # Trap 1: SDK double-send (~1.5% of events duplicated within 0.2-1.8 seconds).
        if allow_double_send and r.random() < 0.015:
            dup_ts = _clamp_ts(event_ts + timedelta(milliseconds=r.randint(200, 1800)))
            raw_events.append(
                {
                    "user_id": user_id,
                    "session_id": session_id,
                    "event_name": event_name,
                    "event_ts": dup_ts,
                    "properties": prop_dict,
                    "created_at": _clamp_ts(dup_ts + timedelta(seconds=1)),
                }
            )

    def create_session(
        user_id: str,
        platform: str,
        started_at: datetime,
        duration_min: int,
        *,
        event_rng: random.Random | None = None,
    ) -> str:
        r = event_rng if event_rng is not None else rng
        sid = _det_uuid(r)
        ended_at = _clamp_ts(started_at + timedelta(minutes=duration_min)) if r.random() < 0.94 else None
        upd = ended_at or started_at
        sessions.append(
            {
                "id": sid,
                "user_id": user_id,
                "platform": platform,
                "app_version": _app_version_for(started_at),
                "started_at": started_at,
                "ended_at": ended_at,
                "updated_at": upd,
            }
        )
        add_event(
            user_id=user_id,
            session_id=sid,
            event_name="app_opened",
            event_ts=started_at,
            props={"source_screen": "home"},
            event_rng=r,
        )
        return sid

    def create_workout(
        user_id: str,
        session_id: str,
        started_at: datetime,
        force_complete: bool = False,
        *,
        event_rng: random.Random | None = None,
    ) -> bool:
        r = event_rng if event_rng is not None else rng
        wid = _det_uuid(r)
        wtype = r.choices(WORKOUT_TYPES, weights=WORKOUT_WEIGHTS, k=1)[0]
        completed = force_complete or (r.random() < 0.88)
        dur_sec = r.randint(600, 3600) if completed else r.randint(60, 480)
        calories = max(25, int(dur_sec * r.uniform(0.11, 0.22)))
        completed_at = _clamp_ts(started_at + timedelta(seconds=dur_sec)) if completed else None
        updated_at = completed_at or _clamp_ts(started_at + timedelta(seconds=dur_sec))

        workouts.append(
            {
                "id": wid,
                "user_id": user_id,
                "workout_type": wtype,
                "started_at": started_at,
                "completed_at": completed_at,
                "duration_seconds": dur_sec,
                "calories": calories,
                "updated_at": updated_at,
            }
        )
        add_event(
            user_id=user_id,
            session_id=session_id,
            event_name="workout_started",
            event_ts=_clamp_ts(started_at + timedelta(seconds=10)),
            props={"workout_type": wtype, "source_screen": "home"},
            event_rng=r,
        )
        if completed and completed_at is not None:
            add_event(
                user_id=user_id,
                session_id=session_id,
                event_name="workout_completed",
                event_ts=completed_at,
                props={"workout_type": wtype, "source_screen": "workout_complete"},
                event_rng=r,
            )
        return completed

    def simulate_subscription(
        *,
        user_id: str,
        platform: str,
        trial_start: datetime,
        is_reactivation: bool = False,
        prev_plan_id: str | None = None,
    ) -> tuple[datetime | None, bool]:
        """Simulate a single subscription lifecycle and return (canceled_at, converted_to_paid)."""
        if trial_start > WINDOW_END:
            return None, False

        sub_id = _det_uuid(rng)
        plan_id = (
            prev_plan_id
            if prev_plan_id is not None
            else ("premium_annual" if rng.random() < 0.25 else "premium_monthly")
        )
        provider = rng.choices(PROVIDERS, weights=PROVIDER_WEIGHTS, k=1)[0]
        variant = rng.choices(PAYWALL_VARIANTS, weights=(0.45, 0.35, 0.20), k=1)[0]

        trial_days = 0 if is_reactivation else 7
        trial_started_at: datetime | None = None if is_reactivation else trial_start
        trial_ends_at: datetime | None = None if is_reactivation else trial_start + timedelta(days=trial_days)

        sid = create_session(user_id, platform, max(WINDOW_START, trial_start - timedelta(minutes=2)), 10)
        add_event(
            user_id=user_id,
            session_id=sid,
            event_name="paywall_viewed",
            event_ts=max(WINDOW_START, trial_start - timedelta(seconds=45)),
            props={"paywall_variant": variant, "source_screen": "workout_complete", "plan_id": plan_id},
        )
        if not is_reactivation:
            add_event(
                user_id=user_id,
                session_id=sid,
                event_name="trial_started",
                event_ts=trial_start,
                props={"paywall_variant": variant, "plan_id": plan_id},
            )

        # Trial still running at WINDOW_END?
        if not is_reactivation and trial_ends_at is not None and trial_ends_at > WINDOW_END:
            subscriptions.append(
                {
                    "id": sub_id,
                    "user_id": user_id,
                    "plan_id": plan_id,
                    "status": "trialing",
                    "trial_started_at": trial_started_at,
                    "trial_ends_at": trial_ends_at,
                    "started_at": trial_start,
                    "current_period_start": trial_start,
                    "current_period_end": trial_ends_at,
                    "canceled_at": None,
                    "cancel_reason": None,
                    "updated_at": trial_start,
                }
            )
            return None, False

        converts = True if is_reactivation else (rng.random() < 0.45)
        if not converts:
            assert trial_ends_at is not None
            end_ts = _clamp_ts(trial_ends_at)
            # Capture pre-update snapshot if trial started in batch 1 and expired in batch 2/3.
            if _batch_bucket(trial_start) < _batch_bucket(end_ts):
                pre_update_snapshots[_batch_bucket(trial_start)]["subscriptions"].append(
                    {
                        "id": sub_id,
                        "user_id": user_id,
                        "plan_id": plan_id,
                        "status": "trialing",
                        "trial_started_at": trial_started_at,
                        "trial_ends_at": trial_ends_at,
                        "started_at": trial_start,
                        "current_period_start": trial_start,
                        "current_period_end": trial_ends_at,
                        "canceled_at": None,
                        "cancel_reason": None,
                        "updated_at": trial_start,
                    }
                )
            subscriptions.append(
                {
                    "id": sub_id,
                    "user_id": user_id,
                    "plan_id": plan_id,
                    "status": "expired",
                    "trial_started_at": trial_started_at,
                    "trial_ends_at": trial_ends_at,
                    "started_at": trial_start,
                    "current_period_start": trial_start,
                    "current_period_end": trial_ends_at,
                    "canceled_at": None,
                    "cancel_reason": None,
                    "updated_at": end_ts,
                }
            )
            return None, False

        paid_start = trial_start if is_reactivation else (trial_ends_at or trial_start)
        period_days = 365 if plan_id == "premium_annual" else 30
        cur_start = paid_start
        cur_end = cur_start + timedelta(days=period_days)
        status = "active"
        canceled_at: datetime | None = None
        cancel_reason: str | None = None
        last_updated = paid_start

        if not is_reactivation and _batch_bucket(trial_start) < _batch_bucket(paid_start):
            pre_update_snapshots[_batch_bucket(trial_start)]["subscriptions"].append(
                {
                    "id": sub_id,
                    "user_id": user_id,
                    "plan_id": plan_id,
                    "status": "trialing",
                    "trial_started_at": trial_started_at,
                    "trial_ends_at": trial_ends_at,
                    "started_at": trial_start,
                    "current_period_start": trial_start,
                    "current_period_end": trial_ends_at,
                    "canceled_at": None,
                    "cancel_reason": None,
                    "updated_at": trial_start,
                }
            )

        add_event(
            user_id=user_id,
            session_id=None,
            event_name="subscription_started",
            event_ts=paid_start,
            props={"plan_id": plan_id, "paywall_variant": variant},
        )

        cycle = 0
        while cur_start <= WINDOW_END:
            amount = PLAN_PRICES[plan_id]
            pay_id = _det_uuid(rng)
            payment_failed = rng.random() < 0.03
            if payment_failed:
                payments.append(
                    {
                        "id": pay_id,
                        "subscription_id": sub_id,
                        "user_id": user_id,
                        "amount_usd": amount,
                        "status": "failed",
                        "paid_at": cur_start,
                        "provider": provider,
                        "updated_at": cur_start,
                    }
                )
                retry_ts = cur_start + timedelta(days=2)
                if retry_ts <= WINDOW_END and rng.random() < 0.70:
                    payments.append(
                        {
                            "id": _det_uuid(rng),
                            "subscription_id": sub_id,
                            "user_id": user_id,
                            "amount_usd": amount,
                            "status": "succeeded",
                            "paid_at": retry_ts,
                            "provider": provider,
                            "updated_at": retry_ts,
                        }
                    )
                    last_updated = retry_ts
                else:
                    status = "past_due" if cur_end > WINDOW_END else "canceled"
                    canceled_at = None if status == "past_due" else _clamp_ts(retry_ts)
                    cancel_reason = None if status == "past_due" else "payment_failed"
                    last_updated = _clamp_ts(retry_ts)
                    if canceled_at is not None:
                        add_event(
                            user_id=user_id,
                            session_id=None,
                            event_name="subscription_canceled",
                            event_ts=canceled_at,
                            props={"plan_id": plan_id},
                        )
                    break
            else:
                refunded = rng.random() < 0.01
                pay_upd = _clamp_ts(cur_start + timedelta(days=3)) if refunded else cur_start
                if refunded and _batch_bucket(cur_start) < _batch_bucket(pay_upd):
                    pre_update_snapshots[_batch_bucket(cur_start)]["payments"].append(
                        {
                            "id": pay_id,
                            "subscription_id": sub_id,
                            "user_id": user_id,
                            "amount_usd": amount,
                            "status": "succeeded",
                            "paid_at": cur_start,
                            "provider": provider,
                            "updated_at": cur_start,
                        }
                    )
                payments.append(
                    {
                        "id": pay_id,
                        "subscription_id": sub_id,
                        "user_id": user_id,
                        "amount_usd": amount,
                        "status": "refunded" if refunded else "succeeded",
                        "paid_at": cur_start,
                        "provider": provider,
                        "updated_at": pay_upd,
                    }
                )
                last_updated = cur_start

            if cycle > 0:
                add_event(
                    user_id=user_id,
                    session_id=None,
                    event_name="subscription_renewed",
                    event_ts=cur_start,
                    props={"plan_id": plan_id},
                )

            # Decide churn before next billing cycle.
            churn_prob = 0.15 if plan_id == "premium_annual" else 0.06
            if cur_end <= WINDOW_END and rng.random() < churn_prob:
                cancel_ts = cur_start + timedelta(days=rng.randint(3, max(4, period_days - 2)))
                if cancel_ts <= WINDOW_END:
                    prev_bucket = _batch_bucket(last_updated)
                    cur_bucket = _batch_bucket(cancel_ts)
                    if prev_bucket < cur_bucket:
                        pre_update_snapshots[prev_bucket]["subscriptions"].append(
                            {
                                "id": sub_id,
                                "user_id": user_id,
                                "plan_id": plan_id,
                                "status": "active",
                                "trial_started_at": trial_started_at,
                                "trial_ends_at": trial_ends_at,
                                "started_at": paid_start,
                                "current_period_start": cur_start,
                                "current_period_end": cur_end,
                                "canceled_at": None,
                                "cancel_reason": None,
                                "updated_at": last_updated,
                            }
                        )
                    status = "canceled"
                    canceled_at = cancel_ts
                    cancel_reason = rng.choice(CANCEL_REASONS[:4])
                    last_updated = cancel_ts
                    add_event(
                        user_id=user_id,
                        session_id=None,
                        event_name="subscription_canceled",
                        event_ts=cancel_ts,
                        props={"plan_id": plan_id},
                    )
                    break

            next_start = cur_end
            if next_start > WINDOW_END:
                break

            # Capture CDC snapshot before rolling into a later batch's renewal period.
            prev_bucket = _batch_bucket(last_updated)
            next_bucket = _batch_bucket(next_start)
            if prev_bucket < next_bucket:
                pre_update_snapshots[prev_bucket]["subscriptions"].append(
                    {
                        "id": sub_id,
                        "user_id": user_id,
                        "plan_id": plan_id,
                        "status": "active",
                        "trial_started_at": trial_started_at,
                        "trial_ends_at": trial_ends_at,
                        "started_at": paid_start,
                        "current_period_start": cur_start,
                        "current_period_end": cur_end,
                        "canceled_at": None,
                        "cancel_reason": None,
                        "updated_at": last_updated,
                    }
                )

            # Occasional plan switches (monthly <-> annual) so MRR has both expansion and contraction.
            if cycle >= 1 and rng.random() < 0.04:
                plan_id = "premium_annual" if plan_id == "premium_monthly" else "premium_monthly"
                period_days = 365 if plan_id == "premium_annual" else 30

            cur_start = next_start
            cur_end = cur_start + timedelta(days=period_days)
            cycle += 1

        subscriptions.append(
            {
                "id": sub_id,
                "user_id": user_id,
                "plan_id": plan_id,
                "status": status,
                "trial_started_at": trial_started_at,
                "trial_ends_at": trial_ends_at,
                "started_at": paid_start,
                "current_period_start": cur_start,
                "current_period_end": cur_end,
                "canceled_at": canceled_at,
                "cancel_reason": cancel_reason,
                "updated_at": last_updated,
            }
        )
        return canceled_at, True

    # Generate users + their behavioral and subscription timelines.
    for idx in range(total_users):
        uid = _det_uuid(rng)
        is_internal = idx < internal_users
        m_idx = rng.choices(range(len(MONTH_STARTS)), weights=MONTH_WEIGHTS, k=1)[0]
        created_at = MONTH_STARTS[m_idx] + timedelta(seconds=rng.randint(0, _month_duration_seconds(m_idx)))

        platform = rng.choices(PLATFORMS, weights=PLATFORM_WEIGHTS, k=1)[0]
        channel = "organic" if is_internal else rng.choices(CHANNELS, weights=CHANNEL_WEIGHTS, k=1)[0]
        marketing_opt_in = rng.random() < 0.58
        birth_year = rng.randint(1968, 2006) if rng.random() < 0.85 else None

        # Trap 4: ~4% dirty country codes (lower-case, padded, blank, or null).
        country_code = (
            rng.choice(DIRTY_COUNTRIES)
            if rng.random() < 0.04
            else rng.choices(COUNTRIES, weights=COUNTRY_WEIGHTS, k=1)[0]
        )

        # Trap 5: internal QA/test accounts with @stridely.test email domain.
        if is_internal:
            email = f"qa.tester.{idx:04d}@stridely.test"
        else:
            domain = rng.choices(("gmail.com", "outlook.com", "icloud.com", "trailmint.example"), (50, 22, 18, 10))[0]
            email = f"user.{idx:05d}@{domain}"

        # Trap 3: ~2.5% soft-deleted users.
        deleted_at: datetime | None = None
        updated_at = created_at
        if not is_internal and rng.random() < 0.025 and (WINDOW_END - created_at).days >= 14:
            del_days = rng.randint(14, min(180, (WINDOW_END - created_at).days))
            deleted_at = _clamp_ts(created_at + timedelta(days=del_days, hours=rng.randint(1, 20)))
            updated_at = deleted_at
            if _batch_bucket(created_at) < _batch_bucket(deleted_at):
                pre_update_snapshots[_batch_bucket(created_at)]["users"].append(
                    {
                        "id": uid,
                        "email": email,
                        "created_at": created_at,
                        "updated_at": created_at,
                        "country_code": country_code,
                        "signup_platform": platform,
                        "acquisition_channel": channel,
                        "marketing_opt_in": marketing_opt_in,
                        "birth_year": birth_year,
                        "deleted_at": None,
                    }
                )

        users.append(
            {
                "id": uid,
                "email": email,
                "created_at": created_at,
                "updated_at": updated_at,
                "country_code": country_code,
                "signup_platform": platform,
                "acquisition_channel": channel,
                "marketing_opt_in": marketing_opt_in,
                "birth_year": birth_year,
                "deleted_at": deleted_at,
            }
        )

        user_end = deleted_at if deleted_at is not None else WINDOW_END

        # Day-0 signup & onboarding session.
        s0 = create_session(uid, platform, created_at, rng.randint(4, 18))
        if rng.random() < 0.86:
            add_event(
                user_id=uid,
                session_id=s0,
                event_name="onboarding_started",
                event_ts=_clamp_ts(created_at + timedelta(seconds=25)),
                props={"source_screen": "home"},
            )
            if rng.random() < (0.70 / 0.86):
                add_event(
                    user_id=uid,
                    session_id=s0,
                    event_name="onboarding_completed",
                    event_ts=_clamp_ts(created_at + timedelta(minutes=2)),
                    props={"source_screen": "home"},
                )
                if rng.random() < 0.82:
                    add_event(
                        user_id=uid,
                        session_id=s0,
                        event_name="goal_set",
                        event_ts=_clamp_ts(created_at + timedelta(minutes=3)),
                        props={"source_screen": "profile"},
                    )

        act_prob, ret_base, ret_decay, ret_floor = CHANNEL_PROFILE[channel]
        will_activate = rng.random() < act_prob

        # Week-0 workouts: activated users complete >=3 workouts within 7 days of signup.
        if will_activate and (user_end - created_at).days >= 6:
            n_w0 = rng.choices((3, 4, 5), weights=(0.60, 0.28, 0.12), k=1)[0]
            for w_i in range(n_w0):
                offset_h = int((w_i + 1) * (140 / n_w0)) + rng.randint(-6, 6)
                w_ts = created_at + timedelta(hours=max(1, min(162, offset_h)))
                if w_ts <= user_end:
                    sid = create_session(uid, platform, w_ts, rng.randint(15, 50))
                    create_workout(uid, sid, w_ts, force_complete=True)
                    notif_ts = w_ts + timedelta(seconds=25)
                    if notif_ts <= user_end and extra_rng.random() < 0.40:
                        add_event(
                            user_id=uid,
                            session_id=sid,
                            event_name="notification_opened",
                            event_ts=notif_ts,
                            props={"source_screen": "push_promo"},
                            event_rng=extra_rng,
                        )
                    resume_ts = w_ts + timedelta(minutes=extra_rng.randint(5, 12))
                    if resume_ts <= user_end and extra_rng.random() < 0.45:
                        add_event(
                            user_id=uid,
                            session_id=sid,
                            event_name="app_opened",
                            event_ts=resume_ts,
                            props={"source_screen": "home"},
                            event_rng=extra_rng,
                        )
        else:
            n_w0 = rng.choices((0, 1, 2), weights=(0.55, 0.30, 0.15), k=1)[0]
            for w_i in range(n_w0):
                w_ts = created_at + timedelta(hours=rng.randint(2, 150) + w_i * 12)
                if w_ts <= user_end:
                    sid = create_session(uid, platform, w_ts, rng.randint(10, 35))
                    create_workout(uid, sid, w_ts, force_complete=False)
                    notif_ts = w_ts + timedelta(seconds=25)
                    if notif_ts <= user_end and extra_rng.random() < 0.40:
                        add_event(
                            user_id=uid,
                            session_id=sid,
                            event_name="notification_opened",
                            event_ts=notif_ts,
                            props={"source_screen": "push_promo"},
                            event_rng=extra_rng,
                        )
                    resume_ts = w_ts + timedelta(minutes=extra_rng.randint(5, 12))
                    if resume_ts <= user_end and extra_rng.random() < 0.45:
                        add_event(
                            user_id=uid,
                            session_id=sid,
                            event_name="app_opened",
                            event_ts=resume_ts,
                            props={"source_screen": "home"},
                            event_rng=extra_rng,
                        )

        # Subscription journey (~18% of activated + ~2% of non-activated start trial).
        starts_trial = (will_activate and rng.random() < 0.18) or (not will_activate and rng.random() < 0.02)
        is_paid = False
        if starts_trial and not is_internal:
            trial_ts = created_at + timedelta(days=rng.randint(5, 25), hours=rng.randint(1, 20))
            if trial_ts <= user_end:
                canceled_at, is_paid = simulate_subscription(
                    user_id=uid,
                    platform=platform,
                    trial_start=trial_ts,
                )
                # ~12% of churned subscribers reactivate 45-120 days later.
                if canceled_at is not None and rng.random() < 0.12:
                    react_ts = canceled_at + timedelta(days=rng.randint(45, 120))
                    if react_ts <= user_end:
                        simulate_subscription(
                            user_id=uid,
                            platform=platform,
                            trial_start=react_ts,
                            is_reactivation=True,
                        )

        # Ongoing weekly retention activity (weeks 1..N).
        max_weeks = min(78, max(0, (user_end - created_at).days // 7))
        boost = (1.45 if will_activate else 0.72) * (1.65 if is_paid else 1.0)
        for week in range(1, max_weeks + 1):
            p_week = min(0.88, max(ret_floor, ret_base * ((week + 1) ** (-ret_decay))) * boost)
            if rng.random() >= p_week:
                continue

            n_sess = 2 if (is_paid and rng.random() < 0.55) else (2 if rng.random() < 0.30 else 1)
            for _ in range(n_sess):
                sess_ts = created_at + timedelta(
                    days=week * 7 + rng.randint(0, 6),
                    hours=rng.randint(6, 22),
                    minutes=rng.randint(0, 59),
                )
                if sess_ts > user_end:
                    continue
                sid = create_session(uid, platform, sess_ts, rng.randint(8, 45))
                if rng.random() < 0.72:
                    create_workout(uid, sid, sess_ts)
                if rng.random() < 0.22:
                    add_event(
                        user_id=uid,
                        session_id=sid,
                        event_name="notification_opened",
                        event_ts=_clamp_ts(sess_ts + timedelta(seconds=15)),
                        props={"source_screen": "push_promo"},
                    )
                if rng.random() < 0.08:
                    add_event(
                        user_id=uid,
                        session_id=sid,
                        event_name="friend_invited",
                        event_ts=_clamp_ts(sess_ts + timedelta(minutes=3)),
                        props={"source_screen": "profile"},
                    )
                if not is_paid and rng.random() < 0.10:
                    add_event(
                        user_id=uid,
                        session_id=sid,
                        event_name="paywall_viewed",
                        event_ts=_clamp_ts(sess_ts + timedelta(minutes=2)),
                        props={
                            "paywall_variant": rng.choice(PAYWALL_VARIANTS),
                            "source_screen": "home",
                            "plan_id": "premium_monthly",
                        },
                    )
                # Realistic additional session-level interactions (isolated RNG stream).
                resume_ts = sess_ts + timedelta(minutes=extra_rng.randint(2, 10))
                if resume_ts <= user_end and extra_rng.random() < 0.60:
                    add_event(
                        user_id=uid,
                        session_id=sid,
                        event_name="app_opened",
                        event_ts=resume_ts,
                        props={"source_screen": "home"},
                        event_rng=extra_rng,
                    )
                notif2_ts = sess_ts + timedelta(minutes=1)
                if notif2_ts <= user_end and extra_rng.random() < 0.35:
                    add_event(
                        user_id=uid,
                        session_id=sid,
                        event_name="notification_opened",
                        event_ts=notif2_ts,
                        props={"source_screen": "push_promo"},
                        event_rng=extra_rng,
                    )
                goal_ts = sess_ts + timedelta(seconds=90)
                if goal_ts <= user_end and extra_rng.random() < 0.20:
                    add_event(
                        user_id=uid,
                        session_id=sid,
                        event_name="goal_set",
                        event_ts=goal_ts,
                        props={"source_screen": "profile"},
                        event_rng=extra_rng,
                    )
                pw2_ts = sess_ts + timedelta(minutes=4)
                if not is_paid and pw2_ts <= user_end and extra_rng.random() < 0.18:
                    add_event(
                        user_id=uid,
                        session_id=sid,
                        event_name="paywall_viewed",
                        event_ts=pw2_ts,
                        props={
                            "paywall_variant": extra_rng.choice(PAYWALL_VARIANTS),
                            "source_screen": "workout_complete",
                            "plan_id": "premium_annual",
                        },
                        event_rng=extra_rng,
                    )

            # Additional weekly sessions for retained users (typical 2-4 sessions/active week).
            if is_paid:
                extra_n_sess = extra_rng.choices((1, 2, 3), weights=(0.25, 0.45, 0.30), k=1)[0]
            elif will_activate:
                extra_n_sess = extra_rng.choices((1, 2, 3), weights=(0.40, 0.42, 0.18), k=1)[0]
            else:
                extra_n_sess = extra_rng.choices((0, 1, 2), weights=(0.20, 0.55, 0.25), k=1)[0]

            for _ in range(extra_n_sess):
                # Start day offset at 1 during week 1 so day-7 calendar-day activation stays unaffected.
                day_offset = extra_rng.randint(1 if week == 1 else 0, 6)
                e_sess_ts = created_at + timedelta(
                    days=week * 7 + day_offset,
                    hours=extra_rng.randint(6, 22),
                    minutes=extra_rng.randint(0, 59),
                )
                if e_sess_ts > user_end:
                    continue
                e_sid = create_session(
                    uid,
                    platform,
                    e_sess_ts,
                    extra_rng.randint(8, 45),
                    event_rng=extra_rng,
                )
                if extra_rng.random() < 0.62:
                    create_workout(uid, e_sid, e_sess_ts, event_rng=extra_rng)
                e_resume_ts = e_sess_ts + timedelta(minutes=extra_rng.randint(2, 10))
                if e_resume_ts <= user_end and extra_rng.random() < 0.60:
                    add_event(
                        user_id=uid,
                        session_id=e_sid,
                        event_name="app_opened",
                        event_ts=e_resume_ts,
                        props={"source_screen": "home"},
                        event_rng=extra_rng,
                    )
                e_notif_ts = e_sess_ts + timedelta(seconds=20)
                if e_notif_ts <= user_end and extra_rng.random() < 0.48:
                    add_event(
                        user_id=uid,
                        session_id=e_sid,
                        event_name="notification_opened",
                        event_ts=e_notif_ts,
                        props={"source_screen": "push_promo"},
                        event_rng=extra_rng,
                    )
                e_goal_ts = e_sess_ts + timedelta(seconds=90)
                if e_goal_ts <= user_end and extra_rng.random() < 0.18:
                    add_event(
                        user_id=uid,
                        session_id=e_sid,
                        event_name="goal_set",
                        event_ts=e_goal_ts,
                        props={"source_screen": "profile"},
                        event_rng=extra_rng,
                    )
                e_invite_ts = e_sess_ts + timedelta(minutes=3)
                if e_invite_ts <= user_end and extra_rng.random() < 0.10:
                    add_event(
                        user_id=uid,
                        session_id=e_sid,
                        event_name="friend_invited",
                        event_ts=e_invite_ts,
                        props={"source_screen": "profile"},
                        event_rng=extra_rng,
                    )
                e_pw_ts = e_sess_ts + timedelta(minutes=2)
                if not is_paid and e_pw_ts <= user_end and extra_rng.random() < 0.24:
                    add_event(
                        user_id=uid,
                        session_id=e_sid,
                        event_name="paywall_viewed",
                        event_ts=e_pw_ts,
                        props={
                            "paywall_variant": extra_rng.choice(PAYWALL_VARIANTS),
                            "source_screen": "home",
                            "plan_id": "premium_monthly",
                        },
                        event_rng=extra_rng,
                    )

    # Guarantee at least a few cross-batch updates (even at small scale=0.05) so Trap 2
    # is always observable in both unit tests and CI runs.
    _inject_guaranteed_incremental_updates(users, subscriptions, plans, pre_update_snapshots)

    # Sort events chronologically and assign strictly increasing bigint IDs (1..N).
    raw_events.sort(key=lambda e: (e["event_ts"], e["user_id"], e["event_name"]))
    events: list[dict[str, Any]] = []
    for eid, ev in enumerate(raw_events, start=1):
        ev_with_id = {"id": eid, **ev}
        events.append(ev_with_id)

    postgres_rows: dict[str, list[dict[str, Any]]] = {
        "plans": plans,
        "users": users,
        "sessions": sessions,
        "workouts": workouts,
        "subscriptions": subscriptions,
        "payments": payments,
        "events": events,
    }

    batches = _build_landing_batches(postgres_rows, pre_update_snapshots, pii_salt=pii_salt)
    return SyntheticDataset(batches=batches, postgres_rows=postgres_rows)


def _inject_guaranteed_incremental_updates(
    users: list[dict[str, Any]],
    subscriptions: list[dict[str, Any]],
    plans: list[dict[str, Any]],
    pre_update_snapshots: dict[int, dict[str, list[dict[str, Any]]]],
) -> None:
    """Guarantee late CDC updates in batches 2 and 3 across users, subscriptions, and plans."""
    # Update one plan's updated_at in batch 2 while keeping its earlier version in batch 1.
    pre_update_snapshots[1]["plans"].append(dict(plans[0]))
    plans[0]["updated_at"] = datetime(2026, 11, 5, 12, 0, 0)

    # Ensure at least 2 early users have an updated version in batch 2 and batch 3.
    early_users = [u for u in users if u["updated_at"] <= CUTOFF_1 and u["deleted_at"] is None]
    if len(early_users) >= 2:
        u1 = early_users[0]
        pre_update_snapshots[1]["users"].append(dict(u1))
        u1["marketing_opt_in"] = not u1["marketing_opt_in"]
        u1["updated_at"] = datetime(2026, 11, 8, 10, 30, 0)

        u2 = early_users[1]
        pre_update_snapshots[1]["users"].append(dict(u2))
        u2["deleted_at"] = datetime(2026, 11, 22, 14, 15, 0)
        u2["updated_at"] = datetime(2026, 11, 22, 14, 15, 0)

    # Ensure at least 2 early subscriptions have late updates in batch 2 and batch 3.
    early_subs = [s for s in subscriptions if s["updated_at"] <= CUTOFF_1 and s["status"] == "active"]
    if len(early_subs) >= 2:
        s1 = early_subs[0]
        pre_update_snapshots[1]["subscriptions"].append(dict(s1))
        s1["updated_at"] = datetime(2026, 11, 10, 9, 0, 0)

        s2 = early_subs[1]
        pre_update_snapshots[1]["subscriptions"].append(dict(s2))
        s2["status"] = "canceled"
        s2["canceled_at"] = datetime(2026, 11, 25, 16, 45, 0)
        s2["cancel_reason"] = "not_using_enough"
        s2["updated_at"] = datetime(2026, 11, 25, 16, 45, 0)


def _land_user_row(row: dict[str, Any], pii_salt: str) -> dict[str, Any]:
    return {
        "id": row["id"],
        "email_sha256": hash_email(row["email"], pii_salt),
        "email_domain": extract_email_domain(row["email"]),
        "created_at": row["created_at"],
        "updated_at": row["updated_at"],
        "country_code": row["country_code"],
        "signup_platform": row["signup_platform"],
        "acquisition_channel": row["acquisition_channel"],
        "marketing_opt_in": row["marketing_opt_in"],
        "birth_year": row["birth_year"],
        "deleted_at": row["deleted_at"],
    }


def _land_event_row(row: dict[str, Any]) -> dict[str, Any]:
    props = row["properties"]
    return {
        "id": row["id"],
        "user_id": row["user_id"],
        "session_id": row["session_id"],
        "event_name": row["event_name"],
        "event_ts": row["event_ts"],
        "workout_type": props.get("workout_type"),
        "paywall_variant": props.get("paywall_variant"),
        "source_screen": props.get("source_screen"),
        "plan_id": props.get("plan_id"),
        "properties_json": json.dumps(props, sort_keys=True, separators=(",", ":")),
        "created_at": row["created_at"],
    }


def _build_landing_batches(
    postgres_rows: dict[str, list[dict[str, Any]]],
    pre_update_snapshots: dict[int, dict[str, list[dict[str, Any]]]],
    *,
    pii_salt: str,
) -> dict[str, dict[str, pa.Table]]:
    """Split generated data into 3 immutable landing batches (initial + 2 incremental)."""
    batch_meta = (
        (1, BATCH_1_ID, EXTRACTED_AT_1),
        (2, BATCH_2_ID, EXTRACTED_AT_2),
        (3, BATCH_3_ID, EXTRACTED_AT_3),
    )
    bucket_rows: dict[int, dict[str, list[dict[str, Any]]]] = {
        1: {t: [] for t in TABLE_ORDER},
        2: {t: [] for t in TABLE_ORDER},
        3: {t: [] for t in TABLE_ORDER},
    }

    # Place pre-mutation snapshots into their originating batches.
    for b_num in (1, 2):
        for table_name in TABLE_ORDER:
            for snap in pre_update_snapshots[b_num][table_name]:
                bucket_rows[b_num][table_name].append(snap)

    # Partition latest rows into batches by updated_at (or event_ts for append-only events).
    for table_name in TABLE_ORDER:
        ts_field = "event_ts" if table_name == "events" else "updated_at"
        for row in postgres_rows[table_name]:
            b_num = _batch_bucket(row[ts_field])
            bucket_rows[b_num][table_name].append(row)

    # Simulate the 10-minute overlap window on mutable tables by re-emitting up to 5
    # tail rows from batch 1 into batch 2 and from batch 2 into batch 3.
    for table_name in TABLE_ORDER:
        if table_name == "events":
            continue
        for src_b, dst_b in ((1, 2), (2, 3)):
            src_list = bucket_rows[src_b][table_name]
            if src_list:
                tail = sorted(src_list, key=lambda r: (r["updated_at"], r["id"]))[-min(5, len(src_list)) :]
                existing_ids = {r["id"] for r in bucket_rows[dst_b][table_name]}
                for row in tail:
                    if row["id"] not in existing_ids:
                        bucket_rows[dst_b][table_name].append(dict(row))

    # Materialize schema-validated PyArrow tables per batch.
    result: dict[str, dict[str, pa.Table]] = {}
    for b_num, batch_id, ext_at in batch_meta:
        batch_tables: dict[str, pa.Table] = {}
        for table_name in TABLE_ORDER:
            raw_list = bucket_rows[b_num][table_name]
            if table_name == "users":
                landed = [_land_user_row(r, pii_salt) for r in raw_list]
            elif table_name == "events":
                landed = [_land_event_row(r) for r in raw_list]
            else:
                landed = raw_list

            data_keys = tuple(f.name for f in SCHEMAS[table_name] if f.name not in {"_extracted_at", "_batch_id"})
            cols = _rows_to_columns(landed, data_keys)
            batch_tables[table_name] = columns_to_arrow_table(
                table_name,
                cols,
                extracted_at=ext_at,
                batch_id=batch_id,
            )
        result[batch_id] = batch_tables

    return result


def write_synthetic_landing(
    landing_dir: Path | str,
    *,
    seed: int = 42,
    scale: float = 1.0,
    pii_salt: str = DEV_PII_SALT,
    source_name: str = SOURCE_NAME,
    clean: bool = True,
) -> dict[str, int]:
    """Generate synthetic Trailmint data and write 3 Parquet batches per table to local landing."""
    landing = LocalLanding(landing_dir, source_name=source_name)
    source_root = landing.base_dir / source_name
    if clean and source_root.exists():
        shutil.rmtree(source_root)

    dataset = generate_synthetic_dataset(seed=seed, scale=scale, pii_salt=pii_salt)
    totals: dict[str, int] = {t: 0 for t in TABLE_ORDER}

    for batch_id, tables in dataset.batches.items():
        for table_name, arrow_table in tables.items():
            if arrow_table.num_rows > 0:
                landing.write_table(table_name, arrow_table, batch_id)
                totals[table_name] += arrow_table.num_rows

    return totals
