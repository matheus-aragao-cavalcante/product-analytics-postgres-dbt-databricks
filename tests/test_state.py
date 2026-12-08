"""Tests for per-table JSON watermark persistence and overlap window math."""

from __future__ import annotations

from datetime import datetime
from pathlib import Path

from ingestion.state import Watermark, WatermarkStore


def test_watermark_round_trip_updated_at_and_overlap(state_dir: Path) -> None:
    store = WatermarkStore(state_dir)
    assert store.get("users") is None
    assert store.effective_cursor_start("users", overlap_minutes=10) is None

    wm = Watermark(
        table="users",
        cursor_column="updated_at",
        cursor_value="2026-11-10T12:30:00",
        last_id="11111111-1111-4111-8111-111111111111",
        last_batch_id="batch_001",
        last_extracted_at="2026-11-10T12:35:00",
        rows_extracted=420,
    )
    saved_path = store.set(wm)
    assert saved_path.exists()
    assert store.get("users") == wm

    # 10-minute overlap subtracts 10 minutes from saved updated_at watermark.
    assert store.effective_cursor_start("users", overlap_minutes=10) == datetime(2026, 11, 10, 12, 20, 0)
    assert store.effective_cursor_start("users", overlap_minutes=0) == datetime(2026, 11, 10, 12, 30, 0)


def test_watermark_round_trip_events_id_hwm_no_overlap(state_dir: Path) -> None:
    store = WatermarkStore(state_dir)
    wm = Watermark(
        table="events",
        cursor_column="id",
        cursor_value=50_000,
        last_id="50000",
        last_batch_id="batch_001",
        last_extracted_at="2026-11-10T12:35:00",
        rows_extracted=50_000,
    )
    store.set(wm)

    reloaded = store.get("events")
    assert reloaded == wm
    # Append-only events without max_created_at fall back to an exact integer id high-water mark.
    assert store.effective_cursor_start("events", overlap_minutes=10) == 50_000
    assert store.effective_overlap_start("events", overlap_minutes=10) is None


def test_watermark_events_max_created_at_overlap_and_backward_compat(state_dir: Path) -> None:
    store = WatermarkStore(state_dir)

    # Legacy JSON without max_created_at loads cleanly with max_created_at=None.
    legacy = Watermark.from_dict(
        {
            "table": "events",
            "cursor_column": "id",
            "cursor_value": 100,
            "last_id": "100",
            "rows_extracted": 100,
        }
    )
    assert legacy.max_created_at is None

    wm = Watermark(
        table="events",
        cursor_column="id",
        cursor_value=50_000,
        last_id="50000",
        last_batch_id="batch_001",
        last_extracted_at="2026-11-10T12:35:00",
        rows_extracted=50_000,
        max_created_at="2026-11-10T12:30:00",
    )
    store.set(wm)
    reloaded = store.get("events")
    assert reloaded == wm
    assert store.effective_cursor_start("events", overlap_minutes=10) == 50_000
    assert store.effective_overlap_start("events", overlap_minutes=10) == datetime(2026, 11, 10, 12, 20, 0)
    assert store.effective_overlap_start("events", overlap_minutes=0) == datetime(2026, 11, 10, 12, 30, 0)


def test_watermark_load_all_and_atomic_overwrite(state_dir: Path) -> None:
    store = WatermarkStore(state_dir)
    wm1 = Watermark(table="plans", cursor_column="updated_at", cursor_value="2026-10-01T00:00:00", rows_extracted=2)
    wm2 = Watermark(table="plans", cursor_column="updated_at", cursor_value="2026-11-05T12:00:00", rows_extracted=1)
    wm_ev = Watermark(table="events", cursor_column="id", cursor_value=123, rows_extracted=123)

    store.set(wm1)
    store.set(wm2)
    store.set(wm_ev)

    all_wms = store.load_all()
    assert set(all_wms) == {"plans", "events"}
    assert all_wms["plans"] == wm2
    assert all_wms["events"] == wm_ev
