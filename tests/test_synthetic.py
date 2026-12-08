"""Tests for synthetic Trailmint data determinism, 3-batch landing, and data-quality traps."""

from __future__ import annotations

from collections import defaultdict
from datetime import datetime
from pathlib import Path

import pyarrow.parquet as pq

from ingestion.landing import LocalLanding
from ingestion.schemas import SCHEMAS, TABLE_ORDER
from ingestion.synthetic import (
    BATCH_1_ID,
    BATCH_2_ID,
    BATCH_3_ID,
    generate_synthetic_dataset,
    write_synthetic_landing,
)


def test_synthetic_generation_is_deterministic() -> None:
    ds1 = generate_synthetic_dataset(seed=42, scale=0.05)
    ds2 = generate_synthetic_dataset(seed=42, scale=0.05)

    assert list(ds1.batches) == [BATCH_1_ID, BATCH_2_ID, BATCH_3_ID]
    assert list(ds2.batches) == [BATCH_1_ID, BATCH_2_ID, BATCH_3_ID]

    for batch_id in (BATCH_1_ID, BATCH_2_ID, BATCH_3_ID):
        for table_name in TABLE_ORDER:
            t1 = ds1.batches[batch_id][table_name]
            t2 = ds2.batches[batch_id][table_name]
            assert t1.schema.equals(SCHEMAS[table_name])
            assert t1.equals(t2), f"Non-deterministic output in {batch_id}/{table_name}"


def test_write_synthetic_landing_emits_three_batches_and_traps(landing_dir: Path) -> None:
    totals = write_synthetic_landing(landing_dir, seed=42, scale=0.1)
    local = LocalLanding(landing_dir)

    for table_name in TABLE_ORDER:
        assert totals[table_name] > 0, f"{table_name} has 0 rows"
        files = local.list_files(table_name)
        assert len(files) >= 2, f"{table_name} should span multiple landing batches"
        for path in files:
            tbl = pq.read_table(path)
            assert tbl.schema.equals(SCHEMAS[table_name])

    # Default scale=1.0 targets ~6,000 users and ~300,000 events (so scale=0.1 -> ~600 users, ~30k events).
    assert 22_000 <= totals["events"] <= 40_000, f"Expected ~30k events at scale=0.1, got {totals['events']}"

    # Verify users traps: no raw email, internal @stridely.test accounts, soft deletes, dirty country codes,
    # and cross-batch updates (same user id with newer updated_at).
    users_tbl = pq.read_table(local.table_dir("users"))
    assert "email" not in users_tbl.schema.names
    users_rows = users_tbl.to_pylist()
    assert any(r["email_domain"] == "stridely.test" for r in users_rows), "Missing @stridely.test trap"
    assert any(r["deleted_at"] is not None for r in users_rows), "Missing soft-deleted user trap"
    assert any(
        r["country_code"] is None or r["country_code"].strip() == "" or r["country_code"] != r["country_code"].upper()
        for r in users_rows
    ), "Missing dirty country_code trap"

    # Verify late updates across batches on subscriptions (same subscription id with >=2 distinct updated_at).
    subs_rows = pq.read_table(local.table_dir("subscriptions")).to_pylist()
    sub_versions: dict[str, set[datetime]] = defaultdict(set)
    for r in subs_rows:
        sub_versions[r["id"]].add(r["updated_at"])
    assert any(len(ts_set) >= 2 for ts_set in sub_versions.values()), "Missing cross-batch subscription updates"

    # Verify SDK double-send trap on events (same user_id + event_name within 2s, distinct event id).
    events_rows = pq.read_table(local.table_dir("events")).to_pylist()
    by_user_event: dict[tuple[str, str], list[tuple[int, datetime]]] = defaultdict(list)
    for r in events_rows:
        by_user_event[(r["user_id"], r["event_name"])].append((r["id"], r["event_ts"]))

    found_double_send = False
    for entries in by_user_event.values():
        if len(entries) < 2:
            continue
        entries.sort(key=lambda x: x[1])
        for (id_a, ts_a), (id_b, ts_b) in zip(entries, entries[1:], strict=False):
            if id_a != id_b and 0 < (ts_b - ts_a).total_seconds() <= 2.0:
                found_double_send = True
                break
        if found_double_send:
            break
    assert found_double_send, "Missing SDK double-send trap within 2 seconds"

    # Verify all 13 event names from the spec are represented.
    expected_events = {
        "app_opened",
        "onboarding_started",
        "onboarding_completed",
        "goal_set",
        "workout_started",
        "workout_completed",
        "paywall_viewed",
        "trial_started",
        "subscription_started",
        "subscription_renewed",
        "subscription_canceled",
        "friend_invited",
        "notification_opened",
    }
    observed_events = {r["event_name"] for r in events_rows}
    assert expected_events.issubset(observed_events), f"Missing events: {expected_events - observed_events}"
