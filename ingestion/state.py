"""Per-table incremental watermark persistence as JSON."""

from __future__ import annotations

import json
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta
from pathlib import Path

from ingestion import SOURCE_NAME
from ingestion.schemas import TABLE_SPECS, to_naive_utc


@dataclass(frozen=True)
class Watermark:
    """Persisted incremental cursor state for a single source table."""

    table: str
    cursor_column: str
    cursor_value: str | int | None
    last_id: str | None = None
    last_batch_id: str | None = None
    last_extracted_at: str | None = None
    rows_extracted: int = 0
    max_created_at: str | None = None

    def to_dict(self) -> dict[str, object]:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict[str, object]) -> Watermark:
        raw_cursor = data.get("cursor_value")
        cursor_val: str | int | None = (
            raw_cursor if raw_cursor is None or isinstance(raw_cursor, str | int) else str(raw_cursor)
        )

        raw_rows = data.get("rows_extracted", 0)
        rows = int(raw_rows) if isinstance(raw_rows, int | str) else 0

        last_id = data.get("last_id")
        last_batch = data.get("last_batch_id")
        last_ext = data.get("last_extracted_at")
        max_created_at = data.get("max_created_at")

        return cls(
            table=str(data["table"]),
            cursor_column=str(data["cursor_column"]),
            cursor_value=cursor_val,
            last_id=None if last_id is None else str(last_id),
            last_batch_id=None if last_batch is None else str(last_batch),
            last_extracted_at=None if last_ext is None else str(last_ext),
            rows_extracted=rows,
            max_created_at=None if max_created_at is None else str(max_created_at),
        )


class WatermarkStore:
    """Stores one JSON watermark file per table under ``<state_dir>/<source>/<table>.json``."""

    def __init__(self, state_dir: Path | str, source_name: str = SOURCE_NAME) -> None:
        self.base_dir = Path(state_dir) / source_name

    def path_for(self, table: str) -> Path:
        return self.base_dir / f"{table}.json"

    def get(self, table: str) -> Watermark | None:
        path = self.path_for(table)
        if not path.exists():
            return None
        payload = json.loads(path.read_text(encoding="utf-8"))
        return Watermark.from_dict(payload)

    def set(self, watermark: Watermark) -> Path:
        self.base_dir.mkdir(parents=True, exist_ok=True)
        target = self.path_for(watermark.table)
        tmp = target.with_suffix(".json.tmp")
        tmp.write_text(json.dumps(watermark.to_dict(), indent=2, sort_keys=True) + "\n", encoding="utf-8")
        tmp.replace(target)
        return target

    def load_all(self) -> dict[str, Watermark]:
        if not self.base_dir.exists():
            return {}
        result: dict[str, Watermark] = {}
        for path in sorted(self.base_dir.glob("*.json")):
            wm = Watermark.from_dict(json.loads(path.read_text(encoding="utf-8")))
            result[wm.table] = wm
        return result

    def effective_cursor_start(self, table: str, overlap_minutes: int = 10) -> datetime | int | None:
        """Compute the query start point from the saved watermark.

        - For ``updated_at_keyset`` tables: returns ``saved_ts - timedelta(minutes=overlap_minutes)``
          so late-committing transactions are re-read and deduplicated in dbt staging.
        - For ``id_hwm`` tables (append-only ``events``): returns the integer ``id`` high-water
          mark, paired with :meth:`effective_overlap_start` (``max_created_at - overlap_minutes``)
          so late-committing rows with an identity ``id`` below the high-water mark are re-read.
        """
        wm = self.get(table)
        if wm is None or wm.cursor_value is None:
            return None

        spec = TABLE_SPECS[table]
        if spec.cursor_mode == "id_hwm":
            return int(wm.cursor_value)

        ts = to_naive_utc(str(wm.cursor_value))
        if ts is None:
            return None
        return ts - timedelta(minutes=max(0, overlap_minutes))

    def effective_overlap_start(self, table: str, overlap_minutes: int = 10) -> datetime | None:
        """Return the ``created_at`` overlap floor for ``id_hwm`` tables, or ``None`` if unavailable."""
        spec = TABLE_SPECS[table]
        if spec.cursor_mode != "id_hwm":
            return None
        wm = self.get(table)
        if wm is None or wm.max_created_at is None:
            return None
        ts = to_naive_utc(wm.max_created_at)
        if ts is None:
            return None
        return ts - timedelta(minutes=max(0, overlap_minutes))
