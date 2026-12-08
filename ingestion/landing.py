"""Landing-zone writers for local Parquet files and Databricks Unity Catalog Volumes."""

from __future__ import annotations

import logging
import tempfile
from pathlib import Path
from typing import Any, Protocol

import pyarrow as pa
import pyarrow.parquet as pq

from ingestion import PROJECT_NAME, SOURCE_NAME
from ingestion.retry import retry_with_backoff

logger = logging.getLogger(__name__)


def _is_databricks_not_found(exc: BaseException) -> bool:
    try:
        from databricks.sdk.errors import NotFound
    except ImportError:
        return False
    return isinstance(exc, NotFound)


class LandingWriter(Protocol):
    """Abstract destination for immutable per-batch Parquet files."""

    def write_table(self, table_name: str, arrow_table: pa.Table, batch_id: str) -> str:
        """Persist a PyArrow table as ``<batch_id>.parquet`` and return its destination URI/path."""
        ...


class LocalLanding:
    """Writes immutable Parquet batches to ``<base_dir>/<source>/<table>/<batch_id>.parquet``."""

    def __init__(self, base_dir: Path | str, source_name: str = SOURCE_NAME) -> None:
        self.base_dir = Path(base_dir)
        self.source_name = source_name

    def table_dir(self, table_name: str) -> Path:
        return self.base_dir / self.source_name / table_name

    def file_path(self, table_name: str, batch_id: str) -> Path:
        return self.table_dir(table_name) / f"{batch_id}.parquet"

    def write_table(self, table_name: str, arrow_table: pa.Table, batch_id: str) -> str:
        target = self.file_path(table_name, batch_id)
        target.parent.mkdir(parents=True, exist_ok=True)
        tmp = target.with_suffix(".parquet.tmp")
        pq.write_table(arrow_table, tmp, compression="snappy")
        tmp.replace(target)
        return str(target)

    def list_files(self, table_name: str | None = None) -> list[Path]:
        if table_name is not None:
            tdir = self.table_dir(table_name)
            return sorted(tdir.glob("*.parquet")) if tdir.exists() else []
        root = self.base_dir / self.source_name
        return sorted(root.glob("*/*.parquet")) if root.exists() else []


class VolumeLanding:
    """Uploads immutable Parquet batches to a Databricks Unity Catalog Volume via Files API.

    Target layout:
        ``/Volumes/<catalog>/<schema>_raw/landing/<source>/<table>/<batch_id>.parquet``
    """

    def __init__(
        self,
        catalog: str = "workspace",
        schema: str = PROJECT_NAME,
        source_name: str = SOURCE_NAME,
        client: Any | None = None,
        max_retries: int = 4,
        base_backoff_seconds: float = 0.5,
    ) -> None:
        self.catalog = catalog
        self.schema = schema
        self.source_name = source_name
        self._client = client
        self.max_retries = max_retries
        self.base_backoff_seconds = base_backoff_seconds

    @property
    def client(self) -> Any:
        if self._client is None:
            from databricks.sdk import WorkspaceClient

            self._client = WorkspaceClient()
        return self._client

    def check_credentials(self) -> None:
        """Construct the Databricks client and verify workspace credentials up front."""
        retry_with_backoff(
            lambda: self.client.current_user.me(),
            max_retries=self.max_retries,
            base_delay=self.base_backoff_seconds,
            operation="databricks credential check",
        )

    def remote_dir(self, table_name: str) -> str:
        return f"/Volumes/{self.catalog}/{self.schema}_raw/landing/{self.source_name}/{table_name}"

    def remote_path(self, table_name: str, batch_id: str) -> str:
        return f"{self.remote_dir(table_name)}/{batch_id}.parquet"

    def state_remote_dir(self) -> str:
        """Remote UC Volume directory for watermark JSON files (sibling of ``app/``)."""
        return f"/Volumes/{self.catalog}/{self.schema}_raw/landing/_state/{self.source_name}"

    def pull_state(self, state_dir: Path | str) -> list[Path]:
        """Download remote watermark JSON files into ``<state_dir>/<source>/``.

        Returns an empty list when the remote ``_state`` directory does not yet exist.
        """
        remote_dir = self.state_remote_dir()

        def _list_entries() -> list[Any]:
            return list(self.client.files.list_directory_contents(remote_dir))

        try:
            entries = retry_with_backoff(
                _list_entries,
                max_retries=self.max_retries,
                base_delay=self.base_backoff_seconds,
                operation=f"volume state list {remote_dir}",
            )
        except Exception as exc:
            if _is_databricks_not_found(exc):
                return []
            raise

        local_dir = Path(state_dir) / self.source_name
        downloaded: list[Path] = []
        for entry in entries:
            if getattr(entry, "is_directory", False):
                continue
            remote_file = getattr(entry, "path", None)
            filename = getattr(entry, "name", None) or (Path(remote_file).name if remote_file else "")
            if not filename.endswith(".json"):
                continue
            src_path = str(remote_file) if remote_file else f"{remote_dir}/{filename}"

            def _do_download(path: str = src_path) -> bytes:
                resp = self.client.files.download(path)
                contents = getattr(resp, "contents", None)
                if contents is None:
                    return b""
                try:
                    return bytes(contents.read())
                finally:
                    close_fn = getattr(contents, "close", None)
                    if callable(close_fn):
                        close_fn()

            payload = retry_with_backoff(
                _do_download,
                max_retries=self.max_retries,
                base_delay=self.base_backoff_seconds,
                operation=f"volume state download {src_path}",
            )
            local_dir.mkdir(parents=True, exist_ok=True)
            target = local_dir / filename
            tmp = target.with_suffix(".json.tmp")
            tmp.write_bytes(payload)
            tmp.replace(target)
            downloaded.append(target)

        return sorted(downloaded)

    def push_state(self, state_dir: Path | str) -> list[str]:
        """Upload local watermark JSON files from ``<state_dir>/<source>/`` to the UC Volume."""
        local_dir = Path(state_dir) / self.source_name
        if not local_dir.exists():
            return []

        files = sorted(local_dir.glob("*.json"))
        if not files:
            return []

        remote_dir = self.state_remote_dir()
        uploaded: list[str] = []
        for path in files:
            destination = f"{remote_dir}/{path.name}"

            def _do_push(dest: str = destination, src: Path = path) -> str:
                self.client.files.create_directory(remote_dir)
                self.client.files.upload_from(dest, str(src), overwrite=True)
                return dest

            dest_uri = retry_with_backoff(
                _do_push,
                max_retries=self.max_retries,
                base_delay=self.base_backoff_seconds,
                operation=f"volume state upload {destination}",
            )
            uploaded.append(dest_uri)
            logger.info("Uploaded watermark %s -> %s", path, dest_uri)

        return uploaded

    def upload_file(self, table_name: str, local_path: Path | str, batch_id: str | None = None) -> str:
        src = Path(local_path)
        effective_batch = batch_id or src.stem
        directory = self.remote_dir(table_name)
        destination = self.remote_path(table_name, effective_batch)

        def _do_upload() -> str:
            self.client.files.create_directory(directory)
            self.client.files.upload_from(destination, str(src), overwrite=True)
            return destination

        return retry_with_backoff(
            _do_upload,
            max_retries=self.max_retries,
            base_delay=self.base_backoff_seconds,
            operation=f"volume upload {destination}",
        )

    def write_table(self, table_name: str, arrow_table: pa.Table, batch_id: str) -> str:
        with tempfile.TemporaryDirectory(prefix="trailmint_upload_") as tmp_dir:
            local_tmp = Path(tmp_dir) / f"{batch_id}.parquet"
            pq.write_table(arrow_table, local_tmp, compression="snappy")
            return self.upload_file(table_name, local_tmp, batch_id=batch_id)

    def upload_local_landing(
        self,
        local_landing: LocalLanding,
        tables: list[str] | None = None,
    ) -> dict[str, list[str]]:
        """Upload all local Parquet files (optionally filtered to ``tables``) to the UC Volume."""
        uploaded: dict[str, list[str]] = {}
        files = (
            [p for tbl in tables for p in local_landing.list_files(tbl)]
            if tables is not None
            else local_landing.list_files()
        )
        for path in files:
            table_name = path.parent.name
            dest = self.upload_file(table_name, path, batch_id=path.stem)
            uploaded.setdefault(table_name, []).append(dest)
            logger.info("Uploaded %s -> %s", path, dest)
        return uploaded
