"""Tests for CLI error handling and throwaway PostgreSQL runner safeguards."""

from __future__ import annotations

from datetime import datetime
from pathlib import Path
from typing import Any

import pytest
from databricks.sdk import errors as dbx_errors

from ingestion import __main__ as cli
from ingestion.config import DEV_PII_SALT
from ingestion.landing import VolumeLanding
from tests.integration import run_throwaway_pg


def test_cli_extract_missing_dsn_prints_clear_error(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.delenv("PG_DSN", raising=False)
    rc = cli.main(["extract"])
    captured = capsys.readouterr()
    assert rc == 2
    assert "PG_DSN" in captured.err
    assert "--dsn" in captured.err


def test_cli_extract_missing_salt_exits_with_code_2(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.delenv("APP_PII_SALT", raising=False)
    rc = cli.main(["extract", "--dsn", "postgresql://postgres@127.0.0.1:55433/trailmint"])
    captured = capsys.readouterr()
    assert rc == 2
    assert "APP_PII_SALT" in captured.err
    assert "--allow-dev-salt" in captured.err


def test_cli_extract_dev_salt_exits_with_code_2(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setenv("APP_PII_SALT", DEV_PII_SALT)
    rc = cli.main(["extract", "--dsn", "postgresql://postgres@127.0.0.1:55433/trailmint"])
    captured = capsys.readouterr()
    assert rc == 2
    assert "APP_PII_SALT" in captured.err
    assert "--allow-dev-salt" in captured.err


def test_cli_extract_allow_dev_salt_proceeds(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("APP_PII_SALT", raising=False)
    seen: dict[str, Any] = {}

    def _fake_extract_all(config: Any, **kwargs: Any) -> list[Any]:
        seen["pii_salt"] = config.pii_salt
        seen["kwargs"] = kwargs
        return []

    monkeypatch.setattr(cli, "extract_all", _fake_extract_all)
    rc = cli.main(["extract", "--dsn", "postgresql://postgres@127.0.0.1:55433/trailmint", "--allow-dev-salt"])
    assert rc == 0
    assert seen["pii_salt"] == DEV_PII_SALT


def test_cli_extract_parses_extracted_at_z_offset_and_rejects_invalid(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("APP_PII_SALT", "strong-test-salt")
    seen_ts: list[datetime | None] = []

    def _fake_extract_all(_config: Any, **kwargs: Any) -> list[Any]:
        seen_ts.append(kwargs.get("extracted_at"))
        return []

    monkeypatch.setattr(cli, "extract_all", _fake_extract_all)

    rc_z = cli.main(
        [
            "extract",
            "--dsn",
            "postgresql://postgres@127.0.0.1:55433/trailmint",
            "--extracted-at",
            "2026-12-01T00:05:00Z",
        ]
    )
    assert rc_z == 0
    assert seen_ts[-1] == datetime(2026, 12, 1, 0, 5, 0)

    rc_off = cli.main(
        [
            "extract",
            "--dsn",
            "postgresql://postgres@127.0.0.1:55433/trailmint",
            "--extracted-at",
            "2026-11-30T21:05:00-03:00",
        ]
    )
    assert rc_off == 0
    assert seen_ts[-1] == datetime(2026, 12, 1, 0, 5, 0)

    with pytest.raises(SystemExit) as exc_info:
        cli.main(
            [
                "extract",
                "--dsn",
                "postgresql://postgres@127.0.0.1:55433/trailmint",
                "--extracted-at",
                "not-a-timestamp",
            ]
        )
    assert exc_info.value.code == 2


def test_cli_upload_missing_databricks_credentials_prints_clear_error(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.delenv("DATABRICKS_HOST", raising=False)
    monkeypatch.delenv("DATABRICKS_TOKEN", raising=False)
    monkeypatch.delenv("DATABRICKS_CONFIG_PROFILE", raising=False)
    rc = cli.main(["upload"])
    captured = capsys.readouterr()
    assert rc == 2
    assert "DATABRICKS_HOST" in captured.err
    assert "DATABRICKS_TOKEN" in captured.err


def test_cli_upload_catches_databricks_sdk_value_error(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setenv("DATABRICKS_HOST", "https://dbc-example.cloud.databricks.com")
    monkeypatch.setenv("DATABRICKS_TOKEN", "dapi-fake")

    def _bad_creds(self: VolumeLanding) -> None:
        raise ValueError("default auth: cannot configure default credentials")

    monkeypatch.setattr(VolumeLanding, "check_credentials", _bad_creds)
    rc = cli.main(["upload"])
    captured = capsys.readouterr()
    assert rc == 2
    assert "DATABRICKS_HOST" in captured.err
    assert "DATABRICKS_TOKEN" in captured.err


def test_cli_state_reports_rejected_token_as_credentials_error(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setenv("DATABRICKS_HOST", "https://dbc-example.cloud.databricks.com")
    monkeypatch.setenv("DATABRICKS_TOKEN", "dapi-revoked")

    def _rejected(self: VolumeLanding) -> None:
        raise dbx_errors.Unauthenticated("Invalid access token.")

    monkeypatch.setattr(VolumeLanding, "check_credentials", _rejected)
    rc = cli.main(["state", "pull"])
    captured = capsys.readouterr()
    assert rc == 2
    assert "Invalid access token." in captured.err
    assert "DATABRICKS_TOKEN" in captured.err


def test_cli_upload_and_extract_propagate_data_value_errors(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("DATABRICKS_HOST", "https://dbc-example.cloud.databricks.com")
    monkeypatch.setenv("DATABRICKS_TOKEN", "dapi-fake")
    monkeypatch.setenv("APP_PII_SALT", "strong-test-salt")
    monkeypatch.setattr(VolumeLanding, "check_credentials", lambda _self: None)

    def _data_err(*_args: object, **_kwargs: object) -> Any:
        raise ValueError("Non-nullable field 'updated_at' received None")

    monkeypatch.setattr(cli, "upload_landing_to_volume", _data_err)
    with pytest.raises(ValueError, match="Non-nullable field 'updated_at'"):
        cli.main(["upload"])

    monkeypatch.setattr(cli, "extract_all", _data_err)
    with pytest.raises(ValueError, match="Non-nullable field 'updated_at'"):
        cli.main(
            [
                "extract",
                "--dsn",
                "postgresql://postgres@127.0.0.1:55433/trailmint",
                "--landing",
                "volume",
            ]
        )


def test_cli_state_pull_and_push(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    tmp_path: Path,
) -> None:
    monkeypatch.setenv("DATABRICKS_HOST", "https://dbc-example.cloud.databricks.com")
    monkeypatch.setenv("DATABRICKS_TOKEN", "dapi-fake")
    monkeypatch.setattr(VolumeLanding, "check_credentials", lambda _self: None)

    monkeypatch.setattr(VolumeLanding, "pull_state", lambda _self, _state_dir: [])
    rc_empty = cli.main(["state", "pull", "--state-dir", str(tmp_path)])
    out_empty = capsys.readouterr().out
    assert rc_empty == 0
    assert "No remote watermark state" in out_empty

    pulled = [tmp_path / "app" / "events.json"]
    monkeypatch.setattr(VolumeLanding, "pull_state", lambda _self, _state_dir: pulled)
    rc_pull = cli.main(["state", "pull", "--state-dir", str(tmp_path)])
    out_pull = capsys.readouterr().out
    assert rc_pull == 0
    assert "Pulled 1" in out_pull

    pushed = ["/Volumes/workspace/product_analytics_raw/landing/_state/app/events.json"]
    monkeypatch.setattr(VolumeLanding, "push_state", lambda _self, _state_dir: pushed)
    rc_push = cli.main(["state", "push", "--state-dir", str(tmp_path)])
    out_push = capsys.readouterr().out
    assert rc_push == 0
    assert "Pushed 1" in out_push


def test_throwaway_pg_runner_refuses_port_5432(capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(ValueError, match="5432"):
        run_throwaway_pg.validate_port(5432)

    rc = run_throwaway_pg.main(["--port", "5432"])
    captured = capsys.readouterr()
    assert rc == 2
    assert "5432" in captured.err


def test_throwaway_pg_runner_resolves_binaries_from_pg_bin(tmp_path: Path) -> None:
    for is_windows, suffix in ((True, ".exe"), (False, "")):
        bin_dir = tmp_path / ("win_bin" if is_windows else "posix_bin")
        bin_dir.mkdir()
        for name in ("initdb", "pg_ctl", "createdb"):
            (bin_dir / f"{name}{suffix}").write_text("", encoding="utf-8")

        resolved = run_throwaway_pg.resolve_pg_binaries(
            None,
            env={"PG_BIN": str(bin_dir)},
            is_windows=is_windows,
        )
        assert set(resolved) == {"initdb", "pg_ctl", "createdb"}
        for name, path in resolved.items():
            assert path == bin_dir / f"{name}{suffix}"

