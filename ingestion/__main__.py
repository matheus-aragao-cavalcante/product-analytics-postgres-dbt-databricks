"""CLI entry point for Trailmint ingestion (`python -m ingestion synth|extract|upload|state`)."""

from __future__ import annotations

import argparse
import logging
import os
import sys
from datetime import datetime
from pathlib import Path

from ingestion.config import DEV_PII_SALT, IngestionConfig
from ingestion.extract import extract_all, upload_landing_to_volume
from ingestion.landing import LandingWriter, LocalLanding, VolumeLanding
from ingestion.postgres_client import load_rows_to_postgres
from ingestion.schemas import TABLE_ORDER, to_naive_utc
from ingestion.synthetic import generate_synthetic_dataset, write_synthetic_landing


def _parse_extracted_at(raw: str) -> datetime:
    text = raw.strip()
    if not text:
        raise argparse.ArgumentTypeError("--extracted-at must be a non-empty ISO-8601 timestamp.")
    try:
        parsed = to_naive_utc(text)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(
            f"Invalid --extracted-at timestamp {raw!r}; expected ISO-8601 (e.g. 2026-12-01T00:05:00Z)."
        ) from exc
    if parsed is None:
        raise argparse.ArgumentTypeError("--extracted-at must be a valid ISO-8601 timestamp.")
    return parsed


def _parse_tables(raw: str | None) -> list[str] | None:
    if not raw:
        return None
    tables = [t.strip() for t in raw.split(",") if t.strip()]
    unknown = [t for t in tables if t not in TABLE_ORDER]
    if unknown:
        raise SystemExit(f"Unknown table(s): {', '.join(unknown)}. Valid tables: {', '.join(TABLE_ORDER)}")
    return tables


def _has_databricks_credentials(config: IngestionConfig) -> bool:
    return bool((config.databricks_host and config.databricks_token) or os.getenv("DATABRICKS_CONFIG_PROFILE"))


def _print_databricks_auth_error(detail: str | None = None) -> None:
    suffix = f" ({detail})" if detail else ""
    print(
        f"Error: Databricks credentials are not configured{suffix}. "
        "Set DATABRICKS_HOST and DATABRICKS_TOKEN (see .env.example).",
        file=sys.stderr,
    )


def _databricks_auth_errors() -> tuple[type[Exception], ...]:
    # The SDK raises ValueError for unusable credentials and these API errors for rejected ones.
    try:
        from databricks.sdk.errors import PermissionDenied, Unauthenticated
    except ImportError:
        return (ValueError,)
    return (ValueError, Unauthenticated, PermissionDenied)


def _connect_volume(config: IngestionConfig) -> VolumeLanding | None:
    """Build the Volume writer and verify credentials up front; print a clear error and return None on failure.

    Only this check maps errors to "credentials are not configured", so data ValueErrors raised later by
    extraction or upload keep their own message.
    """
    if not _has_databricks_credentials(config):
        _print_databricks_auth_error()
        return None
    volume = VolumeLanding(
        catalog=config.databricks_catalog,
        schema=config.databricks_schema,
        source_name=config.source_name,
        max_retries=config.max_retries,
        base_backoff_seconds=config.base_backoff_seconds,
    )
    try:
        volume.check_credentials()
    except _databricks_auth_errors() as exc:
        _print_databricks_auth_error(str(exc))
        return None
    return volume


def _cmd_synth(args: argparse.Namespace, config: IngestionConfig) -> int:
    synth_salt = config.pii_salt or DEV_PII_SALT
    if args.target == "landing":
        landing_dir = Path(args.landing_dir) if args.landing_dir else config.landing_dir
        counts = write_synthetic_landing(
            landing_dir,
            seed=args.seed,
            scale=args.scale,
            pii_salt=synth_salt,
            source_name=config.source_name,
        )
        print(f"Synthetic landing written to {landing_dir / config.source_name} (3 batches, scale={args.scale}):")
        total = 0
        for table_name in TABLE_ORDER:
            n = counts[table_name]
            total += n
            print(f"  {table_name:<15} {n:>10,} rows")
        print(f"  {'TOTAL':<15} {total:>10,} rows")
        return 0

    dsn = args.dsn or config.pg_dsn
    if not dsn:
        print(
            "Error: missing PostgreSQL DSN for --target postgres. Set PG_DSN or pass --dsn (see .env.example).",
            file=sys.stderr,
        )
        return 2

    dataset = generate_synthetic_dataset(seed=args.seed, scale=args.scale, pii_salt=synth_salt)
    counts = load_rows_to_postgres(dsn, dataset.postgres_rows, truncate=not args.no_truncate)
    print(f"Synthetic dataset loaded into PostgreSQL (scale={args.scale}):")
    total = 0
    for table_name in TABLE_ORDER:
        n = counts[table_name]
        total += n
        print(f"  {table_name:<15} {n:>10,} rows")
    print(f"  {'TOTAL':<15} {total:>10,} rows")
    return 0


def _cmd_extract(args: argparse.Namespace, config: IngestionConfig) -> int:
    dsn = args.dsn or config.pg_dsn
    if not dsn:
        print(
            "Error: missing PostgreSQL DSN. Set PG_DSN or pass --dsn (see .env.example).",
            file=sys.stderr,
        )
        return 2

    pii_salt = config.pii_salt
    if not pii_salt or pii_salt == DEV_PII_SALT:
        if args.allow_dev_salt:
            pii_salt = DEV_PII_SALT
        else:
            reason = "is set to the public local dev salt" if pii_salt == DEV_PII_SALT else "is not set"
            print(
                f"Error: APP_PII_SALT {reason}. Set a strong secret APP_PII_SALT in the environment, "
                "or pass --allow-dev-salt for local throwaway databases only.",
                file=sys.stderr,
            )
            return 2

    effective_config = IngestionConfig(
        source_name=config.source_name,
        project_name=config.project_name,
        pg_dsn=dsn,
        pii_salt=pii_salt,
        landing_dir=Path(args.landing_dir) if args.landing_dir else config.landing_dir,
        state_dir=Path(args.state_dir) if args.state_dir else config.state_dir,
        overlap_minutes=args.overlap_minutes if args.overlap_minutes is not None else config.overlap_minutes,
        batch_size=args.batch_size if args.batch_size is not None else config.batch_size,
        max_retries=config.max_retries,
        base_backoff_seconds=config.base_backoff_seconds,
        databricks_catalog=config.databricks_catalog,
        databricks_schema=config.databricks_schema,
        databricks_host=config.databricks_host,
        databricks_token=config.databricks_token,
    )

    landing: LandingWriter
    if args.landing == "volume":
        volume = _connect_volume(effective_config)
        if volume is None:
            return 2
        landing = volume
    else:
        landing = LocalLanding(effective_config.landing_dir, source_name=effective_config.source_name)

    results = extract_all(
        effective_config,
        tables=_parse_tables(args.tables),
        landing=landing,
        batch_id=args.batch_id,
        extracted_at=args.extracted_at,
        full_refresh=args.full_refresh,
    )
    print("PostgreSQL extraction summary:")
    for res in results:
        wm_val = res.watermark.cursor_value if res.watermark else None
        print(f"  {res.table:<15} {res.rows:>10,} rows   watermark={wm_val}   dest={res.destination or '-'}")
    return 0


def _cmd_upload(args: argparse.Namespace, config: IngestionConfig) -> int:
    effective_config = IngestionConfig(
        source_name=config.source_name,
        project_name=config.project_name,
        pg_dsn=config.pg_dsn,
        pii_salt=config.pii_salt,
        landing_dir=Path(args.landing_dir) if args.landing_dir else config.landing_dir,
        state_dir=config.state_dir,
        overlap_minutes=config.overlap_minutes,
        batch_size=config.batch_size,
        max_retries=config.max_retries,
        base_backoff_seconds=config.base_backoff_seconds,
        databricks_catalog=args.catalog or config.databricks_catalog,
        databricks_schema=args.schema or config.databricks_schema,
        databricks_host=config.databricks_host,
        databricks_token=config.databricks_token,
    )
    volume = _connect_volume(effective_config)
    if volume is None:
        return 2

    uploaded = upload_landing_to_volume(
        effective_config,
        tables=_parse_tables(args.tables),
        volume_landing=volume,
    )
    total_files = sum(len(paths) for paths in uploaded.values())
    vol_root = (
        f"/Volumes/{effective_config.databricks_catalog}/"
        f"{effective_config.databricks_schema}_raw/landing/{effective_config.source_name}"
    )
    print(f"Uploaded {total_files} Parquet file(s) to {vol_root}:")
    for table_name, paths in sorted(uploaded.items()):
        print(f"  {table_name:<15} {len(paths):>4} file(s)")
    return 0


def _cmd_state(args: argparse.Namespace, config: IngestionConfig) -> int:
    effective_config = IngestionConfig(
        source_name=config.source_name,
        project_name=config.project_name,
        pg_dsn=config.pg_dsn,
        pii_salt=config.pii_salt,
        landing_dir=config.landing_dir,
        state_dir=Path(args.state_dir) if args.state_dir else config.state_dir,
        overlap_minutes=config.overlap_minutes,
        batch_size=config.batch_size,
        max_retries=config.max_retries,
        base_backoff_seconds=config.base_backoff_seconds,
        databricks_catalog=args.catalog or config.databricks_catalog,
        databricks_schema=args.schema or config.databricks_schema,
        databricks_host=config.databricks_host,
        databricks_token=config.databricks_token,
    )
    volume = _connect_volume(effective_config)
    if volume is None:
        return 2

    local_state_dir = effective_config.state_dir / effective_config.source_name
    if args.action == "pull":
        pulled = volume.pull_state(effective_config.state_dir)
        if not pulled:
            print(f"No remote watermark state found at {volume.state_remote_dir()}; starting fresh.")
            return 0
        print(f"Pulled {len(pulled)} watermark file(s) into {local_state_dir}:")
        for path in pulled:
            print(f"  {path.name}")
        return 0

    pushed = volume.push_state(effective_config.state_dir)
    if not pushed:
        print(f"No local watermark files found in {local_state_dir}.")
        return 0
    print(f"Pushed {len(pushed)} watermark file(s) to {volume.state_remote_dir()}:")
    for dest in pushed:
        print(f"  {dest}")
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m ingestion",
        description="Trailmint product-analytics ingestion CLI (synthetic data, PostgreSQL extract, UC Volume upload).",
    )
    parser.add_argument("-v", "--verbose", action="store_true", help="Enable DEBUG logging.")
    subparsers = parser.add_subparsers(dest="command", required=True)

    # synth
    p_synth = subparsers.add_parser("synth", help="Generate deterministic synthetic Trailmint data.")
    p_synth.add_argument("--target", choices=("landing", "postgres"), default="landing")
    p_synth.add_argument(
        "--scale",
        type=float,
        default=float(os.getenv("SYNTH_SCALE") or "1.0"),
        help="Dataset scale multiplier (1.0 = ~6k users, ~300k events; env SYNTH_SCALE).",
    )
    p_synth.add_argument(
        "--seed",
        type=int,
        default=int(os.getenv("SYNTH_SEED") or "42"),
        help="Deterministic RNG seed (env SYNTH_SEED).",
    )
    p_synth.add_argument("--dsn", default=None, help="PostgreSQL DSN (used when --target postgres).")
    p_synth.add_argument("--landing-dir", default=None, help="Local landing directory override.")
    p_synth.add_argument("--no-truncate", action="store_true", help="Do not truncate Postgres tables before loading.")

    # extract
    p_ext = subparsers.add_parser("extract", help="Incrementally extract tables from PostgreSQL into Parquet.")
    p_ext.add_argument("--dsn", default=None, help="PostgreSQL DSN (falls back to PG_DSN env var).")
    p_ext.add_argument("--tables", default=None, help="Comma-separated table subset (default: all 7 tables).")
    p_ext.add_argument("--landing", choices=("local", "volume"), default="local")
    p_ext.add_argument("--landing-dir", default=None, help="Local landing directory override.")
    p_ext.add_argument("--state-dir", default=None, help="Watermark JSON directory override.")
    p_ext.add_argument("--overlap-minutes", type=int, default=None, help="Overlap window in minutes (default: 10).")
    p_ext.add_argument("--batch-size", type=int, default=None, help="Keyset pagination chunk size (default: 5000).")
    p_ext.add_argument("--batch-id", default=None, help="Explicit immutable batch_id override.")
    p_ext.add_argument(
        "--extracted-at",
        type=_parse_extracted_at,
        default=None,
        help="Explicit ISO-8601 extraction timestamp (converted to naive UTC; e.g. 2026-12-01T00:05:00Z).",
    )
    p_ext.add_argument(
        "--allow-dev-salt",
        action="store_true",
        help="Allow the public local dev PII salt (for local throwaway databases only).",
    )
    p_ext.add_argument("--full-refresh", action="store_true", help="Ignore existing watermarks and extract all rows.")

    # upload
    p_up = subparsers.add_parser("upload", help="Upload local landing Parquet batches to a Databricks UC Volume.")
    p_up.add_argument("--landing-dir", default=None, help="Local landing directory override.")
    p_up.add_argument("--tables", default=None, help="Comma-separated table subset (default: all).")
    p_up.add_argument("--catalog", default=None, help="Databricks catalog override (default: workspace).")
    p_up.add_argument("--schema", default=None, help="Databricks dbt schema override (default: product_analytics).")

    # state
    p_state = subparsers.add_parser(
        "state",
        help="Pull or push incremental watermark JSON files to the Databricks UC Volume.",
    )
    p_state.add_argument("action", choices=("pull", "push"), help="Direction to sync watermark JSON state.")
    p_state.add_argument("--state-dir", default=None, help="Local watermark JSON directory override.")
    p_state.add_argument("--catalog", default=None, help="Databricks catalog override (default: workspace).")
    p_state.add_argument("--schema", default=None, help="Databricks dbt schema override (default: product_analytics).")

    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    config = IngestionConfig.from_env()

    if args.command == "synth":
        return _cmd_synth(args, config)
    if args.command == "extract":
        return _cmd_extract(args, config)
    if args.command == "upload":
        return _cmd_upload(args, config)
    if args.command == "state":
        return _cmd_state(args, config)

    parser.print_help()
    return 2


if __name__ == "__main__":
    sys.exit(main())
