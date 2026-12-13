"""Functional Extract -> Load (EL) Pipeline Runner for Meta Marketing API.

Composes pure extraction, normalization, and loading functions into an
idempotent T-1 daily batch pipeline:

    Meta Async Report API -> Pure Normalizer -> GCS Data Lake -> BigQuery Raw

Supports `--dry-run` for local simulation without live Meta or GCP credentials.
"""

from __future__ import annotations

import argparse
import logging
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict

from dotenv import load_dotenv

from src.extract.meta_async_extractor import extract_meta_async_insights
from src.extract.normalizer import normalize_insight_batch
from src.load.bigquery_loader import load_gcs_uri_to_bigquery_raw
from src.load.gcs_loader import load_jsonl_to_gcs, load_jsonl_to_local

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("el_pipeline")


def run_meta_ads_el_pipeline(
    account_id: str,
    target_date: str,
    output_dir: Path,
    dry_run: bool = False,
    load_to_bq: bool = False,
) -> Dict[str, Any]:
    """Execute the end-to-end functional Extract -> Load pipeline for a single date partition."""
    extracted_at_utc = datetime.now(timezone.utc).isoformat()
    access_token = os.getenv("META_ACCESS_TOKEN", "").strip()
    api_version = os.getenv("META_API_VERSION", "v21.0").strip()
    poll_interval = float(os.getenv("META_ASYNC_POLL_INTERVAL_SEC", "5"))
    max_wait = float(os.getenv("META_ASYNC_TIMEOUT_SEC", "600"))

    if not dry_run and not access_token:
        raise EnvironmentError(
            "META_ACCESS_TOKEN is required when running without --dry-run."
        )

    # 1. EXTRACT (Meta Async Report API: POST -> Poll -> Stream)
    report_run_id, raw_rows = extract_meta_async_insights(
        access_token=access_token,
        account_id=account_id,
        target_date=target_date,
        api_version=api_version,
        poll_interval_sec=poll_interval,
        max_wait_sec=max_wait,
        dry_run=dry_run,
    )

    # 2. NORMALIZE (Pure functional schema mapping & deterministic keys)
    normalized_records = normalize_insight_batch(
        raw_rows=raw_rows,
        account_id=account_id,
        report_run_id=report_run_id,
        extracted_at_utc=extracted_at_utc,
    )

    # 3. LOAD (Idempotent partitioned storage to Local / GCS + optional BigQuery Raw)
    if dry_run:
        artifact_uri = str(
            load_jsonl_to_local(
                records=normalized_records,
                output_dir=output_dir,
                target_date=target_date,
            )
        )
        bq_target = "skipped_in_dry_run"
    else:
        bucket_name = os.environ["GCS_RAW_BUCKET_NAME"]
        gcs_prefix = os.getenv("GCS_RAW_PREFIX", "raw/meta_ads")
        artifact_uri = load_jsonl_to_gcs(
            records=normalized_records,
            bucket_name=bucket_name,
            prefix=gcs_prefix,
            target_date=target_date,
        )

        if load_to_bq:
            bq_target = load_gcs_uri_to_bigquery_raw(
                gcs_uri=artifact_uri,
                project_id=os.environ["GCP_PROJECT_ID"],
                dataset_id=os.getenv("BIGQUERY_DATASET_RAW", "raw_marketing"),
                table_id="meta_creative_insights",
                target_date=target_date,
            )
        else:
            bq_target = "skipped_bq_load"

    summary = {
        "status": "SUCCESS",
        "mode": "dry_run" if dry_run else "production",
        "account_id": account_id,
        "event_date": target_date,
        "report_run_id": report_run_id,
        "records_processed": len(normalized_records),
        "datalake_uri": artifact_uri,
        "bigquery_target": bq_target,
    }
    logger.info("Pipeline completed: %s", summary)
    return summary


def parse_cli_args() -> argparse.Namespace:
    default_t_minus_1 = (datetime.now(timezone.utc) - timedelta(days=1)).strftime("%Y-%m-%d")
    parser = argparse.ArgumentParser(description="Functional Meta Marketing API Extract-Load Pipeline")
    parser.add_argument(
        "--account-id",
        default=os.getenv("META_AD_ACCOUNT_ID", "act_000000000000000"),
        help="Meta Ad Account ID prefixed with act_",
    )
    parser.add_argument(
        "--date",
        default=default_t_minus_1,
        help="Target extraction date (YYYY-MM-DD). Default: T-1 UTC",
    )
    parser.add_argument(
        "--output-dir",
        default="./sample_output/raw/meta_ads",
        help="Local output directory used when --dry-run is enabled",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Simulate Async Report extraction and local partitioned JSONL load without live credentials",
    )
    parser.add_argument(
        "--load-bq",
        action="store_true",
        help="Trigger BigQuery raw partition load after uploading JSONL to GCS",
    )
    return parser.parse_args()


if __name__ == "__main__":
    load_dotenv()
    args = parse_cli_args()
    run_meta_ads_el_pipeline(
        account_id=args.account_id,
        target_date=args.date,
        output_dir=Path(args.output_dir),
        dry_run=args.dry_run,
        load_to_bq=args.load_bq,
    )
