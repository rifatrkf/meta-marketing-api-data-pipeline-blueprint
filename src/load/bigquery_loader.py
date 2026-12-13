"""Functional BigQuery Raw Partition Loader.

Loads newline-delimited JSON files from GCS into a date-partitioned BigQuery
raw table using `WRITE_TRUNCATE` on the target partition decorator
(`table$YYYYMMDD`) to guarantee idempotency across retries and backfills.
"""

from __future__ import annotations

import logging
from typing import List

logger = logging.getLogger(__name__)


def build_partition_decorator(table_fqn: str, target_date: str) -> str:
    """Pure function formatting a BigQuery ingestion-time/date partition decorator."""
    compact_date = target_date.replace("-", "")
    return f"{table_fqn}${compact_date}"


def load_gcs_uri_to_bigquery_raw(
    gcs_uri: str,
    project_id: str,
    dataset_id: str,
    table_id: str,
    target_date: str,
) -> str:
    """Idempotently load a GCS JSONL URI into a BigQuery raw date partition."""
    from google.cloud import bigquery  # Lazy import so `--dry-run` works without GCP auth

    client = bigquery.Client(project=project_id)
    base_table_fqn = f"{project_id}.{dataset_id}.{table_id}"
    partitioned_target = build_partition_decorator(base_table_fqn, target_date=target_date)

    schema: List[bigquery.SchemaField] = [
        bigquery.SchemaField("record_id", "STRING", mode="REQUIRED"),
        bigquery.SchemaField("report_run_id", "STRING"),
        bigquery.SchemaField("event_date", "DATE"),
        bigquery.SchemaField("extracted_at_utc", "TIMESTAMP"),
        bigquery.SchemaField("account_id", "STRING"),
        bigquery.SchemaField("campaign_id", "STRING"),
        bigquery.SchemaField("campaign_name", "STRING"),
        bigquery.SchemaField("adset_id", "STRING"),
        bigquery.SchemaField("adset_name", "STRING"),
        bigquery.SchemaField("ad_id", "STRING"),
        bigquery.SchemaField("ad_name", "STRING"),
        bigquery.SchemaField("creative_id", "STRING"),
        bigquery.SchemaField("utm_content", "STRING"),
        bigquery.SchemaField("impressions", "INT64"),
        bigquery.SchemaField("reach", "INT64"),
        bigquery.SchemaField("spend", "NUMERIC"),
        bigquery.SchemaField("clicks", "INT64"),
        bigquery.SchemaField("link_clicks", "INT64"),
        bigquery.SchemaField("video_3s_views", "INT64"),
        bigquery.SchemaField("video_6s_views", "INT64"),
        bigquery.SchemaField("video_p25_watched", "INT64"),
        bigquery.SchemaField("video_thruplay_views", "INT64"),
    ]

    job_config = bigquery.LoadJobConfig(
        source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
        schema=schema,
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        time_partitioning=bigquery.TimePartitioning(
            type_=bigquery.TimePartitioningType.DAY,
            field="event_date",
        ),
    )

    logger.info("[Load:BigQuery] Loading %s -> %s (WRITE_TRUNCATE)", gcs_uri, partitioned_target)
    load_job = client.load_table_from_uri(gcs_uri, partitioned_target, job_config=job_config)
    load_job.result()

    logger.info(
        "[Load:BigQuery] Completed load into %s (%d rows)",
        partitioned_target,
        load_job.output_rows or 0,
    )
    return partitioned_target
