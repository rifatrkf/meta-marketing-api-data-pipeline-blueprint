"""Functional GCS Data Lake & Local Partitioned JSONL Loader.

Provides pure serialization helpers and idempotent storage functions to write
date-partitioned (`dt=YYYY-MM-DD/meta_creative_insights.jsonl`) files either
locally (for `--dry-run`) or directly into Google Cloud Storage.
"""

from __future__ import annotations

import json
import logging
from pathlib import Path
from typing import Any, Dict, Iterable, List

logger = logging.getLogger(__name__)


def serialize_records_to_jsonl(records: Iterable[Dict[str, Any]]) -> str:
    """Pure function converting an iterable of dictionaries into a JSONL string."""
    lines = [json.dumps(row, ensure_ascii=False) for row in records]
    return "\n".join(lines) + ("\n" if lines else "")


def build_partition_relative_path(target_date: str, filename: str = "meta_creative_insights.jsonl") -> str:
    """Pure function returning a Hive-style date partition path."""
    return f"dt={target_date}/{filename}"


def load_jsonl_to_local(
    records: List[Dict[str, Any]],
    output_dir: Path,
    target_date: str,
) -> Path:
    """Idempotently write JSONL records to a local Hive-partitioned path via atomic rename."""
    rel_path = build_partition_relative_path(target_date=target_date)
    destination = output_dir / rel_path
    destination.parent.mkdir(parents=True, exist_ok=True)

    temp_file = destination.parent / f".{destination.name}.tmp"
    jsonl_payload = serialize_records_to_jsonl(records)
    temp_file.write_text(jsonl_payload, encoding="utf-8")
    temp_file.replace(destination)

    logger.info("[Load:Local] Wrote %d records to %s", len(records), destination)
    return destination


def load_jsonl_to_gcs(
    records: List[Dict[str, Any]],
    bucket_name: str,
    prefix: str,
    target_date: str,
) -> str:
    """Idempotently upload JSONL records to Google Cloud Storage (`gs://bucket/prefix/dt=...`)."""
    from google.cloud import storage  # Lazy import so `--dry-run` works without GCP credentials

    rel_path = build_partition_relative_path(target_date=target_date)
    clean_prefix = prefix.strip("/")
    blob_path = f"{clean_prefix}/{rel_path}" if clean_prefix else rel_path

    client = storage.Client()
    bucket = client.bucket(bucket_name)
    blob = bucket.blob(blob_path)

    jsonl_payload = serialize_records_to_jsonl(records)
    blob.upload_from_string(jsonl_payload, content_type="application/x-ndjson")

    gcs_uri = f"gs://{bucket_name}/{blob_path}"
    logger.info("[Load:GCS] Uploaded %d records to %s", len(records), gcs_uri)
    return gcs_uri
