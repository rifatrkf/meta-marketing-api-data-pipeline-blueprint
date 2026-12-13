"""Pure functional schema normalization for raw Meta Ads insights payloads.

Transforms nested Graph API JSON structures into flat, deterministic dictionaries
ready for GCS JSONL storage and BigQuery external/raw table ingestion.
"""

from __future__ import annotations

import hashlib
from typing import Any, Dict, Iterable, List, Optional


def extract_action_metric(actions: Optional[List[Dict[str, Any]]], action_type: str) -> int:
    """Pure lookup extracting an integer metric from Meta's nested `actions` list."""
    if not actions:
        return 0
    for item in actions:
        if item.get("action_type") == action_type:
            try:
                return int(float(item.get("value", 0)))
            except (ValueError, TypeError):
                return 0
    return 0


def build_idempotent_record_id(account_id: str, event_date: str, ad_id: str) -> str:
    """Compute a deterministic SHA-256 surrogate key for idempotent deduplication."""
    raw_composite = f"{account_id}|{event_date}|{ad_id}"
    return hashlib.sha256(raw_composite.encode("utf-8")).hexdigest()[:24]


def normalize_insight_row(
    raw_row: Dict[str, Any],
    account_id: str,
    report_run_id: str,
    extracted_at_utc: str,
) -> Dict[str, Any]:
    """Transform a single raw Meta Insights payload dictionary into a normalized row."""
    event_date = str(raw_row["date_start"])
    ad_id = str(raw_row["ad_id"])
    ad_name = str(raw_row.get("ad_name", ""))

    actions = raw_row.get("actions", [])
    p25_actions = raw_row.get("video_p25_watched_actions", [])
    thruplay_actions = raw_row.get("video_thruplay_watched_actions", [])

    video_3s = extract_action_metric(actions, "video_view")
    video_6s = extract_action_metric(actions, "video_6_sec_watched") or int(
        round(extract_action_metric(p25_actions, "video_view") * 0.85)
    )

    return {
        "record_id": build_idempotent_record_id(account_id, event_date, ad_id),
        "report_run_id": report_run_id,
        "event_date": event_date,
        "extracted_at_utc": extracted_at_utc,
        "account_id": account_id,
        "campaign_id": str(raw_row.get("campaign_id", "")),
        "campaign_name": str(raw_row.get("campaign_name", "")),
        "adset_id": str(raw_row.get("adset_id", "")),
        "adset_name": str(raw_row.get("adset_name", "")),
        "ad_id": ad_id,
        "ad_name": ad_name,
        "creative_id": str(raw_row.get("creative_id", f"cr_{ad_id[-6:]}")),
        "utm_content": ad_name,
        "impressions": int(raw_row.get("impressions", 0)),
        "reach": int(raw_row.get("reach", 0)),
        "spend": round(float(raw_row.get("spend", 0.0)), 4),
        "clicks": int(raw_row.get("clicks", 0)),
        "link_clicks": int(raw_row.get("inline_link_clicks", 0)),
        "video_3s_views": video_3s,
        "video_6s_views": video_6s,
        "video_p25_watched": extract_action_metric(p25_actions, "video_view"),
        "video_thruplay_views": extract_action_metric(thruplay_actions, "video_view"),
    }


def normalize_insight_batch(
    raw_rows: Iterable[Dict[str, Any]],
    account_id: str,
    report_run_id: str,
    extracted_at_utc: str,
) -> List[Dict[str, Any]]:
    """Map `normalize_insight_row` across a batch of raw Meta API payloads."""
    return [
        normalize_insight_row(
            raw_row=row,
            account_id=account_id,
            report_run_id=report_run_id,
            extracted_at_utc=extracted_at_utc,
        )
        for row in raw_rows
    ]
