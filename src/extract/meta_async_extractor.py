"""Functional Meta Marketing API Asynchronous Insights Report Extractor.

Implements the official Meta Marketing API Asynchronous Reporting workflow
(https://developers.facebook.com/docs/marketing-api/insights/best-practices/#asynchronous)
using pure, composable functions (no stateful classes):

1. `create_async_report_job`: POST /{ad-account-id}/insights -> returns `report_run_id`
2. `poll_async_report_status`: GET /{report-run-id} -> polls until `Job Completed`
3. `stream_async_report_rows`: GET /{report-run-id}/insights -> cursor pagination generator
"""

from __future__ import annotations

import json
import logging
import time
from typing import Any, Callable, Dict, Generator, List, Optional, Tuple

import requests

from src.extract.http_client import MetaAPIError, execute_graph_request

logger = logging.getLogger(__name__)

GRAPH_BASE_URL = "https://graph.facebook.com"
ASYNC_SUCCESS_STATUS = "Job Completed"
ASYNC_FAILURE_STATUSES = frozenset({"Job Failed", "Job Skipped"})

DEFAULT_INSIGHT_FIELDS: Tuple[str, ...] = (
    "campaign_id",
    "campaign_name",
    "adset_id",
    "adset_name",
    "ad_id",
    "ad_name",
    "impressions",
    "reach",
    "spend",
    "clicks",
    "inline_link_clicks",
    "actions",
    "video_p25_watched_actions",
    "video_thruplay_watched_actions",
)


class MetaAsyncReportError(MetaAPIError):
    """Raised when an asynchronous report job fails, is skipped, or times out."""


def build_insights_endpoint(api_version: str, node_id: str, edge: str = "insights") -> str:
    """Pure helper constructing a Meta Graph API endpoint URL."""
    clean_edge = edge.lstrip("/")
    return f"{GRAPH_BASE_URL}/{api_version}/{node_id}/{clean_edge}" if clean_edge else f"{GRAPH_BASE_URL}/{api_version}/{node_id}"


def create_async_report_job(
    session: requests.Session,
    access_token: str,
    account_id: str,
    target_date: str,
    api_version: str = "v21.0",
    fields: Tuple[str, ...] = DEFAULT_INSIGHT_FIELDS,
) -> str:
    """Step 1: Trigger an asynchronous report job via POST /{ad-account-id}/insights."""
    endpoint = build_insights_endpoint(api_version=api_version, node_id=account_id, edge="insights")
    form_payload = {
        "level": "ad",
        "fields": ",".join(fields),
        "time_range": json.dumps({"since": target_date, "until": target_date}),
        "time_increment": "1",
        "action_attribution_windows": json.dumps(["1d_view", "7d_click"]),
        "use_unified_attribution_setting": "true",
    }

    logger.info("[Step 1/3] Submitting POST async report job to %s (date=%s)", endpoint, target_date)
    response = execute_graph_request(
        session=session,
        method="POST",
        url=endpoint,
        access_token=access_token,
        data=form_payload,
    )

    report_run_id = response.get("report_run_id")
    if not report_run_id:
        raise MetaAsyncReportError(f"POST /insights response missing `report_run_id`: {response}")

    logger.info("[Step 1/3] Async report job scheduled. report_run_id=%s", report_run_id)
    return str(report_run_id)


def poll_async_report_status(
    session: requests.Session,
    access_token: str,
    report_run_id: str,
    api_version: str = "v21.0",
    poll_interval_sec: float = 5.0,
    max_wait_sec: float = 600.0,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> Dict[str, Any]:
    """Step 2: Poll GET /{report-run-id} until `async_status` reaches `Job Completed`."""
    endpoint = build_insights_endpoint(api_version=api_version, node_id=report_run_id, edge="")
    deadline = time.monotonic() + max_wait_sec
    attempt = 0

    while time.monotonic() < deadline:
        attempt += 1
        status_payload = execute_graph_request(
            session=session,
            method="GET",
            url=endpoint,
            access_token=access_token,
        )
        async_status = status_payload.get("async_status", "Unknown")
        pct_complete = status_payload.get("async_percent_completion", 0)

        logger.info(
            "[Step 2/3] Polling #%d report_run_id=%s | status=%s | progress=%s%%",
            attempt,
            report_run_id,
            async_status,
            pct_complete,
        )

        if async_status == ASYNC_SUCCESS_STATUS:
            return status_payload

        if async_status in ASYNC_FAILURE_STATUSES:
            raise MetaAsyncReportError(
                f"Async report job terminated with status '{async_status}': {status_payload}"
            )

        sleep_fn(poll_interval_sec)

    raise MetaAsyncReportError(
        f"Timed out waiting for async report job (report_run_id={report_run_id}) after {max_wait_sec}s."
    )


def stream_async_report_rows(
    session: requests.Session,
    access_token: str,
    report_run_id: str,
    api_version: str = "v21.0",
    page_limit: int = 500,
) -> Generator[Dict[str, Any], None, None]:
    """Step 3: Stream all completed report rows from GET /{report-run-id}/insights."""
    endpoint = build_insights_endpoint(api_version=api_version, node_id=report_run_id, edge="insights")
    params: Optional[Dict[str, Any]] = {"limit": page_limit}
    next_url: Optional[str] = endpoint
    page_num = 0

    while next_url:
        page_num += 1
        logger.info("[Step 3/3] Fetching result page #%d for report_run_id=%s", page_num, report_run_id)
        payload = execute_graph_request(
            session=session,
            method="GET",
            url=next_url,
            access_token=access_token,
            params=params,
        )
        params = None  # Query parameters are embedded inside `paging.next`

        yield from payload.get("data", [])
        next_url = payload.get("paging", {}).get("next")


def generate_simulated_async_report(account_id: str, target_date: str) -> Tuple[str, List[Dict[str, Any]]]:
    """Pure simulation of Meta's 3-step Async Report lifecycle for local `--dry-run` testing."""
    mock_run_id = f"999888777{target_date.replace('-', '')}"
    logger.info("[Step 1/3] [DRY-RUN] Simulating POST /%s/insights -> report_run_id=%s", account_id, mock_run_id)

    for pct, status in ((35, "Job Running"), (100, "Job Completed")):
        logger.info(
            "[Step 2/3] [DRY-RUN] Polling report_run_id=%s | status=%s | progress=%d%%",
            mock_run_id,
            status,
            pct,
        )

    logger.info("[Step 3/3] [DRY-RUN] Streaming rows from /%s/insights", mock_run_id)
    sample_rows = [
        {
            "account_id": account_id,
            "date_start": target_date,
            "date_stop": target_date,
            "campaign_id": "120210000001",
            "campaign_name": "ACME_CONV_SERUM01_BROAD_2026Q4",
            "adset_id": "120210000101",
            "adset_name": "US_F25-44_OPEN_AUTO",
            "ad_id": "120210001001",
            "ad_name": "ACME_CONV_SERUM01_PROBLEM-SOLUTION_VISUAL-SPLIT_ED01_20261201",
            "creative_id": "99001001",
            "impressions": "148500",
            "reach": "119200",
            "spend": "2450.00",
            "clicks": "3420",
            "inline_link_clicks": "2380",
            "actions": [
                {"action_type": "video_view", "value": "54945"},
                {"action_type": "video_6_sec_watched", "value": "28215"},
                {"action_type": "purchase", "value": "64"},
            ],
            "video_p25_watched_actions": [{"action_type": "video_view", "value": "31200"}],
            "video_thruplay_watched_actions": [{"action_type": "video_view", "value": "14800"}],
        },
        {
            "account_id": account_id,
            "date_start": target_date,
            "date_stop": target_date,
            "campaign_id": "120210000001",
            "campaign_name": "ACME_CONV_SERUM01_BROAD_2026Q4",
            "adset_id": "120210000101",
            "adset_name": "US_F25-44_OPEN_AUTO",
            "ad_id": "120210001002",
            "ad_name": "ACME_CONV_SERUM01_SOCIAL-PROOF_UGC-HOOK_ED02_20261203",
            "creative_id": "99001002",
            "impressions": "96200",
            "reach": "81400",
            "spend": "1680.00",
            "clicks": "1950",
            "inline_link_clicks": "1290",
            "actions": [
                {"action_type": "video_view", "value": "27898"},
                {"action_type": "video_6_sec_watched", "value": "13468"},
                {"action_type": "purchase", "value": "31"},
            ],
            "video_p25_watched_actions": [{"action_type": "video_view", "value": "15900"}],
            "video_thruplay_watched_actions": [{"action_type": "video_view", "value": "7100"}],
        },
        {
            "account_id": account_id,
            "date_start": target_date,
            "date_stop": target_date,
            "campaign_id": "120210000002",
            "campaign_name": "ACME_CONV_CLEANSER02_LAL_2026Q4",
            "adset_id": "120210000201",
            "adset_name": "US_ALL18-45_PURCHASER-LAL3PCT_AUTO",
            "ad_id": "120210002001",
            "ad_name": "ACME_CONV_CLEANSER02_EDUCATIONAL_MYTH-BUST_ED01_20261205",
            "creative_id": "99002001",
            "impressions": "112400",
            "reach": "93100",
            "spend": "1920.00",
            "clicks": "2690",
            "inline_link_clicks": "1910",
            "actions": [
                {"action_type": "video_view", "value": "46084"},
                {"action_type": "video_6_sec_watched", "value": "24728"},
                {"action_type": "purchase", "value": "52"},
            ],
            "video_p25_watched_actions": [{"action_type": "video_view", "value": "27500"}],
            "video_thruplay_watched_actions": [{"action_type": "video_view", "value": "12400"}],
        },
    ]
    return mock_run_id, sample_rows


def extract_meta_async_insights(
    access_token: str,
    account_id: str,
    target_date: str,
    api_version: str = "v21.0",
    poll_interval_sec: float = 5.0,
    max_wait_sec: float = 600.0,
    dry_run: bool = False,
) -> Tuple[str, List[Dict[str, Any]]]:
    """High-level functional composition orchestrating the 3-step Async Report extraction."""
    if dry_run:
        return generate_simulated_async_report(account_id=account_id, target_date=target_date)

    with requests.Session() as session:
        session.headers.update({"Accept": "application/json"})
        report_run_id = create_async_report_job(
            session=session,
            access_token=access_token,
            account_id=account_id,
            target_date=target_date,
            api_version=api_version,
        )
        poll_async_report_status(
            session=session,
            access_token=access_token,
            report_run_id=report_run_id,
            api_version=api_version,
            poll_interval_sec=poll_interval_sec,
            max_wait_sec=max_wait_sec,
        )
        rows = list(
            stream_async_report_rows(
                session=session,
                access_token=access_token,
                report_run_id=report_run_id,
                api_version=api_version,
            )
        )
    return report_run_id, rows
