{{ config(materialized='view') }}

/*
  Layer: STAGING
  Purpose:
    Cleans, type-casts, deduplicates (by latest `extracted_at_utc`), and
    standardizes join keys for Meta Marketing API creative insights.
*/

WITH deduplicated AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY account_id, DATE(event_date), ad_id
            ORDER BY TIMESTAMP(extracted_at_utc) DESC
        ) AS row_num
    FROM {{ ref('raw_meta__creative_insights') }}
)

SELECT
    record_id,
    report_run_id,
    DATE(event_date) AS event_date,
    TIMESTAMP(extracted_at_utc) AS extracted_at_utc,
    TRIM(account_id) AS account_id,
    TRIM(campaign_id) AS campaign_id,
    TRIM(campaign_name) AS campaign_name,
    TRIM(adset_id) AS adset_id,
    TRIM(adset_name) AS adset_name,
    TRIM(ad_id) AS ad_id,
    TRIM(ad_name) AS ad_name,
    TRIM(creative_id) AS creative_id,
    UPPER(TRIM(COALESCE(NULLIF(utm_content, ''), ad_name))) AS normalized_creative_key,
    CAST(COALESCE(impressions, 0) AS INT64) AS impressions,
    CAST(COALESCE(reach, 0) AS INT64) AS reach,
    CAST(COALESCE(spend, 0) AS NUMERIC) AS ad_spend,
    CAST(COALESCE(clicks, 0) AS INT64) AS total_clicks,
    CAST(COALESCE(link_clicks, 0) AS INT64) AS link_clicks,
    CAST(COALESCE(video_3s_views, 0) AS INT64) AS video_3s_views,
    CAST(COALESCE(video_6s_views, 0) AS INT64) AS video_6s_views,
    CAST(COALESCE(video_p25_watched, 0) AS INT64) AS video_p25_watched,
    CAST(COALESCE(video_thruplay_views, 0) AS INT64) AS video_thruplay_views
FROM deduplicated
WHERE row_num = 1
