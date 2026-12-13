{{ config(materialized='view') }}

/*
  Layer: RAW
  Purpose:
    Exposes immutable raw Meta Marketing API Async Report records landed by the
    Python Extract-Load pipeline without business transformations.
*/

SELECT
    record_id,
    report_run_id,
    event_date,
    extracted_at_utc,
    account_id,
    campaign_id,
    campaign_name,
    adset_id,
    adset_name,
    ad_id,
    ad_name,
    creative_id,
    utm_content,
    impressions,
    reach,
    spend,
    clicks,
    link_clicks,
    video_3s_views,
    video_6s_views,
    video_p25_watched,
    video_thruplay_views
FROM {{ source('raw_meta_ads', 'meta_creative_insights') }}
