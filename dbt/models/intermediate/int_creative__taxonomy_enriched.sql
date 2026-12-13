{{ config(materialized='ephemeral') }}

/*
  Layer: INTERMEDIATE
  Purpose:
    Parses the standardized creative naming convention:
    BRAND_OBJ_PRODUCT_ANGLE_HOOKTYPE_EDITOR_DATE
    (e.g., ACME_CONV_SERUM01_PROBLEM-SOLUTION_VISUAL-SPLIT_ED01_20261201)
    and aggregates delivery & video retention metrics by creative key and date.
*/

WITH parsed AS (
    SELECT
        event_date,
        ad_id,
        normalized_creative_key,
        SPLIT(normalized_creative_key, '_')[SAFE_OFFSET(0)] AS brand_code,
        SPLIT(normalized_creative_key, '_')[SAFE_OFFSET(1)] AS objective_code,
        SPLIT(normalized_creative_key, '_')[SAFE_OFFSET(2)] AS product_sku,
        SPLIT(normalized_creative_key, '_')[SAFE_OFFSET(3)] AS creative_angle,
        SPLIT(normalized_creative_key, '_')[SAFE_OFFSET(4)] AS hook_type,
        SPLIT(normalized_creative_key, '_')[SAFE_OFFSET(5)] AS editor_code,
        SPLIT(normalized_creative_key, '_')[SAFE_OFFSET(6)] AS launch_date_tag,
        impressions,
        reach,
        ad_spend,
        total_clicks,
        link_clicks,
        video_3s_views,
        video_6s_views,
        video_p25_watched,
        video_thruplay_views
    FROM {{ ref('stg_meta__creative_insights') }}
)

SELECT
    event_date,
    normalized_creative_key,
    COALESCE(ANY_VALUE(brand_code), 'UNCLASSIFIED') AS brand_code,
    COALESCE(ANY_VALUE(objective_code), 'UNCLASSIFIED') AS objective_code,
    COALESCE(ANY_VALUE(product_sku), 'UNCLASSIFIED') AS product_sku,
    COALESCE(ANY_VALUE(creative_angle), 'UNCLASSIFIED') AS creative_angle,
    COALESCE(ANY_VALUE(hook_type), 'UNCLASSIFIED') AS hook_type,
    COALESCE(ANY_VALUE(editor_code), 'UNCLASSIFIED') AS editor_code,
    ANY_VALUE(launch_date_tag) AS launch_date_tag,
    COUNT(DISTINCT ad_id) AS active_ad_variants,
    SUM(impressions) AS impressions,
    SUM(reach) AS reach,
    SUM(ad_spend) AS ad_spend,
    SUM(total_clicks) AS total_clicks,
    SUM(link_clicks) AS link_clicks,
    SUM(video_3s_views) AS video_3s_views,
    SUM(video_6s_views) AS video_6s_views,
    SUM(video_p25_watched) AS video_p25_watched,
    SUM(video_thruplay_views) AS video_thruplay_views
FROM parsed
GROUP BY 1, 2
