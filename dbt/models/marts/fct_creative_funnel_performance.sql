{{
  config(
    materialized = 'incremental',
    unique_key = 'creative_daily_sk',
    partition_by = {
      "field": "event_date",
      "data_type": "date",
      "granularity": "day"
    },
    cluster_by = ["brand_code", "product_sku", "creative_angle", "hook_type"]
  )
}}

/*
  Layer: MARTS
  Model: fct_creative_funnel_performance
  Purpose:
    Combines enriched Meta Ads creative telemetry with attributed e-commerce
    order outcomes to compute Controllable Input Metrics (CPM, CTR, Hook Rate,
    6s Focus Rate) and Dependent Output Metrics (CVR, CPA, Net ROAS).
*/

WITH ads AS (
    SELECT *
    FROM {{ ref('int_creative__taxonomy_enriched') }}
    {% if is_incremental() %}
      -- Re-process a 3-day lookback window to accommodate T-1 attribution stabilization
      WHERE event_date >= DATE_SUB(CURRENT_DATE(), INTERVAL 3 DAY)
    {% endif %}
),

orders AS (
    SELECT *
    FROM {{ ref('int_creative__orders_attributed') }}
    {% if is_incremental() %}
      WHERE order_date >= DATE_SUB(CURRENT_DATE(), INTERVAL 3 DAY)
    {% endif %}
)

SELECT
    TO_HEX(SHA256(CONCAT(CAST(a.event_date AS STRING), '|', a.normalized_creative_key))) AS creative_daily_sk,
    a.event_date,
    a.normalized_creative_key AS creative_code,

    -- Creative Taxonomy Dimensions
    a.brand_code,
    a.objective_code,
    a.product_sku,
    a.creative_angle,
    a.hook_type,
    a.editor_code,
    a.launch_date_tag,
    a.active_ad_variants,

    -- Delivery & Commerce Volumes
    a.impressions,
    a.reach,
    a.ad_spend,
    a.link_clicks,
    a.video_3s_views,
    a.video_6s_views,
    COALESCE(o.attributed_orders, 0) AS attributed_orders,
    COALESCE(o.attributed_units_sold, 0) AS attributed_units_sold,
    COALESCE(o.gross_revenue, 0) AS gross_revenue,
    COALESCE(o.net_revenue, 0) AS net_revenue,

    -- Controllable Input Metrics (Creative & Auction Levers)
    ROUND(SAFE_DIVIDE(a.ad_spend, a.impressions) * 1000, 2) AS cpm,
    ROUND(SAFE_DIVIDE(a.link_clicks, a.impressions) * 100, 4) AS ctr_pct,
    ROUND(SAFE_DIVIDE(a.video_3s_views, a.impressions) * 100, 2) AS hook_rate_3s_pct,
    ROUND(SAFE_DIVIDE(a.video_6s_views, a.impressions) * 100, 2) AS focus_rate_6s_pct,
    ROUND(SAFE_DIVIDE(a.video_6s_views, a.video_3s_views) * 100, 2) AS hold_rate_6s_over_3s_pct,

    -- Dependent Output Metrics (Downstream Business Outcomes)
    ROUND(SAFE_DIVIDE(COALESCE(o.attributed_orders, 0), a.link_clicks) * 100, 4) AS cvr_pct,
    ROUND(SAFE_DIVIDE(a.ad_spend, COALESCE(o.attributed_orders, 0)), 2) AS cpa,
    ROUND(SAFE_DIVIDE(COALESCE(o.net_revenue, 0), a.ad_spend), 4) AS net_roas

FROM ads AS a
LEFT JOIN orders AS o
    ON a.event_date = o.order_date
   AND a.normalized_creative_key = o.normalized_creative_key
