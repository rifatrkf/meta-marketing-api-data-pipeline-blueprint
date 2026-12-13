{{ config(materialized='view') }}

/*
  Layer: STAGING
  Purpose:
    Filters valid paid orders attributed to Meta paid social traffic and
    normalizes `utm_content` for deterministic creative attribution joins.
*/

SELECT
    TRIM(order_id) AS order_id,
    DATE(order_created_at) AS order_date,
    TIMESTAMP(order_created_at) AS order_created_at,
    UPPER(TRIM(order_status)) AS order_status,
    LOWER(TRIM(utm_source)) AS utm_source,
    LOWER(TRIM(utm_medium)) AS utm_medium,
    UPPER(TRIM(utm_content)) AS normalized_creative_key,
    UPPER(TRIM(sku_code)) AS sku_code,
    CAST(COALESCE(item_quantity, 0) AS INT64) AS item_quantity,
    CAST(COALESCE(gross_merchandise_value, 0) AS NUMERIC) AS gross_merchandise_value,
    CAST(COALESCE(net_order_revenue, 0) AS NUMERIC) AS net_order_revenue
FROM {{ ref('raw_ecommerce__orders') }}
WHERE UPPER(TRIM(order_status)) IN ('PAID', 'PROCESSING', 'SHIPPED', 'COMPLETED')
  AND LOWER(TRIM(utm_source)) IN ('facebook', 'instagram', 'meta', 'fb', 'ig')
  AND utm_content IS NOT NULL
  AND TRIM(utm_content) != ''
