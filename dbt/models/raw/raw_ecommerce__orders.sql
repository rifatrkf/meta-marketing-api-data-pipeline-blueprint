{{ config(materialized='view') }}

/*
  Layer: RAW
  Purpose:
    Exposes raw Shop / E-Commerce order records ingested from the commerce API.
*/

SELECT
    order_id,
    order_created_at,
    order_status,
    utm_source,
    utm_medium,
    utm_campaign,
    utm_content,
    sku_code,
    item_quantity,
    gross_merchandise_value,
    net_order_revenue
FROM {{ source('raw_ecommerce', 'ecommerce_orders') }}
