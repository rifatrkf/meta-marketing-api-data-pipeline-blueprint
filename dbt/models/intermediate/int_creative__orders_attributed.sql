{{ config(materialized='ephemeral') }}

/*
  Layer: INTERMEDIATE
  Purpose:
    Aggregates paid e-commerce orders, units sold, gross revenue, and net revenue
    at the daily creative grain (`order_date` + `normalized_creative_key`).
*/

SELECT
    order_date,
    normalized_creative_key,
    COUNT(DISTINCT order_id) AS attributed_orders,
    SUM(item_quantity) AS attributed_units_sold,
    SUM(gross_merchandise_value) AS gross_revenue,
    SUM(net_order_revenue) AS net_revenue
FROM {{ ref('stg_ecommerce__orders') }}
GROUP BY 1, 2
