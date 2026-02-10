{{
    config(
        materialized='incremental',
        unique_key=['customer_id', 'analysis_date'],
        schema='ANALYTICS',
        tags=['marts', 'customer', 'behavior']
    )
}}

WITH customer_events AS (
    SELECT
        customer_id,
        DATE(event_timestamp) as analysis_date,
        event_type,
        session_id,
        category,
        total_amount,
        device_type,
        country
    FROM {{ ref('stg_kafka_events') }}
    WHERE customer_id IS NOT NULL
    {% if is_incremental() %}
    AND DATE(event_timestamp) > (SELECT MAX(analysis_date) FROM {{ this }})
    {% endif %}
),

customer_metrics AS (
    SELECT
        customer_id,
        analysis_date,
        country,
        COUNT(DISTINCT session_id) as sessions,
        COUNT(DISTINCT CASE WHEN event_type = 'VIEW' THEN event_id END) as views,
        COUNT(DISTINCT CASE WHEN event_type = 'ADD_TO_CART' THEN event_id END) as cart_adds,
        COUNT(DISTINCT CASE WHEN event_type = 'PURCHASE' THEN event_id END) as purchases,
        SUM(CASE WHEN event_type = 'PURCHASE' THEN total_amount ELSE 0 END) as revenue,
        COUNT(DISTINCT category) as categories_browsed,
        COUNT(DISTINCT device_type) as devices_used
    FROM customer_events
    GROUP BY customer_id, analysis_date, country
),

funnel_metrics AS (
    SELECT
        customer_id,
        analysis_date,
        country,
        sessions,
        views,
        cart_adds,
        purchases,
        revenue,
        categories_browsed,
        devices_used,
        CASE WHEN views > 0 THEN ROUND(100.0 * cart_adds / views, 2) ELSE 0 END as view_to_cart_rate,
        CASE WHEN cart_adds > 0 THEN ROUND(100.0 * purchases / cart_adds, 2) ELSE 0 END as cart_to_purchase_rate,
        CASE WHEN views > 0 THEN ROUND(100.0 * purchases / views, 2) ELSE 0 END as overall_conversion_rate
    FROM customer_metrics
)

SELECT
    customer_id,
    analysis_date,
    country,
    sessions,
    views,
    cart_adds,
    purchases,
    revenue,
    categories_browsed,
    devices_used,
    view_to_cart_rate,
    cart_to_purchase_rate,
    overall_conversion_rate,
    CASE
        WHEN purchases > 0 THEN 'Converted'
        WHEN cart_adds > 0 THEN 'Cart Abandoner'
        WHEN views > 0 THEN 'Browser'
        ELSE 'Unknown'
    END as customer_stage,
    CURRENT_TIMESTAMP() as dbt_updated_at
FROM funnel_metrics
