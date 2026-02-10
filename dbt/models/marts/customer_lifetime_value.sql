{{
    config(
        materialized='table',
        schema='ANALYTICS',
        tags=['customer', 'clv']
    )
}}


WITH customer_purchases AS (
    SELECT
        customer_id,
        COUNT(DISTINCT event_id) AS total_orders,
        SUM(total_amount) AS lifetime_value,
        AVG(total_amount) AS avg_order_value,
        SUM(quantity) AS total_items_purchased,
        COUNT(DISTINCT product_id) AS unique_products_purchased,
        COUNT(DISTINCT category) AS unique_categories_purchased,
        MIN(event_date) AS first_purchase_date,
        MAX(event_date) AS last_purchase_date,
        DATEDIFF(day, MIN(event_date), MAX(event_date)) AS customer_lifespan_days
    FROM {{ ref('stg_kafka_events') }}
    WHERE event_type = 'PURCHASE'
    GROUP BY customer_id
),

customer_activity AS (
    SELECT
        customer_id,
        COUNT(DISTINCT CASE WHEN event_type = 'VIEW' THEN event_id END) AS total_views,
        COUNT(DISTINCT CASE WHEN event_type = 'ADD_TO_CART' THEN event_id END) AS total_add_to_cart,
        COUNT(DISTINCT session_id) AS total_sessions,
        COUNT(DISTINCT device_type) AS device_types_used
    FROM {{ ref('stg_kafka_events') }}
    GROUP BY customer_id
),

rfm_metrics AS (
    SELECT
        customer_id,
        DATEDIFF(day, MAX(event_date), CURRENT_DATE()) AS recency_days,
        COUNT(DISTINCT event_id) AS frequency,
        SUM(total_amount) AS monetary
    FROM {{ ref('stg_kafka_events') }}
    WHERE event_type = 'PURCHASE'
    GROUP BY customer_id
)

SELECT
    p.customer_id,
    p.total_orders,
    p.lifetime_value,
    ROUND(p.avg_order_value, 2) AS avg_order_value,
    p.total_items_purchased,
    p.unique_products_purchased,
    p.unique_categories_purchased,
    a.total_views,
    a.total_add_to_cart,
    a.total_sessions,
    a.device_types_used,
    p.first_purchase_date,
    p.last_purchase_date,
    p.customer_lifespan_days,
    r.recency_days,
    r.frequency,
    ROUND(r.monetary, 2) AS monetary_value,
    CASE
        WHEN r.recency_days <= 30 AND r.frequency >= 5 AND r.monetary >= 1000 THEN 'VIP'
        WHEN r.recency_days <= 60 AND r.frequency >= 3 AND r.monetary >= 500 THEN 'Loyal'
        WHEN r.recency_days <= 90 AND r.frequency >= 2 THEN 'Regular'
        WHEN r.recency_days > 90 AND r.frequency >= 2 THEN 'At Risk'
        WHEN r.frequency = 1 THEN 'One-time'
        ELSE 'Casual'
    END AS customer_segment,
    ROUND((p.total_orders * 0.3) + (a.total_sessions * 0.2) + ((100 - LEAST(r.recency_days, 100)) * 0.3) + (p.lifetime_value * 0.2), 2) AS engagement_score
FROM customer_purchases p
LEFT JOIN customer_activity a ON p.customer_id = a.customer_id
LEFT JOIN rfm_metrics r ON p.customer_id = r.customer_id
ORDER BY lifetime_value DESC
