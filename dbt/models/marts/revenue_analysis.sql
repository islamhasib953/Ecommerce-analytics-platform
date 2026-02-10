{{
    config(
        materialized='table',
        schema='ANALYTICS',
        tags=['marts', 'revenue', 'analytics']
    )
}}

WITH historical_purchases AS (
    SELECT
        event_date,
        event_hour,
        day_of_week,
        category,
        country,
        payment_method,
        COUNT(*) as purchase_count,
        SUM(total_amount) as revenue,
        AVG(total_amount) as avg_order_value,
        MIN(total_amount) as min_order_value,
        MAX(total_amount) as max_order_value,
        COUNT(DISTINCT customer_id) as unique_customers
    FROM {{ ref('stg_kafka_events') }}
    WHERE event_type = 'PURCHASE' AND total_amount > 0
    GROUP BY 1, 2, 3, 4, 5, 6
)

SELECT
    event_date,
    event_hour,
    day_of_week,
    category,
    country,
    payment_method,
    purchase_count,
    ROUND(revenue, 2) as revenue,
    ROUND(avg_order_value, 2) as avg_order_value,
    ROUND(min_order_value, 2) as min_order_value,
    ROUND(max_order_value, 2) as max_order_value,
    unique_customers,
    ROUND(revenue / NULLIF(unique_customers, 0), 2) as revenue_per_customer,
    CURRENT_TIMESTAMP() as dbt_updated_at
FROM historical_purchases
ORDER BY event_date DESC, event_hour DESC
