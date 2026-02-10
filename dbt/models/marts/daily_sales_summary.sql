-- Daily Sales Summary - Complete Business Metrics
-- KPIs: Revenue, Orders, Customers, Conversion, Performance Trends

{{
    config(
        materialized='table',
        schema='ANALYTICS',
        tags=['daily', 'revenue', 'kpi']
    )
}}

WITH daily_purchases AS (
    SELECT
        event_date,
        day_of_week,
        COUNT(DISTINCT event_id) AS total_orders,
        COUNT(DISTINCT customer_id) AS unique_customers,
        SUM(total_amount) AS total_revenue,
        AVG(total_amount) AS avg_order_value,
        MEDIAN(total_amount) AS median_order_value,
        SUM(quantity) AS total_items_sold,
        COUNT(DISTINCT product_id) AS unique_products_sold,
        COUNT(DISTINCT category) AS unique_categories,
        COUNT(DISTINCT country) AS countries_served,
        SUM(CASE WHEN discount > 0 THEN 1 ELSE 0 END) AS discounted_orders,
        SUM(discount) AS total_discount_amount
    FROM {{ ref('stg_kafka_events') }}
    WHERE event_type = 'PURCHASE'
    GROUP BY event_date, day_of_week
),

daily_activity AS (
    SELECT
        event_date,
        COUNT(DISTINCT CASE WHEN event_type = 'VIEW' THEN event_id END) AS total_views,
        COUNT(DISTINCT CASE WHEN event_type = 'ADD_TO_CART' THEN event_id END) AS total_add_to_cart,
        COUNT(DISTINCT CASE WHEN event_type = 'VIEW' THEN customer_id END) AS unique_viewers,
        COUNT(DISTINCT session_id) AS total_sessions,
        COUNT(DISTINCT device_type) AS device_types_used
    FROM {{ ref('stg_kafka_events') }}
    GROUP BY event_date
),

daily_performance AS (
    SELECT
        event_date,
        total_orders,
        unique_customers,
        total_revenue,
        LAG(total_revenue, 1) OVER (ORDER BY event_date) AS prev_day_revenue,
        LAG(total_revenue, 7) OVER (ORDER BY event_date) AS prev_week_revenue,
        AVG(total_revenue) OVER (ORDER BY event_date ROWS BETWEEN 6 PRECEDING AND CURRENT ROW) AS revenue_7day_avg,
        AVG(total_orders) OVER (ORDER BY event_date ROWS BETWEEN 6 PRECEDING AND CURRENT ROW) AS orders_7day_avg
    FROM daily_purchases
)

SELECT
    p.event_date,
    p.day_of_week,
    -- Revenue Metrics
    p.total_revenue,
    p.avg_order_value,
    p.median_order_value,
    p.total_discount_amount,
    ROUND((p.total_discount_amount / NULLIF(p.total_revenue, 0)) * 100, 2) AS discount_rate_pct,
    
    -- Order Metrics
    p.total_orders,
    p.total_items_sold,
    ROUND(p.total_items_sold::FLOAT / NULLIF(p.total_orders, 0), 2) AS items_per_order,
    p.discounted_orders,
    ROUND((p.discounted_orders::FLOAT / NULLIF(p.total_orders, 0)) * 100, 2) AS discounted_orders_pct,
    
    -- Customer Metrics
    p.unique_customers,
    ROUND(p.total_revenue / NULLIF(p.unique_customers, 0), 2) AS revenue_per_customer,
    ROUND(p.total_orders::FLOAT / NULLIF(p.unique_customers, 0), 2) AS orders_per_customer,
    
    -- Product & Category Metrics
    p.unique_products_sold,
    p.unique_categories,
    p.countries_served,
    
    -- Activity Metrics
    a.total_views,
    a.total_add_to_cart,
    a.unique_viewers,
    a.total_sessions,
    a.device_types_used,
    
    -- Conversion Metrics
    CASE 
        WHEN a.total_views > 0 
        THEN ROUND((p.total_orders::FLOAT / a.total_views) * 100, 2)
        ELSE 0 
    END AS view_to_purchase_rate_pct,
    CASE
        WHEN a.total_add_to_cart > 0
        THEN ROUND((p.total_orders::FLOAT / a.total_add_to_cart) * 100, 2)
        ELSE 0
    END AS cart_to_purchase_rate_pct,
    CASE
        WHEN a.unique_viewers > 0
        THEN ROUND((p.unique_customers::FLOAT / a.unique_viewers) * 100, 2)
        ELSE 0
    END AS visitor_to_customer_rate_pct,
    
    -- Growth Metrics
    perf.prev_day_revenue,
    perf.prev_week_revenue,
    ROUND(((p.total_revenue - perf.prev_day_revenue) / NULLIF(perf.prev_day_revenue, 0)) * 100, 2) AS day_over_day_growth_pct,
    ROUND(((p.total_revenue - perf.prev_week_revenue) / NULLIF(perf.prev_week_revenue, 0)) * 100, 2) AS week_over_week_growth_pct,
    perf.revenue_7day_avg,
    perf.orders_7day_avg,
    
    -- Performance Indicators
    CASE 
        WHEN p.total_revenue > perf.revenue_7day_avg THEN 'Above Average'
        WHEN p.total_revenue < perf.revenue_7day_avg THEN 'Below Average'
        ELSE 'Average'
    END AS revenue_performance,
    
    CURRENT_TIMESTAMP() AS updated_at
    
FROM daily_purchases p
LEFT JOIN daily_activity a ON p.event_date = a.event_date
LEFT JOIN daily_performance perf ON p.event_date = perf.event_date
ORDER BY p.event_date DESC
