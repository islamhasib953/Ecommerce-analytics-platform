-- Hourly Sales Patterns - Time-based Business Intelligence
-- Peak hours, Customer behavior patterns, Staffing optimization

{{
    config(
        materialized='table',
        schema='ANALYTICS',
        tags=['hourly', 'patterns', 'optimization']
    )
}}

WITH hourly_metrics AS (
    SELECT
        event_hour,
        day_of_week,
        
        -- Purchase metrics
        COUNT(DISTINCT CASE WHEN event_type = 'PURCHASE' THEN event_id END) AS total_purchases,
        SUM(CASE WHEN event_type = 'PURCHASE' THEN total_amount ELSE 0 END) AS total_revenue,
        AVG(CASE WHEN event_type = 'PURCHASE' THEN total_amount END) AS avg_order_value,
        SUM(CASE WHEN event_type = 'PURCHASE' THEN quantity ELSE 0 END) AS total_items_sold,
        
        -- Activity metrics
        COUNT(DISTINCT CASE WHEN event_type = 'VIEW' THEN event_id END) AS total_views,
        COUNT(DISTINCT CASE WHEN event_type = 'ADD_TO_CART' THEN event_id END) AS total_add_to_cart,
        
        -- Customer metrics
        COUNT(DISTINCT customer_id) AS unique_users,
        COUNT(DISTINCT session_id) AS unique_sessions,
        COUNT(DISTINCT CASE WHEN event_type = 'PURCHASE' THEN customer_id END) AS unique_buyers,
        
        -- Geography & Device
        COUNT(DISTINCT country) AS countries_active,
        COUNT(DISTINCT device_type) AS device_types,
        
        -- Event count
        COUNT(*) AS total_events
        
    FROM {{ ref('stg_kafka_events') }}
    GROUP BY event_hour, day_of_week
),

hourly_aggregated AS (
    SELECT
        event_hour,
        SUM(total_purchases) AS total_purchases,
        SUM(total_revenue) AS total_revenue,
        AVG(avg_order_value) AS avg_order_value,
        SUM(total_items_sold) AS total_items_sold,
        SUM(total_views) AS total_views,
        SUM(total_add_to_cart) AS total_add_to_cart,
        SUM(unique_users) AS total_unique_users,
        SUM(unique_sessions) AS total_sessions,
        SUM(unique_buyers) AS total_buyers,
        AVG(countries_active) AS avg_countries_active,
        SUM(total_events) AS total_events,
        
        -- Weekend vs Weekday split
        SUM(CASE WHEN day_of_week IN ('Saturday', 'Sunday') THEN total_purchases ELSE 0 END) AS weekend_purchases,
        SUM(CASE WHEN day_of_week NOT IN ('Saturday', 'Sunday') THEN total_purchases ELSE 0 END) AS weekday_purchases,
        SUM(CASE WHEN day_of_week IN ('Saturday', 'Sunday') THEN total_revenue ELSE 0 END) AS weekend_revenue,
        SUM(CASE WHEN day_of_week NOT IN ('Saturday', 'Sunday') THEN total_revenue ELSE 0 END) AS weekday_revenue
    FROM hourly_metrics
    GROUP BY event_hour
)

SELECT
    event_hour,
    
    -- Revenue & Sales
    ROUND(total_revenue, 2) AS total_revenue,
    total_purchases,
    ROUND(avg_order_value, 2) AS avg_order_value,
    total_items_sold,
    ROUND(total_items_sold::FLOAT / NULLIF(total_purchases, 0), 2) AS items_per_order,
    
    -- Activity Metrics
    total_views,
    total_add_to_cart,
    total_events,
    total_sessions,
    ROUND(total_events::FLOAT / NULLIF(total_sessions, 0), 2) AS events_per_session,
    
    -- Customer Metrics
    total_unique_users,
    total_buyers,
    ROUND((total_buyers::FLOAT / NULLIF(total_unique_users, 0)) * 100, 2) AS user_to_buyer_conversion_pct,
    ROUND(avg_countries_active, 1) AS avg_countries_active,
    
    -- Conversion Rates
    CASE 
        WHEN total_views > 0 
        THEN ROUND((total_purchases::FLOAT / total_views) * 100, 2)
        ELSE 0 
    END AS view_to_purchase_rate_pct,
    CASE 
        WHEN total_add_to_cart > 0 
        THEN ROUND((total_purchases::FLOAT / total_add_to_cart) * 100, 2)
        ELSE 0 
    END AS cart_to_purchase_rate_pct,
    
    -- Weekend vs Weekday
    weekend_purchases,
    weekday_purchases,
    ROUND(weekend_revenue, 2) AS weekend_revenue,
    ROUND(weekday_revenue, 2) AS weekday_revenue,
    ROUND((weekend_revenue / NULLIF(total_revenue, 0)) * 100, 2) AS weekend_revenue_share_pct,
    
    -- Time Period Classification
    CASE
        WHEN event_hour BETWEEN 6 AND 8 THEN 'Early Morning (6-8)'
        WHEN event_hour BETWEEN 9 AND 11 THEN 'Morning Peak (9-11)'
        WHEN event_hour BETWEEN 12 AND 14 THEN 'Lunch Peak (12-14)'
        WHEN event_hour BETWEEN 15 AND 17 THEN 'Afternoon (15-17)'
        WHEN event_hour BETWEEN 18 AND 20 THEN 'Evening Peak (18-20)'
        WHEN event_hour BETWEEN 21 AND 23 THEN 'Night (21-23)'
        ELSE 'Midnight (0-5)'
    END AS time_period,
    
    -- Performance Indicators
    ROUND((total_revenue / NULLIF(AVG(total_revenue) OVER (), 0)) * 100, 2) AS revenue_vs_avg_pct,
    ROUND((total_purchases / NULLIF(AVG(total_purchases) OVER (), 0)) * 100, 2) AS orders_vs_avg_pct,
    
    -- Peak Hour Classification
    CASE
        WHEN total_revenue >= PERCENTILE_CONT(0.75) WITHIN GROUP (ORDER BY total_revenue) OVER () THEN 'Peak Hour'
        WHEN total_revenue >= PERCENTILE_CONT(0.50) WITHIN GROUP (ORDER BY total_revenue) OVER () THEN 'High Traffic'
        WHEN total_revenue >= PERCENTILE_CONT(0.25) WITHIN GROUP (ORDER BY total_revenue) OVER () THEN 'Moderate'
        ELSE 'Low Traffic'
    END AS traffic_classification,
    
    -- Hour Performance Score (0-100)
    ROUND(
        ((total_revenue / NULLIF(MAX(total_revenue) OVER (), 0)) * 40) +
        ((total_purchases / NULLIF(MAX(total_purchases) OVER (), 0)) * 30) +
        ((CASE WHEN total_views > 0 THEN (total_purchases::FLOAT / total_views) * 100 ELSE 0 END / 
          NULLIF(MAX(CASE WHEN total_views > 0 THEN (total_purchases::FLOAT / total_views) * 100 ELSE 0 END) OVER (), 0)) * 30),
        2
    ) AS hour_performance_score,
    
    -- Rankings
    ROW_NUMBER() OVER (ORDER BY total_revenue DESC) AS revenue_rank,
    ROW_NUMBER() OVER (ORDER BY total_purchases DESC) AS orders_rank,
    ROW_NUMBER() OVER (ORDER BY CASE WHEN total_views > 0 THEN (total_purchases::FLOAT / total_views) ELSE 0 END DESC) AS conversion_rank,
    
    CURRENT_TIMESTAMP() AS updated_at
    
FROM hourly_aggregated
ORDER BY event_hour
