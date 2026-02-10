-- Category Performance Analysis - Strategic Business Insights
-- Revenue Trends, Market Share, Growth Opportunities by Category

{{
    config(
        materialized='table',
        schema='ANALYTICS',
        tags=['category', 'performance', 'strategic']
    )
}}

WITH category_daily AS (
    SELECT
        category,
        event_date,
        day_of_week,
        
        -- Sales metrics
        COUNT(DISTINCT CASE WHEN event_type = 'PURCHASE' THEN event_id END) AS daily_orders,
        SUM(CASE WHEN event_type = 'PURCHASE' THEN total_amount ELSE 0 END) AS daily_revenue,
        SUM(CASE WHEN event_type = 'PURCHASE' THEN quantity ELSE 0 END) AS daily_quantity_sold,
        AVG(CASE WHEN event_type = 'PURCHASE' THEN total_amount END) AS daily_avg_order_value,
        
        -- Engagement metrics
        COUNT(DISTINCT CASE WHEN event_type = 'VIEW' THEN event_id END) AS daily_views,
        COUNT(DISTINCT CASE WHEN event_type = 'ADD_TO_CART' THEN event_id END) AS daily_add_to_cart,
        
        -- Customer metrics
        COUNT(DISTINCT CASE WHEN event_type = 'PURCHASE' THEN customer_id END) AS daily_unique_buyers,
        COUNT(DISTINCT product_id) AS unique_products,
        COUNT(DISTINCT country) AS countries_served
        
    FROM {{ ref('stg_kafka_events') }}
    GROUP BY category, event_date, day_of_week
),

category_totals AS (
    SELECT
        category,
        COUNT(DISTINCT event_date) AS active_days,
        SUM(daily_orders) AS total_orders,
        SUM(daily_revenue) AS total_revenue,
        AVG(daily_revenue) AS avg_daily_revenue,
        STDDEV(daily_revenue) AS stddev_daily_revenue,
        SUM(daily_quantity_sold) AS total_quantity_sold,
        SUM(daily_views) AS total_views,
        SUM(daily_add_to_cart) AS total_add_to_cart,
        AVG(daily_avg_order_value) AS avg_order_value,
        COUNT(DISTINCT CASE WHEN daily_orders > 0 THEN event_date END) AS days_with_sales,
        MAX(event_date) AS last_sale_date,
        MIN(event_date) AS first_sale_date,
        SUM(daily_unique_buyers) AS total_customers,
        MAX(unique_products) AS max_unique_products,
        MAX(countries_served) AS max_countries
    FROM category_daily
    GROUP BY category
),

category_7day AS (
    SELECT
        category,
        SUM(daily_revenue) AS revenue_last_7days,
        SUM(daily_orders) AS orders_last_7days,
        AVG(daily_revenue) AS avg_daily_revenue_7d
    FROM category_daily
    WHERE event_date >= DATEADD(day, -7, CURRENT_DATE)
    GROUP BY category
),

category_growth AS (
    SELECT
        category,
        SUM(CASE WHEN event_date >= DATEADD(day, -7, CURRENT_DATE) THEN daily_revenue ELSE 0 END) AS revenue_week_current,
        SUM(CASE WHEN event_date >= DATEADD(day, -14, CURRENT_DATE) AND event_date < DATEADD(day, -7, CURRENT_DATE) THEN daily_revenue ELSE 0 END) AS revenue_week_previous
    FROM category_daily
    GROUP BY category
),

total_market AS (
    SELECT SUM(total_revenue) AS market_total_revenue
    FROM category_totals
)

SELECT
    t.category,
    
    -- Revenue Metrics
    ROUND(t.total_revenue, 2) AS total_revenue,
    ROUND(t.avg_daily_revenue, 2) AS avg_daily_revenue,
    ROUND(t.stddev_daily_revenue, 2) AS revenue_volatility,
    ROUND(t.avg_order_value, 2) AS avg_order_value,
    
    -- Sales Metrics
    t.total_orders,
    t.total_quantity_sold,
    ROUND(t.total_quantity_sold::FLOAT / NULLIF(t.total_orders, 0), 2) AS items_per_order,
    t.days_with_sales,
    t.active_days,
    
    -- Customer Metrics
    t.total_customers,
    ROUND(t.total_revenue / NULLIF(t.total_customers, 0), 2) AS revenue_per_customer,
    ROUND(t.total_orders::FLOAT / NULLIF(t.total_customers, 0), 2) AS orders_per_customer,
    
    -- Product & Geography
    t.max_unique_products AS unique_products,
    t.max_countries AS countries_served,
    
    -- Engagement Metrics
    t.total_views,
    t.total_add_to_cart,
    
    -- Conversion Rates
    CASE 
        WHEN t.total_views > 0 
        THEN ROUND((t.total_orders::FLOAT / t.total_views) * 100, 2)
        ELSE 0 
    END AS view_to_purchase_rate_pct,
    CASE
        WHEN t.total_add_to_cart > 0
        THEN ROUND((t.total_orders::FLOAT / t.total_add_to_cart) * 100, 2)
        ELSE 0
    END AS cart_to_purchase_rate_pct,
    
    -- Performance Indicators
    CASE
        WHEN t.active_days > 0
        THEN ROUND((t.days_with_sales::FLOAT / t.active_days) * 100, 2)
        ELSE 0
    END AS sales_consistency_pct,
    
    -- Recent Performance
    COALESCE(ROUND(s7.revenue_last_7days, 2), 0) AS revenue_last_7days,
    COALESCE(s7.orders_last_7days, 0) AS orders_last_7days,
    DATEDIFF(day, t.last_sale_date, CURRENT_DATE) AS days_since_last_sale,
    
    -- Growth Metrics
    ROUND(((g.revenue_week_current - g.revenue_week_previous) / NULLIF(g.revenue_week_previous, 0)) * 100, 2) AS week_over_week_growth_pct,
    CASE 
        WHEN g.revenue_week_current > g.revenue_week_previous THEN 'Growing'
        WHEN g.revenue_week_current < g.revenue_week_previous THEN 'Declining'
        ELSE 'Stable'
    END AS growth_trend,
    
    -- Market Share
    ROUND((t.total_revenue / NULLIF(m.market_total_revenue, 0)) * 100, 2) AS market_share_pct,
    
    -- Rankings
    ROW_NUMBER() OVER (ORDER BY t.total_revenue DESC) AS revenue_rank,
    ROW_NUMBER() OVER (ORDER BY t.total_orders DESC) AS sales_rank,
    ROW_NUMBER() OVER (ORDER BY COALESCE(s7.revenue_last_7days, 0) DESC) AS recent_performance_rank,
    
    -- Category Health Score (0-100)
    ROUND(
        LEAST(100, 
            (t.total_revenue / NULLIF(m.market_total_revenue, 0) * 100 * 30) + -- Market share weight
            (CASE WHEN t.total_views > 0 THEN (t.total_orders::FLOAT / t.total_views) * 100 ELSE 0 END * 25) + -- Conversion weight
            (CASE WHEN t.active_days > 0 THEN (t.days_with_sales::FLOAT / t.active_days) * 100 ELSE 0 END * 20) + -- Consistency weight
            (CASE WHEN DATEDIFF(day, t.last_sale_date, CURRENT_DATE) <= 1 THEN 25 ELSE GREATEST(0, 25 - DATEDIFF(day, t.last_sale_date, CURRENT_DATE)) END) -- Recency weight
        ), 2
    ) AS category_health_score,
    
    t.last_sale_date,
    t.first_sale_date,
    CURRENT_TIMESTAMP() AS updated_at
    
FROM category_totals t
CROSS JOIN total_market m
LEFT JOIN category_7day s7 ON t.category = s7.category
LEFT JOIN category_growth g ON t.category = g.category
ORDER BY t.total_revenue DESC
