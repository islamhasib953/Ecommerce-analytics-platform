-- Product Performance Analysis - Complete Business Intelligence
-- Revenue, Trends, Inventory Velocity, Customer Insights by Product

{{
    config(
        materialized='table',
        schema='ANALYTICS',
        tags=['product', 'performance', 'inventory']
    )
}}

WITH product_metrics AS (
    SELECT
        product_id,
        product_name,
        category,
        
        -- Purchase metrics
        COUNT(DISTINCT CASE WHEN event_type = 'PURCHASE' THEN event_id END) AS total_purchases,
        SUM(CASE WHEN event_type = 'PURCHASE' THEN total_amount ELSE 0 END) AS total_revenue,
        SUM(CASE WHEN event_type = 'PURCHASE' THEN quantity ELSE 0 END) AS total_quantity_sold,
        AVG(CASE WHEN event_type = 'PURCHASE' THEN price END) AS avg_selling_price,
        MIN(CASE WHEN event_type = 'PURCHASE' THEN price END) AS min_price,
        MAX(CASE WHEN event_type = 'PURCHASE' THEN price END) AS max_price,
        SUM(CASE WHEN event_type = 'PURCHASE' AND discount > 0 THEN 1 ELSE 0 END) AS discounted_sales,
        AVG(CASE WHEN event_type = 'PURCHASE' THEN discount END) AS avg_discount_pct,
        
        -- Engagement metrics
        COUNT(DISTINCT CASE WHEN event_type = 'VIEW' THEN event_id END) AS total_views,
        COUNT(DISTINCT CASE WHEN event_type = 'ADD_TO_CART' THEN event_id END) AS total_add_to_cart,
        COUNT(DISTINCT CASE WHEN event_type = 'VIEW' THEN customer_id END) AS unique_viewers,
        
        -- Customer metrics
        COUNT(DISTINCT CASE WHEN event_type = 'PURCHASE' THEN customer_id END) AS unique_buyers,
        COUNT(DISTINCT CASE WHEN event_type = 'PURCHASE' THEN country END) AS countries_sold,
        
        -- Time metrics
        MAX(CASE WHEN event_type = 'PURCHASE' THEN event_timestamp END) AS last_purchase_timestamp,
        MIN(CASE WHEN event_type = 'PURCHASE' THEN event_timestamp END) AS first_purchase_timestamp,
        COUNT(DISTINCT CASE WHEN event_type = 'PURCHASE' THEN event_date END) AS selling_days
        
    FROM {{ ref('stg_kafka_events') }}
    GROUP BY product_id, product_name, category
),

product_7day_trend AS (
    SELECT
        product_id,
        SUM(CASE WHEN event_type = 'PURCHASE' THEN total_amount ELSE 0 END) AS revenue_last_7days,
        COUNT(DISTINCT CASE WHEN event_type = 'PURCHASE' THEN event_id END) AS orders_last_7days
    FROM {{ ref('stg_kafka_events') }}
    WHERE event_date >= DATEADD(day, -7, CURRENT_DATE)
    GROUP BY product_id
)

SELECT
    m.product_id,
    m.product_name,
    m.category,
    
    -- Revenue Metrics
    ROUND(m.total_revenue, 2) AS total_revenue,
    ROUND(m.avg_selling_price, 2) AS avg_selling_price,
    ROUND(m.min_price, 2) AS min_price,
    ROUND(m.max_price, 2) AS max_price,
    ROUND(m.total_revenue / NULLIF(m.total_purchases, 0), 2) AS revenue_per_order,
    
    -- Sales Metrics
    m.total_purchases,
    m.total_quantity_sold,
    ROUND(m.total_quantity_sold::FLOAT / NULLIF(m.total_purchases, 0), 2) AS avg_quantity_per_order,
    m.discounted_sales,
    ROUND(m.avg_discount_pct, 2) AS avg_discount_pct,
    ROUND((m.discounted_sales::FLOAT / NULLIF(m.total_purchases, 0)) * 100, 2) AS discount_usage_pct,
    
    -- Engagement Metrics
    m.total_views,
    m.total_add_to_cart,
    m.unique_viewers,
    m.unique_buyers,
    
    -- Conversion Rates
    CASE 
        WHEN m.total_views > 0 
        THEN ROUND((m.total_purchases::FLOAT / m.total_views) * 100, 2)
        ELSE 0 
    END AS view_to_purchase_rate_pct,
    CASE
        WHEN m.total_add_to_cart > 0
        THEN ROUND((m.total_purchases::FLOAT / m.total_add_to_cart) * 100, 2)
        ELSE 0
    END AS cart_to_purchase_rate_pct,
    CASE
        WHEN m.unique_viewers > 0
        THEN ROUND((m.unique_buyers::FLOAT / m.unique_viewers) * 100, 2)
        ELSE 0
    END AS viewer_to_buyer_rate_pct,
    
    -- Inventory Velocity & Performance
    m.selling_days,
    ROUND(m.total_quantity_sold::FLOAT / NULLIF(m.selling_days, 0), 2) AS avg_daily_sales_velocity,
    DATEDIFF(hour, m.last_purchase_timestamp, CURRENT_TIMESTAMP()) AS hours_since_last_sale,
    m.countries_sold,
    
    -- Recent Performance (7-Day)
    COALESCE(t.revenue_last_7days, 0) AS revenue_last_7days,
    COALESCE(t.orders_last_7days, 0) AS orders_last_7days,
    CASE 
        WHEN COALESCE(t.revenue_last_7days, 0) > 0 THEN 'Active'
        WHEN DATEDIFF(day, m.last_purchase_timestamp, CURRENT_TIMESTAMP()) <= 7 THEN 'Recent'
        WHEN DATEDIFF(day, m.last_purchase_timestamp, CURRENT_TIMESTAMP()) <= 30 THEN 'Slow'
        ELSE 'Inactive'
    END AS product_status,
    
    -- Performance Score (Multi-factor)
    ROUND(
        (m.total_revenue * 0.35) + 
        (m.total_purchases * 10 * 0.25) + 
        (m.unique_buyers * 5 * 0.20) + 
        (m.total_views * 0.01 * 0.10) +
        (COALESCE(t.revenue_last_7days, 0) * 2 * 0.10),
        2
    ) AS performance_score,
    
    -- Rankings
    ROW_NUMBER() OVER (ORDER BY m.total_revenue DESC) AS revenue_rank,
    ROW_NUMBER() OVER (ORDER BY m.total_purchases DESC) AS sales_rank,
    ROW_NUMBER() OVER (PARTITION BY m.category ORDER BY m.total_revenue DESC) AS category_revenue_rank,
    
    m.last_purchase_timestamp,
    m.first_purchase_timestamp,
    CURRENT_TIMESTAMP() AS updated_at
    
FROM product_metrics m
LEFT JOIN product_7day_trend t ON m.product_id = t.product_id
WHERE m.total_purchases > 0
ORDER BY m.total_revenue DESC
