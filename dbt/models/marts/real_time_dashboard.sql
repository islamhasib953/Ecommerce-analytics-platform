{{
    config(
        materialized='view',
        schema='ANALYTICS',
        tags=['marts', 'dashboard', 'real-time', 'live']
    )
}}

-- Real-time Dashboard - Live Business Metrics (Last 24 Hours)
-- Optimized for fast queries with Redis caching
WITH recent_events AS (
    SELECT
        event_id,
        event_type,
        event_timestamp,
        customer_id,
        session_id,
        product_id,
        product_name,
        category,
        total_amount,
        quantity,
        discount,
        country,
        city,
        device_type,
        payment_method,
        DATE_TRUNC('minute', event_timestamp) AS event_minute,
        DATE_TRUNC('hour', event_timestamp) AS event_hour
    FROM {{ ref('stg_kafka_events') }}
    WHERE event_timestamp >= DATEADD(hour, -24, CURRENT_TIMESTAMP())
),

-- Last Hour Metrics (Most Critical)
last_hour_summary AS (
    SELECT
        COUNT(*) AS total_events_1h,
        COUNT(DISTINCT customer_id) AS unique_customers_1h,
        COUNT(DISTINCT CASE WHEN event_type = 'PURCHASE' THEN event_id END) AS purchases_1h,
        SUM(CASE WHEN event_type = 'PURCHASE' THEN total_amount ELSE 0 END) AS revenue_1h,
        COUNT(DISTINCT CASE WHEN event_type = 'VIEW' THEN customer_id END) AS active_viewers_1h,
        COUNT(DISTINCT session_id) AS active_sessions_1h
    FROM recent_events
    WHERE event_timestamp >= DATEADD(hour, -1, CURRENT_TIMESTAMP())
),

-- Last 10 Minutes (Super Real-time)
last_10min_summary AS (
    SELECT
        COUNT(*) AS total_events_10m,
        COUNT(DISTINCT CASE WHEN event_type = 'PURCHASE' THEN event_id END) AS purchases_10m,
        SUM(CASE WHEN event_type = 'PURCHASE' THEN total_amount ELSE 0 END) AS revenue_10m,
        COUNT(DISTINCT customer_id) AS unique_customers_10m
    FROM recent_events
    WHERE event_timestamp >= DATEADD(minute, -10, CURRENT_TIMESTAMP())
),

-- Minute-by-Minute Trend (Last Hour)
minute_trend AS (
    SELECT
        event_minute,
        COUNT(*) AS events_count,
        COUNT(DISTINCT CASE WHEN event_type = 'PURCHASE' THEN event_id END) AS purchases,
        SUM(CASE WHEN event_type = 'PURCHASE' THEN total_amount ELSE 0 END) AS revenue,
        COUNT(DISTINCT customer_id) AS active_users
    FROM recent_events
    WHERE event_timestamp >= DATEADD(hour, -1, CURRENT_TIMESTAMP())
    GROUP BY event_minute
),

-- Hourly Trend (Last 24 Hours)
hourly_trend AS (
    SELECT
        event_hour,
        COUNT(*) AS total_events,
        COUNT(DISTINCT customer_id) AS unique_customers,
        COUNT(DISTINCT CASE WHEN event_type = 'VIEW' THEN event_id END) AS views,
        COUNT(DISTINCT CASE WHEN event_type = 'ADD_TO_CART' THEN event_id END) AS cart_adds,
        COUNT(DISTINCT CASE WHEN event_type = 'PURCHASE' THEN event_id END) AS purchases,
        SUM(CASE WHEN event_type = 'PURCHASE' THEN total_amount ELSE 0 END) AS revenue,
        CASE 
            WHEN COUNT(DISTINCT CASE WHEN event_type = 'VIEW' THEN event_id END) > 0
            THEN (COUNT(DISTINCT CASE WHEN event_type = 'PURCHASE' THEN event_id END)::FLOAT / 
                  COUNT(DISTINCT CASE WHEN event_type = 'VIEW' THEN event_id END)) * 100
            ELSE 0
        END AS conversion_rate
    FROM recent_events
    GROUP BY event_hour
),

-- Top Products (Real-time Trending)
top_products_rt AS (
    SELECT
        product_id,
        product_name,
        category,
        COUNT(DISTINCT CASE WHEN event_type = 'VIEW' THEN event_id END) AS views,
        COUNT(DISTINCT CASE WHEN event_type = 'ADD_TO_CART' THEN event_id END) AS cart_adds,
        COUNT(DISTINCT CASE WHEN event_type = 'PURCHASE' THEN event_id END) AS purchases,
        SUM(CASE WHEN event_type = 'PURCHASE' THEN total_amount ELSE 0 END) AS revenue,
        SUM(CASE WHEN event_type = 'PURCHASE' THEN quantity ELSE 0 END) AS units_sold,
        ROW_NUMBER() OVER (ORDER BY SUM(CASE WHEN event_type = 'PURCHASE' THEN total_amount ELSE 0 END) DESC) AS revenue_rank
    FROM recent_events
    WHERE product_id IS NOT NULL
    GROUP BY product_id, product_name, category
    LIMIT 20
),

-- Top Categories (Real-time)
top_categories_rt AS (
    SELECT
        category,
        COUNT(*) AS total_events,
        COUNT(DISTINCT CASE WHEN event_type = 'PURCHASE' THEN event_id END) AS purchases,
        SUM(CASE WHEN event_type = 'PURCHASE' THEN total_amount ELSE 0 END) AS revenue,
        COUNT(DISTINCT customer_id) AS unique_customers,
        AVG(CASE WHEN event_type = 'PURCHASE' THEN total_amount END) AS avg_order_value
    FROM recent_events
    WHERE category IS NOT NULL
    GROUP BY category
),

-- Geographic Heatmap (Real-time)
geographic_rt AS (
    SELECT
        country,
        COUNT(DISTINCT customer_id) AS customer_count,
        COUNT(DISTINCT CASE WHEN event_type = 'PURCHASE' THEN event_id END) AS purchases,
        SUM(CASE WHEN event_type = 'PURCHASE' THEN total_amount ELSE 0 END) AS revenue,
        COUNT(DISTINCT city) AS cities_count
    FROM recent_events
    WHERE country IS NOT NULL
    GROUP BY country
),

-- Device Analytics (Real-time)
device_rt AS (
    SELECT
        device_type,
        COUNT(*) AS events,
        COUNT(DISTINCT customer_id) AS users,
        COUNT(DISTINCT CASE WHEN event_type = 'PURCHASE' THEN event_id END) AS purchases,
        SUM(CASE WHEN event_type = 'PURCHASE' THEN total_amount ELSE 0 END) AS revenue,
        CASE 
            WHEN COUNT(*) > 0
            THEN (COUNT(DISTINCT CASE WHEN event_type = 'PURCHASE' THEN event_id END)::FLOAT / COUNT(*)) * 100
            ELSE 0
        END AS conversion_rate
    FROM recent_events
    WHERE device_type IS NOT NULL
    GROUP BY device_type
),

-- Payment Method Performance (Real-time)
payment_rt AS (
    SELECT
        payment_method,
        COUNT(DISTINCT event_id) AS transactions,
        SUM(total_amount) AS revenue,
        AVG(total_amount) AS avg_transaction_value,
        COUNT(DISTINCT customer_id) AS unique_customers
    FROM recent_events
    WHERE event_type = 'PURCHASE' AND payment_method IS NOT NULL
    GROUP BY payment_method
),

-- Active Customer Segments (Real-time)
customer_segments_rt AS (
    SELECT
        CASE
            WHEN purchase_count >= 5 THEN 'Power Buyer'
            WHEN purchase_count >= 2 THEN 'Repeat Customer'
            WHEN purchase_count = 1 THEN 'New Buyer'
            ELSE 'Browser'
        END AS segment,
        COUNT(DISTINCT customer_id) AS customer_count,
        SUM(total_spent) AS segment_revenue
    FROM (
        SELECT
            customer_id,
            COUNT(DISTINCT CASE WHEN event_type = 'PURCHASE' THEN event_id END) AS purchase_count,
            SUM(CASE WHEN event_type = 'PURCHASE' THEN total_amount ELSE 0 END) AS total_spent
        FROM recent_events
        GROUP BY customer_id
    ) customer_stats
    GROUP BY segment
)

-- Generate comprehensive real-time dashboard view
SELECT
    -- Summary Metrics
    (SELECT total_events_1h FROM last_hour_summary) AS events_last_hour,
    (SELECT unique_customers_1h FROM last_hour_summary) AS customers_last_hour,
    (SELECT purchases_1h FROM last_hour_summary) AS purchases_last_hour,
    (SELECT ROUND(revenue_1h, 2) FROM last_hour_summary) AS revenue_last_hour,
    (SELECT active_viewers_1h FROM last_hour_summary) AS active_viewers,
    (SELECT active_sessions_1h FROM last_hour_summary) AS active_sessions,
    
    -- Super Real-time (10 min)
    (SELECT total_events_10m FROM last_10min_summary) AS events_last_10min,
    (SELECT purchases_10m FROM last_10min_summary) AS purchases_last_10min,
    (SELECT ROUND(revenue_10m, 2) FROM last_10min_summary) AS revenue_last_10min,
    (SELECT unique_customers_10m FROM last_10min_summary) AS customers_last_10min,
    
    -- 24 Hour Totals
    COUNT(DISTINCT e.customer_id) AS total_customers_24h,
    COUNT(DISTINCT CASE WHEN e.event_type = 'PURCHASE' THEN e.event_id END) AS total_purchases_24h,
    SUM(CASE WHEN e.event_type = 'PURCHASE' THEN e.total_amount ELSE 0 END) AS total_revenue_24h,
    AVG(CASE WHEN e.event_type = 'PURCHASE' THEN e.total_amount END) AS avg_order_value_24h,
    
    -- Conversion Funnel (24h)
    COUNT(DISTINCT CASE WHEN e.event_type = 'VIEW' THEN e.customer_id END) AS viewers_24h,
    COUNT(DISTINCT CASE WHEN e.event_type = 'ADD_TO_CART' THEN e.customer_id END) AS cart_users_24h,
    COUNT(DISTINCT CASE WHEN e.event_type = 'PURCHASE' THEN e.customer_id END) AS buyers_24h,
    
    CURRENT_TIMESTAMP() AS last_updated
FROM recent_events e
GROUP BY 1,2,3,4,5,6,7,8,9,10
