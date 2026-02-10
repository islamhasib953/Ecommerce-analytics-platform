-- Business KPI Queries for Real-time Monitoring
-- Used by monitoring DAGs and dashboards

-- ============================================
-- REAL-TIME REVENUE METRICS
-- ============================================

-- Last 15 minutes revenue and orders
SELECT 
    COUNT(DISTINCT CASE WHEN EVENT_TYPE = 'PURCHASE' THEN EVENT_ID END) as orders_15min,
    ROUND(SUM(CASE WHEN EVENT_TYPE = 'PURCHASE' THEN TOTAL_AMOUNT ELSE 0 END), 2) as revenue_15min,
    COUNT(DISTINCT CUSTOMER_ID) as active_customers_15min,
    ROUND(AVG(CASE WHEN EVENT_TYPE = 'PURCHASE' THEN TOTAL_AMOUNT END), 2) as avg_order_value_15min
FROM ECOMMERCE_DB.RAW_DATA.KAFKA_EVENTS_SILVER
WHERE EVENT_TIMESTAMP >= DATEADD(minute, -15, CURRENT_TIMESTAMP());


-- ============================================
-- FUNNEL CONVERSION METRICS
-- ============================================

-- Real-time conversion funnel (last hour)
WITH funnel_events AS (
    SELECT 
        COUNT(DISTINCT CASE WHEN EVENT_TYPE = 'VIEW' THEN EVENT_ID END) as total_views,
        COUNT(DISTINCT CASE WHEN EVENT_TYPE = 'ADD_TO_CART' THEN EVENT_ID END) as total_cart_adds,
        COUNT(DISTINCT CASE WHEN EVENT_TYPE = 'PURCHASE' THEN EVENT_ID END) as total_purchases
    FROM ECOMMERCE_DB.RAW_DATA.KAFKA_EVENTS_SILVER
    WHERE EVENT_TIMESTAMP >= DATEADD(hour, -1, CURRENT_TIMESTAMP())
)
SELECT 
    total_views,
    total_cart_adds,
    total_purchases,
    ROUND(100.0 * total_cart_adds / NULLIF(total_views, 0), 2) as view_to_cart_rate,
    ROUND(100.0 * total_purchases / NULLIF(total_cart_adds, 0), 2) as cart_to_purchase_rate,
    ROUND(100.0 * total_purchases / NULLIF(total_views, 0), 2) as overall_conversion_rate,
    ROUND(100.0 * (total_cart_adds - total_purchases) / NULLIF(total_cart_adds, 0), 2) as cart_abandonment_rate
FROM funnel_events;


-- ============================================
-- TOP PERFORMING PRODUCTS
-- ============================================

-- Top 10 products by revenue (last hour)
SELECT 
    PRODUCT_ID,
    COUNT(*) as purchase_count,
    SUM(TOTAL_AMOUNT) as total_revenue,
    ROUND(AVG(TOTAL_AMOUNT), 2) as avg_price,
    SUM(QUANTITY) as total_units_sold
FROM ECOMMERCE_DB.RAW_DATA.KAFKA_EVENTS_SILVER
WHERE EVENT_TYPE = 'PURCHASE'
  AND EVENT_TIMESTAMP >= DATEADD(hour, -1, CURRENT_TIMESTAMP())
GROUP BY PRODUCT_ID
ORDER BY total_revenue DESC
LIMIT 10;


-- ============================================
-- CUSTOMER ACTIVITY METRICS
-- ============================================

-- Active customer segments (last hour)
WITH customer_activity AS (
    SELECT 
        CUSTOMER_ID,
        COUNT(DISTINCT EVENT_ID) as event_count,
        SUM(CASE WHEN EVENT_TYPE = 'PURCHASE' THEN TOTAL_AMOUNT ELSE 0 END) as total_spent,
        MAX(EVENT_TIMESTAMP) as last_activity
    FROM ECOMMERCE_DB.RAW_DATA.KAFKA_EVENTS_SILVER
    WHERE EVENT_TIMESTAMP >= DATEADD(hour, -1, CURRENT_TIMESTAMP())
    GROUP BY CUSTOMER_ID
)
SELECT 
    COUNT(*) as total_active_customers,
    COUNT(CASE WHEN event_count >= 10 THEN 1 END) as highly_active_customers,
    COUNT(CASE WHEN total_spent > 0 THEN 1 END) as purchasing_customers,
    ROUND(AVG(event_count), 2) as avg_events_per_customer,
    ROUND(AVG(total_spent), 2) as avg_revenue_per_customer
FROM customer_activity;


-- ============================================
-- SYSTEM HEALTH METRICS
-- ============================================

-- Event processing lag
SELECT 
    MAX(EVENT_TIMESTAMP) as latest_event_time,
    CURRENT_TIMESTAMP() as current_time,
    DATEDIFF(second, MAX(EVENT_TIMESTAMP), CURRENT_TIMESTAMP()) as lag_seconds,
    CASE 
        WHEN DATEDIFF(second, MAX(EVENT_TIMESTAMP), CURRENT_TIMESTAMP()) < 60 THEN 'HEALTHY'
        WHEN DATEDIFF(second, MAX(EVENT_TIMESTAMP), CURRENT_TIMESTAMP()) < 300 THEN 'WARNING'
        ELSE 'CRITICAL'
    END as health_status
FROM ECOMMERCE_DB.RAW_DATA.KAFKA_EVENTS_SILVER;


-- Event distribution by type (last hour)
SELECT 
    EVENT_TYPE,
    COUNT(*) as event_count,
    ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (), 2) as percentage,
    MIN(EVENT_TIMESTAMP) as first_event,
    MAX(EVENT_TIMESTAMP) as last_event
FROM ECOMMERCE_DB.RAW_DATA.KAFKA_EVENTS_SILVER
WHERE EVENT_TIMESTAMP >= DATEADD(hour, -1, CURRENT_TIMESTAMP())
GROUP BY EVENT_TYPE
ORDER BY event_count DESC;


-- ============================================
-- ANOMALY DETECTION
-- ============================================

-- Detect sudden revenue drops or spikes
WITH hourly_revenue AS (
    SELECT 
        DATE_TRUNC('hour', EVENT_TIMESTAMP) as hour,
        SUM(CASE WHEN EVENT_TYPE = 'PURCHASE' THEN TOTAL_AMOUNT ELSE 0 END) as revenue
    FROM ECOMMERCE_DB.RAW_DATA.KAFKA_EVENTS_SILVER
    WHERE EVENT_TIMESTAMP >= DATEADD(day, -1, CURRENT_TIMESTAMP())
    GROUP BY DATE_TRUNC('hour', EVENT_TIMESTAMP)
),
stats AS (
    SELECT 
        AVG(revenue) as avg_revenue,
        STDDEV(revenue) as stddev_revenue
    FROM hourly_revenue
),
current_hour_revenue AS (
    SELECT 
        SUM(CASE WHEN EVENT_TYPE = 'PURCHASE' THEN TOTAL_AMOUNT ELSE 0 END) as current_revenue
    FROM ECOMMERCE_DB.RAW_DATA.KAFKA_EVENTS_SILVER
    WHERE EVENT_TIMESTAMP >= DATE_TRUNC('hour', CURRENT_TIMESTAMP())
)
SELECT 
    ROUND(current_revenue, 2) as current_hour_revenue,
    ROUND(avg_revenue, 2) as avg_hourly_revenue,
    ROUND((current_revenue - avg_revenue) / NULLIF(stddev_revenue, 0), 2) as revenue_z_score,
    CASE 
        WHEN ABS((current_revenue - avg_revenue) / NULLIF(stddev_revenue, 0)) > 2.5 THEN 'ALERT'
        WHEN ABS((current_revenue - avg_revenue) / NULLIF(stddev_revenue, 0)) > 1.5 THEN 'WARNING'
        ELSE 'NORMAL'
    END as revenue_status
FROM current_hour_revenue, stats;
