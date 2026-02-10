-- Data Quality Check Queries for E-commerce Pipeline
-- Used by Airflow DAGs for validation

-- ============================================
-- FRESHNESS CHECKS
-- ============================================

-- Check data freshness (events in last hour)
-- Returns: count of recent events
WITH recent_events AS (
    SELECT COUNT(*) as event_count
    FROM ECOMMERCE_DB.RAW_DATA.KAFKA_EVENTS_SILVER
    WHERE EVENT_TIMESTAMP >= DATEADD(hour, -1, CURRENT_TIMESTAMP())
)
SELECT 
    event_count,
    CASE 
        WHEN event_count > 100 THEN 'HEALTHY'
        WHEN event_count > 10 THEN 'WARNING'
        ELSE 'CRITICAL'
    END as health_status
FROM recent_events;


-- ============================================
-- COMPLETENESS CHECKS
-- ============================================

-- Check for NULL values in critical columns
-- Returns: percentage of complete records
SELECT 
    COUNT(*) as total_records,
    COUNT(CUSTOMER_ID) as records_with_customer,
    COUNT(EVENT_TYPE) as records_with_event_type,
    COUNT(PRODUCT_ID) as records_with_product,
    ROUND(100.0 * COUNT(CUSTOMER_ID) / COUNT(*), 2) as customer_completeness_pct,
    ROUND(100.0 * COUNT(EVENT_TYPE) / COUNT(*), 2) as event_type_completeness_pct,
    ROUND(100.0 * COUNT(PRODUCT_ID) / COUNT(*), 2) as product_completeness_pct
FROM ECOMMERCE_DB.RAW_DATA.KAFKA_EVENTS_SILVER
WHERE EVENT_TIMESTAMP >= DATEADD(day, -1, CURRENT_TIMESTAMP());


-- ============================================
-- ACCURACY CHECKS
-- ============================================

-- Validate revenue calculations
-- Returns: discrepancies in revenue
SELECT 
    COUNT(*) as purchase_events,
    SUM(CASE WHEN TOTAL_AMOUNT <= 0 THEN 1 ELSE 0 END) as invalid_amounts,
    SUM(CASE WHEN QUANTITY <= 0 THEN 1 ELSE 0 END) as invalid_quantities,
    ROUND(100.0 * SUM(CASE WHEN TOTAL_AMOUNT <= 0 THEN 1 ELSE 0 END) / COUNT(*), 2) as invalid_amount_pct
FROM ECOMMERCE_DB.RAW_DATA.KAFKA_EVENTS_SILVER
WHERE EVENT_TYPE = 'PURCHASE'
  AND EVENT_TIMESTAMP >= DATEADD(day, -1, CURRENT_TIMESTAMP());


-- ============================================
-- CONSISTENCY CHECKS
-- ============================================

-- Check for duplicate events
-- Returns: count of duplicates
SELECT 
    COUNT(*) as total_events,
    COUNT(DISTINCT EVENT_ID) as unique_events,
    COUNT(*) - COUNT(DISTINCT EVENT_ID) as duplicate_count,
    ROUND(100.0 * (COUNT(*) - COUNT(DISTINCT EVENT_ID)) / COUNT(*), 2) as duplicate_pct
FROM ECOMMERCE_DB.RAW_DATA.KAFKA_EVENTS_SILVER
WHERE EVENT_TIMESTAMP >= DATEADD(day, -1, CURRENT_TIMESTAMP());


-- Check funnel consistency (purchases <= cart adds <= views)
-- Returns: any funnel violations
WITH event_counts AS (
    SELECT 
        CUSTOMER_ID,
        COUNT(CASE WHEN EVENT_TYPE = 'VIEW' THEN 1 END) as views,
        COUNT(CASE WHEN EVENT_TYPE = 'ADD_TO_CART' THEN 1 END) as cart_adds,
        COUNT(CASE WHEN EVENT_TYPE = 'PURCHASE' THEN 1 END) as purchases
    FROM ECOMMERCE_DB.RAW_DATA.KAFKA_EVENTS_SILVER
    WHERE EVENT_TIMESTAMP >= DATEADD(day, -1, CURRENT_TIMESTAMP())
    GROUP BY CUSTOMER_ID
)
SELECT 
    COUNT(*) as total_customers,
    SUM(CASE WHEN purchases > cart_adds THEN 1 ELSE 0 END) as purchase_without_cart_violations,
    SUM(CASE WHEN cart_adds > views THEN 1 ELSE 0 END) as cart_without_view_violations,
    ROUND(100.0 * SUM(CASE WHEN purchases > cart_adds THEN 1 ELSE 0 END) / COUNT(*), 2) as violation_pct
FROM event_counts;


-- ============================================
-- VOLUME ANOMALY CHECKS
-- ============================================

-- Detect volume anomalies (compare to historical average)
-- Returns: current vs average volume
WITH hourly_volumes AS (
    SELECT 
        DATE_TRUNC('hour', EVENT_TIMESTAMP) as hour,
        COUNT(*) as event_count
    FROM ECOMMERCE_DB.RAW_DATA.KAFKA_EVENTS_SILVER
    WHERE EVENT_TIMESTAMP >= DATEADD(day, -7, CURRENT_TIMESTAMP())
    GROUP BY DATE_TRUNC('hour', EVENT_TIMESTAMP)
),
stats AS (
    SELECT 
        AVG(event_count) as avg_hourly_events,
        STDDEV(event_count) as stddev_hourly_events
    FROM hourly_volumes
),
current_hour AS (
    SELECT COUNT(*) as current_count
    FROM ECOMMERCE_DB.RAW_DATA.KAFKA_EVENTS_SILVER
    WHERE EVENT_TIMESTAMP >= DATE_TRUNC('hour', CURRENT_TIMESTAMP())
)
SELECT 
    current_count,
    ROUND(avg_hourly_events, 0) as avg_hourly_events,
    ROUND(stddev_hourly_events, 0) as stddev_hourly_events,
    ROUND((current_count - avg_hourly_events) / stddev_hourly_events, 2) as z_score,
    CASE 
        WHEN ABS((current_count - avg_hourly_events) / stddev_hourly_events) > 3 THEN 'ANOMALY'
        WHEN ABS((current_count - avg_hourly_events) / stddev_hourly_events) > 2 THEN 'WARNING'
        ELSE 'NORMAL'
    END as status
FROM current_hour, stats;
