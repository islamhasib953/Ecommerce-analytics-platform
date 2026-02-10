-- ============================================
-- E-COMMERCE ANALYTICS QUERIES
-- ============================================
-- Use these queries to view the DBT-generated analytics
-- Run these manually in Snowflake or your SQL client
-- All tables are in: ECOMMERCE_DB.ANALYTICS schema
-- ============================================

-- ============================================
-- 1. DAILY SALES OVERVIEW
-- ============================================
-- View daily revenue, orders, and conversion rates
SELECT 
    event_date,
    total_revenue,
    total_orders,
    unique_customers,
    avg_order_value,
    conversion_rate_pct,
    cart_to_purchase_rate_pct
FROM ECOMMERCE_DB.ANALYTICS.DAILY_SALES_SUMMARY
ORDER BY event_date DESC
LIMIT 30;

-- Get last 7 days performance
SELECT 
    SUM(total_revenue) AS week_revenue,
    SUM(total_orders) AS week_orders,
    AVG(avg_order_value) AS week_avg_order_value,
    AVG(conversion_rate_pct) AS week_avg_conversion_rate
FROM ECOMMERCE_DB.ANALYTICS.DAILY_SALES_SUMMARY
WHERE event_date >= DATEADD(day, -7, CURRENT_DATE());

-- Revenue trend (last 30 days)
SELECT 
    event_date,
    total_revenue,
    LAG(total_revenue) OVER (ORDER BY event_date) AS previous_day_revenue,
    total_revenue - LAG(total_revenue) OVER (ORDER BY event_date) AS revenue_change
FROM ECOMMERCE_DB.ANALYTICS.DAILY_SALES_SUMMARY
WHERE event_date >= DATEADD(day, -30, CURRENT_DATE())
ORDER BY event_date DESC;


-- ============================================
-- 2. PRODUCT PERFORMANCE
-- ============================================
-- Top performing products by revenue
SELECT 
    product_id,
    category,
    total_revenue,
    total_purchases,
    total_views,
    view_to_purchase_rate_pct,
    performance_score
FROM ECOMMERCE_DB.ANALYTICS.PRODUCT_PERFORMANCE
ORDER BY total_revenue DESC
LIMIT 20;

-- Products with high views but low purchases (optimization opportunity)
SELECT 
    product_id,
    category,
    total_views,
    total_purchases,
    view_to_purchase_rate_pct,
    avg_selling_price
FROM ECOMMERCE_DB.ANALYTICS.PRODUCT_PERFORMANCE
WHERE total_views > 100 
  AND view_to_purchase_rate_pct < 5
ORDER BY total_views DESC
LIMIT 20;

-- Best converting products
SELECT 
    product_id,
    category,
    total_purchases,
    total_views,
    view_to_purchase_rate_pct,
    total_revenue
FROM ECOMMERCE_DB.ANALYTICS.PRODUCT_PERFORMANCE
WHERE total_views >= 50
ORDER BY view_to_purchase_rate_pct DESC
LIMIT 20;


-- ============================================
-- 3. CUSTOMER ANALYSIS
-- ============================================
-- VIP customers (highest lifetime value)
SELECT 
    user_id,
    customer_segment,
    lifetime_value,
    total_orders,
    avg_order_value,
    recency_days,
    engagement_score
FROM ECOMMERCE_DB.ANALYTICS.CUSTOMER_LIFETIME_VALUE
WHERE customer_segment = 'VIP'
ORDER BY lifetime_value DESC
LIMIT 50;

-- Customer segmentation summary
SELECT 
    customer_segment,
    COUNT(*) AS customer_count,
    SUM(lifetime_value) AS segment_revenue,
    AVG(lifetime_value) AS avg_clv,
    AVG(total_orders) AS avg_orders,
    AVG(recency_days) AS avg_recency
FROM ECOMMERCE_DB.ANALYTICS.CUSTOMER_LIFETIME_VALUE
GROUP BY customer_segment
ORDER BY segment_revenue DESC;

-- At-risk customers (need retention campaigns)
SELECT 
    user_id,
    lifetime_value,
    total_orders,
    last_purchase_date,
    recency_days,
    customer_segment
FROM ECOMMERCE_DB.ANALYTICS.CUSTOMER_LIFETIME_VALUE
WHERE customer_segment = 'At Risk'
  AND lifetime_value > 500
ORDER BY lifetime_value DESC
LIMIT 50;

-- Top customers by engagement
SELECT 
    user_id,
    customer_segment,
    engagement_score,
    lifetime_value,
    total_orders,
    total_sessions,
    unique_products_purchased
FROM ECOMMERCE_DB.ANALYTICS.CUSTOMER_LIFETIME_VALUE
ORDER BY engagement_score DESC
LIMIT 50;


-- ============================================
-- 4. CATEGORY PERFORMANCE
-- ============================================
-- Category revenue ranking
SELECT 
    category,
    revenue_rank,
    total_revenue,
    total_orders,
    avg_daily_revenue,
    view_to_purchase_rate_pct,
    sales_consistency_pct
FROM ECOMMERCE_DB.ANALYTICS.CATEGORY_PERFORMANCE
ORDER BY revenue_rank;

-- Category conversion analysis
SELECT 
    category,
    total_views,
    total_add_to_cart,
    total_orders,
    view_to_purchase_rate_pct,
    cart_to_purchase_rate_pct
FROM ECOMMERCE_DB.ANALYTICS.CATEGORY_PERFORMANCE
ORDER BY view_to_purchase_rate_pct DESC;

-- Category consistency (reliable vs seasonal)
SELECT 
    category,
    total_revenue,
    active_days,
    days_with_sales,
    sales_consistency_pct,
    CASE 
        WHEN sales_consistency_pct >= 80 THEN 'Highly Consistent'
        WHEN sales_consistency_pct >= 60 THEN 'Consistent'
        WHEN sales_consistency_pct >= 40 THEN 'Moderate'
        ELSE 'Seasonal/Sporadic'
    END AS category_type
FROM ECOMMERCE_DB.ANALYTICS.CATEGORY_PERFORMANCE
ORDER BY sales_consistency_pct DESC;


-- ============================================
-- 5. HOURLY PATTERNS
-- ============================================
-- Peak shopping hours
SELECT 
    event_hour,
    time_period,
    total_revenue,
    total_purchases,
    unique_users,
    conversion_rate_pct,
    revenue_vs_avg_pct
FROM ECOMMERCE_DB.ANALYTICS.HOURLY_PATTERNS
ORDER BY total_revenue DESC;

-- Best hours for conversion
SELECT 
    event_hour,
    time_period,
    total_purchases,
    total_views,
    conversion_rate_pct
FROM ECOMMERCE_DB.ANALYTICS.HOURLY_PATTERNS
WHERE total_views > 100
ORDER BY conversion_rate_pct DESC;

-- Evening peak performance (18:00 - 22:00)
SELECT 
    event_hour,
    total_revenue,
    total_purchases,
    avg_order_value,
    unique_users
FROM ECOMMERCE_DB.ANALYTICS.HOURLY_PATTERNS
WHERE event_hour BETWEEN 18 AND 22
ORDER BY event_hour;


-- ============================================
-- 6. BUSINESS DASHBOARDS
-- ============================================

-- Executive Summary (Today vs Yesterday)
WITH today_stats AS (
    SELECT 
        SUM(total_revenue) AS today_revenue,
        SUM(total_orders) AS today_orders,
        SUM(unique_customers) AS today_customers
    FROM ECOMMERCE_DB.ANALYTICS.DAILY_SALES_SUMMARY
    WHERE event_date = CURRENT_DATE()
),
yesterday_stats AS (
    SELECT 
        SUM(total_revenue) AS yesterday_revenue,
        SUM(total_orders) AS yesterday_orders,
        SUM(unique_customers) AS yesterday_customers
    FROM ECOMMERCE_DB.ANALYTICS.DAILY_SALES_SUMMARY
    WHERE event_date = DATEADD(day, -1, CURRENT_DATE())
)
SELECT 
    t.today_revenue,
    y.yesterday_revenue,
    ROUND(((t.today_revenue - y.yesterday_revenue) / NULLIF(y.yesterday_revenue, 0)) * 100, 2) AS revenue_change_pct,
    t.today_orders,
    y.yesterday_orders,
    ROUND(((t.today_orders - y.yesterday_orders) / NULLIF(y.yesterday_orders, 0)) * 100, 2) AS orders_change_pct
FROM today_stats t, yesterday_stats y;


-- Monthly Performance Summary
SELECT 
    DATE_TRUNC('month', event_date) AS month,
    SUM(total_revenue) AS monthly_revenue,
    SUM(total_orders) AS monthly_orders,
    COUNT(DISTINCT event_date) AS active_days,
    AVG(total_revenue) AS avg_daily_revenue,
    AVG(conversion_rate_pct) AS avg_conversion_rate
FROM ECOMMERCE_DB.ANALYTICS.DAILY_SALES_SUMMARY
GROUP BY DATE_TRUNC('month', event_date)
ORDER BY month DESC;


-- Product Portfolio Health
SELECT 
    COUNT(*) AS total_products,
    COUNT(CASE WHEN total_revenue > 1000 THEN 1 END) AS high_revenue_products,
    COUNT(CASE WHEN view_to_purchase_rate_pct > 10 THEN 1 END) AS high_converting_products,
    COUNT(CASE WHEN days_since_first_sale < 30 THEN 1 END) AS new_products,
    AVG(view_to_purchase_rate_pct) AS avg_conversion_rate,
    SUM(total_revenue) AS total_portfolio_revenue
FROM ECOMMERCE_DB.ANALYTICS.PRODUCT_PERFORMANCE;


-- Customer Health Metrics
SELECT 
    COUNT(*) AS total_customers,
    COUNT(CASE WHEN customer_segment = 'VIP' THEN 1 END) AS vip_customers,
    COUNT(CASE WHEN customer_segment = 'Loyal' THEN 1 END) AS loyal_customers,
    COUNT(CASE WHEN customer_segment = 'At Risk' THEN 1 END) AS at_risk_customers,
    AVG(lifetime_value) AS avg_clv,
    AVG(total_orders) AS avg_orders_per_customer,
    SUM(lifetime_value) AS total_customer_value
FROM ECOMMERCE_DB.ANALYTICS.CUSTOMER_LIFETIME_VALUE;


-- ============================================
-- 7. CACHE-OPTIMIZED QUERIES (for Redis)
-- ============================================
-- These queries are good candidates for Redis caching

-- Today's summary (cache for 1 hour)
SELECT 
    CURRENT_DATE() AS report_date,
    SUM(total_revenue) AS today_revenue,
    SUM(total_orders) AS today_orders,
    AVG(conversion_rate_pct) AS today_conversion
FROM ECOMMERCE_DB.ANALYTICS.DAILY_SALES_SUMMARY
WHERE event_date = CURRENT_DATE();

-- Top 10 products (cache for 30 minutes)
SELECT 
    product_id,
    category,
    total_revenue,
    total_purchases
FROM ECOMMERCE_DB.ANALYTICS.PRODUCT_PERFORMANCE
ORDER BY total_revenue DESC
LIMIT 10;

-- Customer segment counts (cache for 15 minutes)
SELECT 
    customer_segment,
    COUNT(*) AS count
FROM ECOMMERCE_DB.ANALYTICS.CUSTOMER_LIFETIME_VALUE
GROUP BY customer_segment;
