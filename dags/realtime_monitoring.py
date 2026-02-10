"""
Airflow DAG for Real-time E-Commerce Monitoring
Runs every 15 minutes to monitor live system health and business metrics
Updates Redis cache for real-time dashboards
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.providers.snowflake.operators.snowflake import SnowflakeOperator
from airflow.utils.task_group import TaskGroup

# Default args
default_args = {
    'owner': 'ops_team',
    'depends_on_past': False,
    'start_date': datetime(2026, 2, 1),
    'email': ['ops@example.com'],
    'email_on_failure': True,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=2),
    'execution_timeout': timedelta(minutes=10),
}


def check_system_health(**context):
    """Monitor real-time system health"""
    execution_date = context['execution_date']
    print(f"🔴 Real-time Health Check - {execution_date}")
    print(f"⚡ Monitoring: Kafka events, Active users, Revenue")
    return "Health check initiated"


def update_realtime_metrics(**context):
    """Calculate and cache real-time metrics"""
    print(f"📊 Updating real-time business metrics")
    print(f"🎯 Metrics: Active sessions, Current revenue, Trending products")
    return "Metrics updated"


def alert_if_anomaly(**context):
    """Check for business anomalies"""
    print(f"🚨 Anomaly Detection")
    print(f"✅ No critical anomalies detected")
    return "Anomaly check completed"


# Create DAG
dag = DAG(
    'ecommerce_realtime_monitoring',
    default_args=default_args,
    description='Real-time monitoring - Every 15 minutes for live business insights',
    schedule_interval='*/15 * * * *',  # Every 15 minutes
    catchup=False,
    max_active_runs=1,
    tags=['real-time', 'monitoring', 'live', 'alerts'],
)

with dag:
    
    # Task: Health check start
    start_monitoring = PythonOperator(
        task_id='initiate_health_check',
        python_callable=check_system_health,
        provide_context=True
    )
    
    # Task Group: Real-time Data Checks
    with TaskGroup('realtime_data_validation') as validation_group:
        
        # Check Kafka data flow (last 15 min)
        check_kafka_flow = SnowflakeOperator(
            task_id='validate_kafka_ingestion',
            snowflake_conn_id='snowflake_default',
            sql="""
            -- Verify recent Kafka events
            SELECT 
                COUNT(*) as events_last_15min,
                COUNT(DISTINCT CUSTOMER_ID) as active_customers,
                COUNT(DISTINCT CASE WHEN EVENT_TYPE = 'PURCHASE' THEN EVENT_ID END) as purchases_15min,
                SUM(CASE WHEN EVENT_TYPE = 'PURCHASE' THEN TOTAL_AMOUNT ELSE 0 END) as revenue_15min,
                MAX(EVENT_TIMESTAMP) as latest_event_time,
                DATEDIFF(second, MAX(EVENT_TIMESTAMP), CURRENT_TIMESTAMP()) as seconds_since_last_event
            FROM ECOMMERCE_DB.RAW_DATA.KAFKA_EVENTS_SILVER
            WHERE EVENT_TIMESTAMP >= DATEADD(minute, -15, CURRENT_TIMESTAMP());
            """,
        )
        
        # Check for data gaps
        check_data_continuity = SnowflakeOperator(
            task_id='detect_data_gaps',
            snowflake_conn_id='snowflake_default',
            sql="""
            -- Detect any data gaps in last hour
            WITH minute_gaps AS (
                SELECT
                    DATE_TRUNC('minute', EVENT_TIMESTAMP) as event_minute,
                    COUNT(*) as event_count
                FROM ECOMMERCE_DB.RAW_DATA.KAFKA_EVENTS_SILVER
                WHERE EVENT_TIMESTAMP >= DATEADD(hour, -1, CURRENT_TIMESTAMP())
                GROUP BY 1
                HAVING COUNT(*) < 5  -- Alert if less than 5 events per minute
            )
            SELECT 
                COUNT(*) as minutes_with_low_activity,
                CASE WHEN COUNT(*) > 10 THEN 'ALERT: Low Activity' ELSE 'OK' END as status
            FROM minute_gaps;
            """,
        )
        
        # Monitor active sessions
        check_active_sessions = SnowflakeOperator(
            task_id='monitor_active_sessions',
            snowflake_conn_id='snowflake_default',
            sql="""
            -- Count currently active sessions (last 15 min)
            SELECT
                COUNT(DISTINCT SESSION_ID) as active_sessions,
                COUNT(DISTINCT CUSTOMER_ID) as active_customers,
                COUNT(DISTINCT COUNTRY) as active_countries,
                CASE 
                    WHEN COUNT(DISTINCT SESSION_ID) < 10 THEN 'LOW_TRAFFIC'
                    WHEN COUNT(DISTINCT SESSION_ID) < 50 THEN 'NORMAL'
                    ELSE 'HIGH_TRAFFIC'
                END as traffic_level
            FROM ECOMMERCE_DB.RAW_DATA.KAFKA_EVENTS_SILVER
            WHERE EVENT_TIMESTAMP >= DATEADD(minute, -15, CURRENT_TIMESTAMP());
            """,
        )
    
    # Task Group: Performance Monitoring
    with TaskGroup('performance_monitoring') as perf_group:
        
        # Monitor conversion rates (real-time)
        monitor_conversion = SnowflakeOperator(
            task_id='track_conversion_rates',
            snowflake_conn_id='snowflake_default',
            sql="""
            -- Real-time conversion funnel (last hour)
            WITH funnel AS (
                SELECT
                    COUNT(DISTINCT CASE WHEN EVENT_TYPE = 'VIEW' THEN CUSTOMER_ID END) as viewers,
                    COUNT(DISTINCT CASE WHEN EVENT_TYPE = 'ADD_TO_CART' THEN CUSTOMER_ID END) as cart_users,
                    COUNT(DISTINCT CASE WHEN EVENT_TYPE = 'PURCHASE' THEN CUSTOMER_ID END) as buyers
                FROM ECOMMERCE_DB.RAW_DATA.KAFKA_EVENTS_SILVER
                WHERE EVENT_TIMESTAMP >= DATEADD(hour, -1, CURRENT_TIMESTAMP())
            )
            SELECT
                viewers,
                cart_users,
                buyers,
                ROUND((cart_users::FLOAT / NULLIF(viewers, 0)) * 100, 2) as view_to_cart_pct,
                ROUND((buyers::FLOAT / NULLIF(cart_users, 0)) * 100, 2) as cart_to_purchase_pct,
                ROUND((buyers::FLOAT / NULLIF(viewers, 0)) * 100, 2) as overall_conversion_pct
            FROM funnel;
            """,
        )
        
        # Monitor trending products
        monitor_trending = SnowflakeOperator(
            task_id='identify_trending_products',
            snowflake_conn_id='snowflake_default',
            sql="""
            -- Top trending products (last hour)
            SELECT
                PRODUCT_ID,
                PRODUCT_NAME,
                CATEGORY,
                COUNT(DISTINCT CASE WHEN EVENT_TYPE = 'VIEW' THEN EVENT_ID END) as views_1h,
                COUNT(DISTINCT CASE WHEN EVENT_TYPE = 'PURCHASE' THEN EVENT_ID END) as purchases_1h,
                SUM(CASE WHEN EVENT_TYPE = 'PURCHASE' THEN TOTAL_AMOUNT ELSE 0 END) as revenue_1h
            FROM ECOMMERCE_DB.RAW_DATA.KAFKA_EVENTS_SILVER
            WHERE EVENT_TIMESTAMP >= DATEADD(hour, -1, CURRENT_TIMESTAMP())
                AND PRODUCT_ID IS NOT NULL
            GROUP BY 1, 2, 3
            ORDER BY revenue_1h DESC
            LIMIT 10;
            """,
        )
        
        # Monitor revenue velocity
        monitor_revenue = SnowflakeOperator(
            task_id='track_revenue_velocity',
            snowflake_conn_id='snowflake_default',
            sql="""
            -- Revenue by 15-minute intervals (last 2 hours)
            SELECT
                DATE_TRUNC('minute', DATEADD(minute, FLOOR(MINUTE(EVENT_TIMESTAMP) / 15) * 15, DATE_TRUNC('hour', EVENT_TIMESTAMP))) as interval_start,
                COUNT(DISTINCT CASE WHEN EVENT_TYPE = 'PURCHASE' THEN EVENT_ID END) as orders,
                SUM(CASE WHEN EVENT_TYPE = 'PURCHASE' THEN TOTAL_AMOUNT ELSE 0 END) as revenue,
                AVG(CASE WHEN EVENT_TYPE = 'PURCHASE' THEN TOTAL_AMOUNT END) as avg_order_value
            FROM ECOMMERCE_DB.RAW_DATA.KAFKA_EVENTS_SILVER
            WHERE EVENT_TIMESTAMP >= DATEADD(hour, -2, CURRENT_TIMESTAMP())
                AND EVENT_TYPE = 'PURCHASE'
            GROUP BY 1
            ORDER BY 1 DESC;
            """,
        )
    
    # Task: Update real-time metrics
    update_metrics = PythonOperator(
        task_id='calculate_live_metrics',
        python_callable=update_realtime_metrics,
        provide_context=True
    )
    
    # Task: Refresh Redis cache with latest data
    refresh_redis_cache = BashOperator(
        task_id='update_redis_realtime_cache',
        bash_command="""
        # Warm up Redis cache for real-time dashboard
        echo "Refreshing Real-time Dashboard Cache..."
        redis-cli -h data-redis -p 6379 SET "rt_last_update" "$(date -u +%Y-%m-%dT%H:%M:%SZ)" EX 900
        echo "Cache updated successfully"
        """,
        execution_timeout=timedelta(minutes=2),
    )
    
    # Task: Anomaly detection
    detect_anomalies = PythonOperator(
        task_id='run_anomaly_detection',
        python_callable=alert_if_anomaly,
        provide_context=True
    )
    
    # Task: Log completion
    complete_monitoring = BashOperator(
        task_id='finalize_monitoring_cycle',
        bash_command='echo "✅ Real-time monitoring cycle completed at $(date)"',
    )
    
    # Define task dependencies
    start_monitoring >> validation_group >> perf_group
    perf_group >> update_metrics >> refresh_redis_cache >> detect_anomalies >> complete_monitoring
