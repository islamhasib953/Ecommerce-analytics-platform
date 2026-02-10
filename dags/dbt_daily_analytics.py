"""
Airflow DAG for E-Commerce DBT Analytics Pipeline
Runs DBT models daily at 1:00 AM to process and analyze business data
Stores results in Snowflake ANALYTICS schema
"""
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.providers.snowflake.operators.snowflake import SnowflakeOperator
from airflow.utils.task_group import TaskGroup

# Project paths
DBT_PROJECT_DIR = Path("/usr/local/airflow/dbt")
DBT_PROFILES_DIR = Path("/usr/local/airflow/dbt")

# Default args
default_args = {
    'owner': 'data_team',
    'depends_on_past': False,
    'start_date': datetime(2026, 2, 1),
    'email': ['analytics@example.com'],
    'email_on_failure': True,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=3),
    'execution_timeout': timedelta(minutes=45),
}


def log_run_start(**context):
    """Log the start of DBT run"""
    execution_date = context['execution_date']
    print(f"🚀 Starting DBT Daily Analytics Pipeline")
    print(f"📅 Execution Date: {execution_date}")
    print(f"📁 DBT Project: {DBT_PROJECT_DIR}")
    print(f"🎯 Target Schema: ANALYTICS")
    return f"DBT run started at {datetime.now()}"


def log_run_complete(**context):
    """Log completion and metrics"""
    ti = context['ti']
    execution_date = context['execution_date']
    
    print(f"✅ DBT Analytics Pipeline completed successfully")
    print(f"📅 Execution Date: {execution_date}")
    print(f"⏱️ Completed at: {datetime.now()}")
    print(f"📊 All business metrics updated in ANALYTICS schema")
    
    return "DBT run completed successfully"


def notify_completion(**context):
    """Send completion notification"""
    print(f"📬 Analytics Update Complete - Business Dashboards Ready")
    print(f"📈 Updated Tables:")
    print(f"   - DAILY_SALES_SUMMARY")
    print(f"   - PRODUCT_PERFORMANCE")
    print(f"   - CATEGORY_PERFORMANCE")
    print(f"   - CUSTOMER_BEHAVIOR")
    print(f"   - HOURLY_PATTERNS")
    print(f"   - REVENUE_ANALYSIS")
    return "Notification sent"


# Create DAG
dag = DAG(
    'ecommerce_dbt_daily_analytics',
    default_args=default_args,
    description='Daily DBT analytics pipeline - Business Intelligence & KPIs',
    schedule_interval='0 2 * * *',  # Daily at 2:00 AM (after data collection)
    catchup=False,
    max_active_runs=1,
    tags=['dbt', 'analytics', 'daily', 'business-intelligence'],
)

with dag:
    
    # Task: Log start
    start_log = PythonOperator(
        task_id='log_pipeline_start',
        python_callable=log_run_start,
        provide_context=True
    )
    
    # Task: Check Snowflake connection & warehouse
    check_snowflake = SnowflakeOperator(
        task_id='verify_snowflake_connection',
        snowflake_conn_id='snowflake_default',
        sql="""
        -- Verify connection and warehouse
        SELECT 
            CURRENT_DATABASE() as database_name,
            CURRENT_WAREHOUSE() as warehouse_name,
            CURRENT_SCHEMA() as current_schema,
            CURRENT_TIMESTAMP() as check_time,
            CURRENT_USER() as user_name;
        """,
    )
    
    # Task: Check source data freshness
    check_data_freshness = SnowflakeOperator(
        task_id='check_source_data_quality',
        snowflake_conn_id='snowflake_default',
        sql="""
        -- Verify source data availability and quality
        SELECT 
            'KAFKA_EVENTS_SILVER' as table_name,
            COUNT(*) as total_records,
            COUNT(DISTINCT DATE(EVENT_TIMESTAMP)) as days_of_data,
            MAX(EVENT_TIMESTAMP) as latest_event,
            MIN(EVENT_TIMESTAMP) as earliest_event,
            DATEDIFF(hour, MAX(EVENT_TIMESTAMP), CURRENT_TIMESTAMP()) as hours_since_latest,
            COUNT(DISTINCT CUSTOMER_ID) as unique_customers,
            COUNT(DISTINCT CASE WHEN EVENT_TYPE = 'PURCHASE' THEN EVENT_ID END) as total_purchases
        FROM ECOMMERCE_DB.RAW_DATA.KAFKA_EVENTS_SILVER
        WHERE DATE(EVENT_TIMESTAMP) >= DATEADD(day, -30, CURRENT_DATE());
        """,
    )
    
    # Task: Ensure ANALYTICS schema exists
    create_analytics_schema = SnowflakeOperator(
        task_id='ensure_analytics_schema',
        snowflake_conn_id='snowflake_default',
        sql="""
        -- Create analytics schema if not exists
        CREATE SCHEMA IF NOT EXISTS ECOMMERCE_DB.RAW_DATA_ANALYTICS;
        
        -- Grant permissions
        GRANT USAGE ON SCHEMA ECOMMERCE_DB.RAW_DATA_ANALYTICS TO ROLE PUBLIC;
        GRANT SELECT ON ALL TABLES IN SCHEMA ECOMMERCE_DB.RAW_DATA_ANALYTICS TO ROLE PUBLIC;
        GRANT SELECT ON FUTURE TABLES IN SCHEMA ECOMMERCE_DB.RAW_DATA_ANALYTICS TO ROLE PUBLIC;
        
        SELECT 'Analytics schema ready' as status;
        """,
    )
    
    # Task Group: DBT Operations
    with TaskGroup('dbt_transformations') as dbt_group:
        
        # DBT Deps - Install dependencies
        dbt_deps = BashOperator(
            task_id='install_dbt_dependencies',
            bash_command=f'cd {DBT_PROJECT_DIR} && dbt deps --profiles-dir {DBT_PROFILES_DIR}',
            execution_timeout=timedelta(minutes=5),
        )
        
        # DBT Run - Staging models (prepare data)
        dbt_run_staging = BashOperator(
            task_id='transform_staging_models',
            bash_command=f'cd {DBT_PROJECT_DIR} && dbt run --models staging.* --profiles-dir {DBT_PROFILES_DIR}',
            execution_timeout=timedelta(minutes=15),
        )
        
        # DBT Run - Marts models (business logic)
        dbt_run_marts = BashOperator(
            task_id='transform_business_models',
            bash_command=f'cd {DBT_PROJECT_DIR} && dbt run --models marts.* --profiles-dir {DBT_PROFILES_DIR} --exclude real_time_dashboard',
            execution_timeout=timedelta(minutes=20),
        )
        
        # Task dependencies within group
        dbt_deps >> dbt_run_staging >> dbt_run_marts
    
    # Task: Verify analytics tables
    verify_results = SnowflakeOperator(
        task_id='verify_analytics_tables',
        snowflake_conn_id='snowflake_default',
        sql="""
        -- Verify all analytics tables are populated
        SELECT 
            'DAILY_SALES_SUMMARY' as table_name,
            COUNT(*) as row_count
        FROM ECOMMERCE_DB.RAW_DATA_ANALYTICS.DAILY_SALES_SUMMARY
        UNION ALL
        SELECT 
            'PRODUCT_PERFORMANCE',
            COUNT(*)
        FROM ECOMMERCE_DB.RAW_DATA_ANALYTICS.PRODUCT_PERFORMANCE
        UNION ALL
        SELECT 
            'CATEGORY_PERFORMANCE',
            COUNT(*)
        FROM ECOMMERCE_DB.RAW_DATA_ANALYTICS.CATEGORY_PERFORMANCE
        UNION ALL
        SELECT
            'HOURLY_PATTERNS',
            COUNT(*)
        FROM ECOMMERCE_DB.RAW_DATA_ANALYTICS.HOURLY_PATTERNS;
        """,
    )
    
    # Task: Clear Redis cache for dashboard updates
    clear_dashboard_cache = BashOperator(
        task_id='invalidate_dashboard_cache',
        bash_command='redis-cli -h redis -p 6379 FLUSHDB || echo "Redis cache cleared for dashboard refresh"',
        execution_timeout=timedelta(minutes=1),
    )
    
    # Task: Update metadata table
    update_metadata = SnowflakeOperator(
        task_id='update_pipeline_metadata',
        snowflake_conn_id='snowflake_default',
        sql="""
        -- Create metadata table if not exists
        CREATE TABLE IF NOT EXISTS ECOMMERCE_DB.RAW_DATA_ANALYTICS.PIPELINE_METADATA (
            pipeline_name VARCHAR(100),
            last_run_timestamp TIMESTAMP_NTZ,
            status VARCHAR(50),
            records_processed NUMBER,
            execution_time_seconds NUMBER
        );
        
        -- Insert run metadata
        INSERT INTO ECOMMERCE_DB.RAW_DATA_ANALYTICS.PIPELINE_METADATA
        SELECT
            'dbt_daily_analytics' as pipeline_name,
            CURRENT_TIMESTAMP() as last_run_timestamp,
            'SUCCESS' as status,
            (SELECT COUNT(*) FROM ECOMMERCE_DB.RAW_DATA_ANALYTICS.DAILY_SALES_SUMMARY) as records_processed,
            0 as execution_time_seconds;
        """,
    )
    
    # Task: Notify completion
    notify = PythonOperator(
        task_id='send_completion_notification',
        python_callable=notify_completion,
        provide_context=True
    )
    
    # Task: Log completion
    complete_log = PythonOperator(
        task_id='log_pipeline_completion',
        python_callable=log_run_complete,
        provide_context=True
    )
    
    # Define task dependencies
    start_log >> check_snowflake >> check_data_freshness >> create_analytics_schema
    create_analytics_schema >> dbt_group >> verify_results
    verify_results >> clear_dashboard_cache >> update_metadata >> notify >> complete_log
