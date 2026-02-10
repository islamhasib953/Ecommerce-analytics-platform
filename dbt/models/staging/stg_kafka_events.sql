{{
    config(
        materialized='incremental',
        unique_key='event_id',
        on_schema_change='sync_all_columns',
        tags=['staging', 'kafka', 'real-time']
    )
}}

-- Staging model for streaming Kafka events with data quality checks
WITH source_data AS (
    SELECT
        *,
        PROCESSED_AT as kafka_ingestion_time
    FROM {{ source('raw', 'kafka_events_silver') }}
    
    {% if is_incremental() %}
    -- Only load new events since last run
    WHERE EVENT_TIMESTAMP > (SELECT MAX(event_timestamp) FROM {{ this }})
    {% endif %}
),

cleaned_data AS (
    SELECT
        -- Event Information
        EVENT_ID,
        EVENT_TYPE,
        EVENT_TIMESTAMP,
        SESSION_ID,
        
        -- Customer Information  
        CUSTOMER_ID,
        
        -- Product Information
        PRODUCT_ID,
        NULLIF(TRIM(PRODUCT_NAME), '') as product_name,
        NULLIF(TRIM(CATEGORY), '') as category,
        TRY_CAST(PRICE as DECIMAL(10,2)) as price,
        TRY_CAST(QUANTITY as INTEGER) as quantity,
        TRY_CAST(DISCOUNT_AMOUNT as DECIMAL(10,2)) as discount,
        TRY_CAST(TOTAL_AMOUNT as DECIMAL(10,2)) as total_amount,
        
        -- Location Information
        NULLIF(TRIM(COUNTRY), '') as country,
        NULLIF(TRIM(CITY), '') as city,
        NULLIF(TRIM(IP_ADDRESS), '') as ip_address,
        
        -- Device & Technical
        NULLIF(TRIM(DEVICE_TYPE), '') as device_type,
        NULLIF(TRIM(BROWSER), '') as browser,
        NULLIF(TRIM(OS), '') as os,
        
        -- Payment Information
        NULLIF(TRIM(PAYMENT_METHOD), '') as payment_method,
        
        -- Metadata
        kafka_ingestion_time,
        CURRENT_TIMESTAMP() as dbt_loaded_at
        
    FROM source_data
    WHERE EVENT_ID IS NOT NULL
      AND EVENT_TIMESTAMP IS NOT NULL
      AND CUSTOMER_ID IS NOT NULL
),

enriched_data AS (
    SELECT
        *,
        -- Time dimensions
        DATE(event_timestamp) as event_date,
        HOUR(event_timestamp) as event_hour,
        DAYOFWEEK(event_timestamp) as day_of_week,
        DAYNAME(event_timestamp) as day_name,
        WEEK(event_timestamp) as week_number,
        MONTH(event_timestamp) as month_number,
        MONTHNAME(event_timestamp) as month_name,
        QUARTER(event_timestamp) as quarter,
        YEAR(event_timestamp) as year,
        
        -- Business metrics
        CASE 
            WHEN event_type = 'PURCHASE' THEN total_amount 
            ELSE 0 
        END as purchase_amount,
        
        CASE 
            WHEN event_type = 'PURCHASE' THEN 1 
            ELSE 0 
        END as is_purchase,
        
        CASE 
            WHEN event_type = 'VIEW' THEN 1 
            ELSE 0 
        END as is_view,
        
        CASE 
            WHEN event_type = 'ADD_TO_CART' THEN 1 
            ELSE 0 
        END as is_cart_add,
        
        -- Data quality flags
        CASE 
            WHEN total_amount < 0 THEN 1 
            ELSE 0 
        END as has_negative_amount,
        
        CASE 
            WHEN price IS NULL AND event_type = 'PURCHASE' THEN 1 
            ELSE 0 
        END as missing_price_flag,
        
        -- Processing metadata
        DATEDIFF(second, event_timestamp, kafka_ingestion_time) as processing_delay_seconds
        
    FROM cleaned_data
)

SELECT * FROM enriched_data
