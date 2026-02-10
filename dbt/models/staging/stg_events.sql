-- Staging: Clean and standardize events from raw data
-- Source: ECOMMERCE_DB.RAW_DATA.KAFKA_EVENTS_SILVER (from Kafka/Snowflake consumer)

WITH source_events AS (
    SELECT
        EVENT_ID as event_id,
        EVENT_TYPE as event_type,
        CUSTOMER_ID as user_id,
        PRODUCT_ID as product_id,
        CATEGORY as category,
        PRICE as price,
        QUANTITY as quantity,
        EVENT_TIMESTAMP as event_timestamp,
        SESSION_ID as session_id,
        DEVICE_TYPE as platform,
        COUNTRY as location
    FROM {{ source('raw', 'kafka_events_silver') }}
    WHERE EVENT_TYPE IN ('PAGE_VIEW', 'PRODUCT_VIEW', 'ADD_TO_CART', 'REMOVE_FROM_CART', 'PURCHASE', 'SEARCH', 'WISHLIST_ADD', 'REVIEW')
),

cleaned_events AS (
    SELECT
        event_id,
        event_type,
        user_id,
        product_id,
        category,
        COALESCE(price, 0) AS price,
        price * quantity AS total_amount,
        event_timestamp,
        DATE(event_timestamp) AS event_date,
        HOUR(event_timestamp) AS event_hour,
        session_id,
        COALESCE(platform, 'unknown') AS platform,
        COALESCE(location, 'unknown') AS location
    FROM source_events
)

SELECT * FROM cleaned_events
