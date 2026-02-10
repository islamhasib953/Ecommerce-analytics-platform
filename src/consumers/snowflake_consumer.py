"""
Snowflake Consumer
Consumes clean events from Kafka and loads them into Snowflake
"""
import json
from datetime import datetime
from typing import Dict, List

from config import (KafkaConfig, LoggingConfig, ProcessingConfig,
                    SnowflakeConfig)
from src.utils import get_kafka_consumer, get_logger, get_snowflake_connection

logger = get_logger(__name__, LoggingConfig.CONSUMER_LOG)


class SnowflakeConsumer:
    """Consumes events from Kafka and loads them into Snowflake"""
    
    def __init__(self):
        """Initialize the Snowflake consumer"""
        self.topic = KafkaConfig.CLEAN_TOPIC
        self.group_id = KafkaConfig.SNOWFLAKE_GROUP
        self.batch_size = ProcessingConfig.BATCH_SIZE
        
        # Kafka consumer
        self.consumer = get_kafka_consumer(
            topic=self.topic,
            group_id=self.group_id
        )
        
        # Snowflake connection
        self.conn = get_snowflake_connection()
        self.cursor = self.conn.cursor()
        
        # Ensure table exists
        self._create_table_if_not_exists()
        
        self.batch = []
        self.total_inserted = 0
        
        logger.info(f"📥 Snowflake Consumer initialized")
        logger.info(f"   Topic: {self.topic}")
        logger.info(f"   Batch size: {self.batch_size}")
    
    def _create_table_if_not_exists(self):
        """Create the events table if it doesn't exist"""
        create_table_sql = """
        CREATE TABLE IF NOT EXISTS KAFKA_EVENTS_SILVER (
            EVENT_ID VARCHAR(50) PRIMARY KEY,
            EVENT_TYPE VARCHAR(50),
            EVENT_TIMESTAMP TIMESTAMP_NTZ,
            PROCESSED_AT TIMESTAMP_NTZ,
            
            -- Customer & Session
            CUSTOMER_ID VARCHAR(50),
            SESSION_ID VARCHAR(50),
            
            -- Product Info
            PRODUCT_ID VARCHAR(50),
            PRODUCT_NAME VARCHAR(200),
            CATEGORY VARCHAR(100),
            PRICE FLOAT,
            QUANTITY INTEGER,
            
            -- Financial
            AMOUNT FLOAT,
            CURRENCY VARCHAR(10),
            DISCOUNT_AMOUNT FLOAT,
            TAX_AMOUNT FLOAT,
            SHIPPING_COST FLOAT,
            TOTAL_AMOUNT FLOAT,
            FINAL_AMOUNT FLOAT,
            REVENUE_CATEGORY VARCHAR(20),
            PAYMENT_METHOD VARCHAR(50),
            PROMO_CODE VARCHAR(50),
            
            -- Device & Browser
            DEVICE_TYPE VARCHAR(50),
            BROWSER VARCHAR(50),
            OS VARCHAR(50),
            
            -- Location
            COUNTRY VARCHAR(10),
            CITY VARCHAR(100),
            IP_ADDRESS VARCHAR(50),
            
            -- Navigation
            PAGE_URL VARCHAR(500),
            REFERRER_URL VARCHAR(500),
            PAGE_TYPE VARCHAR(50),
            
            -- Marketing
            UTM_SOURCE VARCHAR(100),
            UTM_MEDIUM VARCHAR(100),
            UTM_CAMPAIGN VARCHAR(100),
            
            -- Search
            SEARCH_QUERY VARCHAR(200),
            SEARCH_RESULTS_COUNT INTEGER,
            
            -- Fraud Detection
            IS_FRAUD BOOLEAN,
            FRAUD_SCORE FLOAT,
            
            -- Metadata
            INSERTED_AT TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
        );
        """
        
        try:
            self.cursor.execute(create_table_sql)
            
            # Add PROCESSED_AT column if it doesn't exist (for existing tables)
            alter_table_sql = """
            ALTER TABLE KAFKA_EVENTS_SILVER 
            ADD COLUMN IF NOT EXISTS PROCESSED_AT TIMESTAMP_NTZ;
            """
            self.cursor.execute(alter_table_sql)
            
            logger.info("✅ Table KAFKA_EVENTS_SILVER ready")
        except Exception as e:
            logger.error(f"❌ Failed to create/update table: {e}")
            raise
    
    def _normalize_event(self, event: Dict) -> Dict:
        """
        Normalize event by ensuring all required fields exist with default values
        
        Args:
            event: Event dictionary
            
        Returns:
            Normalized event with all fields
        """
        # Define all expected fields with default values
        normalized = {
            'event_id': None,
            'event_type': None,
            'event_timestamp': None,
            'processed_at': None,
            'customer_id': None,
            'session_id': None,
            'product_id': None,
            'product_name': None,
            'category': None,
            'price': None,
            'quantity': None,
            'amount': None,
            'currency': None,
            'discount_amount': None,
            'tax_amount': None,
            'shipping_cost': None,
            'total_amount': None,
            'final_amount': None,
            'revenue_category': None,
            'payment_method': None,
            'promo_code': None,
            'device_type': None,
            'browser': None,
            'os': None,
            'country': None,
            'city': None,
            'ip_address': None,
            'page_url': None,
            'referrer_url': None,
            'page_type': None,
            'utm_source': None,
            'utm_medium': None,
            'utm_campaign': None,
            'search_query': None,
            'search_results_count': None,
            'is_fraud': None,
            'fraud_score': None
        }
        
        # Update with actual event values
        normalized.update(event)
        
        # Set processed_at to current timestamp if not present
        if not normalized.get('processed_at'):
            normalized['processed_at'] = datetime.now().isoformat()
        
        return normalized
    
    def insert_batch(self, events: List[Dict]):
        """
        Insert a batch of events into Snowflake
        
        Args:
            events: List of event dictionaries
        """
        if not events:
            return
        
        # Normalize all events to have consistent fields
        normalized_events = [self._normalize_event(event) for event in events]
        
        insert_sql = """
        INSERT INTO KAFKA_EVENTS_SILVER (
            EVENT_ID, EVENT_TYPE, EVENT_TIMESTAMP, PROCESSED_AT,
            CUSTOMER_ID, SESSION_ID,
            PRODUCT_ID, PRODUCT_NAME, CATEGORY, PRICE, QUANTITY,
            AMOUNT, CURRENCY, DISCOUNT_AMOUNT, TAX_AMOUNT, SHIPPING_COST,
            TOTAL_AMOUNT, FINAL_AMOUNT, REVENUE_CATEGORY,
            PAYMENT_METHOD, PROMO_CODE,
            DEVICE_TYPE, BROWSER, OS,
            COUNTRY, CITY, IP_ADDRESS,
            PAGE_URL, REFERRER_URL, PAGE_TYPE,
            UTM_SOURCE, UTM_MEDIUM, UTM_CAMPAIGN,
            SEARCH_QUERY, SEARCH_RESULTS_COUNT,
            IS_FRAUD, FRAUD_SCORE
        ) VALUES (
            %(event_id)s, %(event_type)s, %(event_timestamp)s, %(processed_at)s,
            %(customer_id)s, %(session_id)s,
            %(product_id)s, %(product_name)s, %(category)s, %(price)s, %(quantity)s,
            %(amount)s, %(currency)s, %(discount_amount)s, %(tax_amount)s, %(shipping_cost)s,
            %(total_amount)s, %(final_amount)s, %(revenue_category)s,
            %(payment_method)s, %(promo_code)s,
            %(device_type)s, %(browser)s, %(os)s,
            %(country)s, %(city)s, %(ip_address)s,
            %(page_url)s, %(referrer_url)s, %(page_type)s,
            %(utm_source)s, %(utm_medium)s, %(utm_campaign)s,
            %(search_query)s, %(search_results_count)s,
            %(is_fraud)s, %(fraud_score)s
        );
        """
        
        try:
            self.cursor.executemany(insert_sql, normalized_events)
            self.conn.commit()
            
            self.total_inserted += len(events)
            logger.info(f"✅ Inserted batch of {len(events)} events | Total: {self.total_inserted}")
        
        except Exception as e:
            logger.error(f"❌ Failed to insert batch: {e}")
            self.conn.rollback()
            raise
    
    def run(self):
        """Run the consumer continuously"""
        logger.info("🚀 Starting Snowflake consumer...")
        
        try:
            # Set a timeout to avoid blocking indefinitely on Windows
            while True:
                try:
                    # Poll for messages with timeout
                    message_batch = self.consumer.poll(timeout_ms=1000, max_records=100)
                    
                    if not message_batch:
                        continue
                    
                    # Process messages from all partitions
                    for topic_partition, messages in message_batch.items():
                        for message in messages:
                            event = message.value
                            
                            # Add to batch
                            self.batch.append(event)
                            
                            # Insert when batch is full
                            if len(self.batch) >= self.batch_size:
                                self.insert_batch(self.batch)
                                self.batch = []
                    
                    # Commit after processing
                    self.consumer.commit()
                
                except ValueError as ve:
                    if "Invalid file descriptor" in str(ve):
                        logger.warning("⚠️ Kafka connection interrupted, reconnecting...")
                        # Close and recreate consumer
                        try:
                            self.consumer.close()
                        except:
                            pass
                        self.consumer = get_kafka_consumer(
                            topic=self.topic,
                            group_id=self.group_id
                        )
                        continue
                    else:
                        raise
        
        except KeyboardInterrupt:
            logger.info("⏹️  Consumer stopped by user")
        except Exception as e:
            logger.error(f"❌ Unexpected error: {e}", exc_info=True)
        finally:
            # Insert remaining events
            if self.batch:
                try:
                    self.insert_batch(self.batch)
                except Exception as e:
                    logger.error(f"❌ Error inserting final batch: {e}")
            
            # Graceful shutdown with error handling for Windows
            try:
                self.consumer.close()
                logger.info("✅ Kafka consumer closed")
            except (ValueError, OSError) as e:
                # Windows-specific error with invalid file descriptors
                logger.warning(f"⚠️  Error closing consumer (expected on Windows): {e}")
            except Exception as e:
                logger.warning(f"⚠️  Error closing consumer: {e}")
            
            try:
                self.cursor.close()
                self.conn.close()
                logger.info("✅ Snowflake connection closed")
            except Exception as e:
                logger.warning(f"⚠️  Error closing Snowflake connection: {e}")
            
            logger.info(f"📊 Total events inserted: {self.total_inserted}")
            logger.info("👋 Consumer shutdown complete")


if __name__ == "__main__":
    consumer = SnowflakeConsumer()
    consumer.run()
