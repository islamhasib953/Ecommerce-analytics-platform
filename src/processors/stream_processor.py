"""
Stream Processor
Consumes raw events from Kafka, validates, enriches, and publishes clean events
"""
import json
import time

from kafka import KafkaProducer
from kafka.errors import KafkaError

from config import KafkaConfig, LoggingConfig, ProcessingConfig
from src.utils import EventValidator, get_kafka_consumer, get_logger

logger = get_logger(__name__, LoggingConfig.PROCESSOR_LOG)


class StreamProcessor:
    """Processes event streams with validation and enrichment"""
    
    def __init__(self):
        """Initialize the stream processor"""
        self.input_topic = KafkaConfig.RAW_TOPIC
        self.output_topic = KafkaConfig.CLEAN_TOPIC
        self.group_id = KafkaConfig.PROCESSOR_GROUP
        
        # Create consumer with retry logic
        max_retries = 3
        for attempt in range(max_retries):
            try:
                self.consumer = get_kafka_consumer(
                    topic=self.input_topic,
                    group_id=self.group_id
                )
                break
            except Exception as e:
                if attempt < max_retries - 1:
                    logger.warning(f"⚠️  Consumer creation failed (attempt {attempt + 1}/{max_retries}), retrying in 5s...")
                    time.sleep(5)
                else:
                    logger.error(f"❌ Failed to create consumer after {max_retries} attempts")
                    raise
        
        # Create producer for clean events
        self.producer = KafkaProducer(
            **KafkaConfig.PRODUCER_CONFIG,
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )
        
        self.validator = EventValidator()
        self.processed_count = 0
        self.valid_count = 0
        self.invalid_count = 0
        
        logger.info(f"🔄 Stream Processor initialized")
        logger.info(f"   Input: {self.input_topic}")
        logger.info(f"   Output: {self.output_topic}")
    
    def process_event(self, key: str, event: dict) -> None:
        """
        Process a single event: validate, sanitize, enrich, and forward
        
        Args:
            key: Event key (customer_id)
            event: Event data
        """
        self.processed_count += 1
        
        try:
            # Validate event
            is_valid, error_msg = self.validator.validate_event(event)
            
            if not is_valid:
                self.invalid_count += 1
                logger.warning(f"⚠️  Invalid event: {error_msg} | ID: {event.get('event_id', 'N/A')}")
                return
            
            # Sanitize event
            clean_event = self.validator.sanitize_event(event)
            
            # Enrich event
            enriched_event = self.validator.enrich_event(clean_event)
            
            # Send to clean topic
            future = self.producer.send(
                self.output_topic,
                key=key.encode('utf-8') if key else None,
                value=enriched_event
            )
            
            # Confirm delivery
            record_metadata = future.get(timeout=5)
            
            self.valid_count += 1
            
            if self.valid_count % 100 == 0:
                logger.info(
                    f"✅ Processed: {self.processed_count} | "
                    f"Valid: {self.valid_count} | "
                    f"Invalid: {self.invalid_count} | "
                    f"Success rate: {(self.valid_count/self.processed_count)*100:.1f}%"
                )
        
        except KafkaError as e:
            logger.error(f"❌ Kafka error processing event: {e}")
        except Exception as e:
            logger.error(f"❌ Error processing event: {e}")
            self.invalid_count += 1
    
    def run(self):
        """Run the stream processor continuously"""
        logger.info("🚀 Starting stream processor...")
        logger.info("⏳ Waiting for messages from raw_events topic...")
        
        retry_attempts = 0
        max_retries = 5
        
        while retry_attempts < max_retries:
            try:
                for message in self.consumer:
                    retry_attempts = 0  # Reset on successful message
                    key = message.key.decode('utf-8') if message.key else None
                    event = message.value
                    
                    self.process_event(key, event)
                    
                    # Commit offset after processing
                    self.consumer.commit()
            
            except KeyboardInterrupt:
                logger.info("⏹️  Processor stopped by user")
                break
            except (ValueError, OSError) as e:
                # Windows-specific error during consumer polling
                retry_attempts += 1
                if retry_attempts < max_retries:
                    logger.warning(f"⚠️  Connection issue (attempt {retry_attempts}/{max_retries}): {e}")
                    logger.info(f"⏳ Retrying in 10 seconds...")
                    time.sleep(10)
                    
                    # Recreate consumer
                    try:
                        self.consumer.close()
                    except:
                        pass
                    
                    self.consumer = get_kafka_consumer(
                        topic=self.input_topic,
                        group_id=self.group_id
                    )
                    logger.info("✅ Consumer reconnected, resuming processing...")
                else:
                    logger.error(f"❌ Failed after {max_retries} retry attempts")
                    break
            except Exception as e:
                logger.error(f"❌ Unexpected error: {e}")
                retry_attempts += 1
                if retry_attempts < max_retries:
                    time.sleep(5)
                else:
                    break
        
        # Graceful shutdown
        try:
            self.producer.flush()
            self.producer.close()
        except Exception as e:
            logger.warning(f"⚠️  Error closing producer: {e}")
        
        try:
            self.consumer.close()
        except (ValueError, OSError) as e:
            # Windows-specific error with invalid file descriptors
            logger.warning(f"⚠️  Error closing consumer (expected on Windows): {e}")
        except Exception as e:
            logger.warning(f"⚠️  Error closing consumer: {e}")
        
        logger.info(f"📊 Final stats:")
        logger.info(f"   Total processed: {self.processed_count}")
        logger.info(f"   Valid events: {self.valid_count}")
        logger.info(f"   Invalid events: {self.invalid_count}")
        logger.info("👋 Processor shutdown complete")


if __name__ == "__main__":
    processor = StreamProcessor()
    processor.run()
