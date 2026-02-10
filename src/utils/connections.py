"""
Connection utilities for external services
Manages connections to Snowflake, Redis, Kafka, etc.
"""
import json
from typing import Optional

import redis
import snowflake.connector
from kafka import KafkaConsumer, KafkaProducer

from config import KafkaConfig, RedisConfig, SnowflakeConfig

from .logger import get_logger

logger = get_logger(__name__)


def get_snowflake_connection():
    """
    Create and return a Snowflake connection
    
    Returns:
        Snowflake connection object
    """
    try:
        conn = snowflake.connector.connect(
            account=SnowflakeConfig.ACCOUNT,
            user=SnowflakeConfig.USER,
            password=SnowflakeConfig.PASSWORD,
            warehouse=SnowflakeConfig.WAREHOUSE,
            database=SnowflakeConfig.DATABASE,
            schema=SnowflakeConfig.SCHEMA,
            role=SnowflakeConfig.ROLE
        )
        logger.info("✅ Connected to Snowflake successfully")
        return conn
    except Exception as e:
        logger.error(f"❌ Failed to connect to Snowflake: {e}")
        raise


def get_redis_client() -> redis.Redis:
    """
    Create and return a Redis client
    
    Returns:
        Redis client instance
    """
    try:
        client = redis.Redis(
            host=RedisConfig.HOST,
            port=RedisConfig.PORT,
            db=RedisConfig.DB,
            decode_responses=RedisConfig.DECODE_RESPONSES
        )
        # Test connection
        client.ping()
        logger.info("✅ Connected to Redis successfully")
        return client
    except Exception as e:
        logger.error(f"❌ Failed to connect to Redis: {e}")
        raise


def get_kafka_producer() -> KafkaProducer:
    """
    Create and return a Kafka producer
    
    Returns:
        KafkaProducer instance
    """
    try:
        producer = KafkaProducer(
            **KafkaConfig.PRODUCER_CONFIG,
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )
        logger.info("✅ Kafka Producer created successfully")
        return producer
    except Exception as e:
        logger.error(f"❌ Failed to create Kafka Producer: {e}")
        raise


def get_kafka_consumer(
    topic: str,
    group_id: str,
    auto_offset_reset: str = 'earliest'
) -> KafkaConsumer:
    """
    Create and return a Kafka consumer
    
    Args:
        topic: Topic to consume from
        group_id: Consumer group ID
        auto_offset_reset: Where to start consuming ('earliest' or 'latest')
        
    Returns:
        KafkaConsumer instance
    """
    try:
        consumer = KafkaConsumer(
            topic,
            **KafkaConfig.CONSUMER_CONFIG,
            group_id=group_id,
            auto_offset_reset=auto_offset_reset,
            value_deserializer=lambda v: json.loads(v.decode('utf-8'))
        )
        logger.info(f"✅ Kafka Consumer created for topic: {topic}")
        return consumer
    except Exception as e:
        logger.error(f"❌ Failed to create Kafka Consumer: {e}")
        raise
