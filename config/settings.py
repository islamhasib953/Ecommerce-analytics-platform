"""
Configuration settings for E-Commerce Data Pipeline
All configurations are centralized here - no .env file needed
"""
import os
from pathlib import Path


class SnowflakeConfig:
    """Snowflake connection settings"""
    ACCOUNT = "nm06988.me-central-1.aws"
    USER = "ISLAM"
    PASSWORD = "B9AvLRb93y8RUpi"
    WAREHOUSE = "COMPUTE_WH"
    DATABASE = "ECOMMERCE_DB"
    SCHEMA = "RAW_DATA"
    ROLE = "ACCOUNTADMIN"

class KafkaConfig:
    """Kafka settings"""
    BOOTSTRAP_SERVERS = "localhost:29092"
    
    # Topics
    RAW_TOPIC = "raw_events"
    PROCESSED_TOPIC = "processed_events"
    CLEAN_TOPIC = "clean_events"  # Alias for processed
    ANALYTICS_TOPIC = "analytics_events"
    
    # Consumer Groups
    PROCESSOR_GROUP = "stream_processor_group"
    SNOWFLAKE_GROUP = "snowflake_consumer_group"
    ANALYTICS_GROUP = "analytics_consumer_group"
    
    # Performance settings
    NUM_PARTITIONS = 3
    REPLICATION_FACTOR = 1
    BATCH_SIZE = 100
    LINGER_MS = 100
    
    # Producer configuration
    PRODUCER_CONFIG = {
        'bootstrap_servers': BOOTSTRAP_SERVERS,
        'acks': 'all',
        'retries': 3,
        'max_in_flight_requests_per_connection': 1,
        'compression_type': 'gzip',
        'linger_ms': LINGER_MS,
        'batch_size': 16384
    }
    
    # Consumer configuration
    CONSUMER_CONFIG = {
        'bootstrap_servers': BOOTSTRAP_SERVERS,
        'enable_auto_commit': True,
        'auto_commit_interval_ms': 1000,
        'session_timeout_ms': 30000,
        'max_poll_records': 500,
        'request_timeout_ms': 40000,
        'heartbeat_interval_ms': 3000,
        'max_poll_interval_ms': 300000,
        'connections_max_idle_ms': 540000
    }

class RedisConfig:
    """Redis cache settings"""
    HOST = "localhost"
    PORT = 6379
    DB = 0
    DECODE_RESPONSES = True

class MinIOConfig:
    """MinIO object storage settings"""
    ENDPOINT = "localhost:9000"
    ACCESS_KEY = "minioadmin"
    SECRET_KEY = "minioadmin"
    SECURE = False
    
    # Buckets
    RAW_DATA_BUCKET = "raw-data"
    PROCESSED_DATA_BUCKET = "processed-data"
    BACKUP_BUCKET = "backups"

class AppConfig:
    """Application settings"""
    LOG_LEVEL = "INFO"
    EVENTS_PER_SECOND = 20
    BATCH_SIZE = 100
    
    # Project paths
    PROJECT_ROOT = Path(__file__).parent.parent
    DATA_DIR = PROJECT_ROOT / "data"
    LOGS_DIR = PROJECT_ROOT / "logs"
    
    # Ensure directories exist
    DATA_DIR.mkdir(exist_ok=True)
    LOGS_DIR.mkdir(exist_ok=True)

class EventConfig:
    """Event generation settings"""
    EVENT_TYPES = [
        "PAGE_VIEW",
        "PRODUCT_VIEW", 
        "ADD_TO_CART",
        "REMOVE_FROM_CART",
        "PURCHASE",
        "SEARCH",
        "WISHLIST_ADD",
        "REVIEW"
    ]
    
    # Realistic event distribution
    EVENT_WEIGHTS = {
        "PAGE_VIEW": 0.35,
        "PRODUCT_VIEW": 0.25,
        "SEARCH": 0.15,
        "ADD_TO_CART": 0.10,
        "REMOVE_FROM_CART": 0.05,
        "WISHLIST_ADD": 0.05,
        "PURCHASE": 0.04,
        "REVIEW": 0.01
    }
    
    # Device distribution
    DEVICE_TYPES = ["mobile", "desktop", "tablet"]
    DEVICE_WEIGHTS = [0.60, 0.30, 0.10]
    
    # Countries
    COUNTRIES = {
        "US": 0.40,
        "GB": 0.15,
        "CA": 0.10,
        "DE": 0.10,
        "FR": 0.08,
        "AU": 0.07,
        "JP": 0.05,
        "Other": 0.05
    }


class LoggingConfig:
    """Logging configuration"""
    LOG_LEVEL = "INFO"
    LOG_FORMAT = "{time:YYYY-MM-DD HH:mm:ss} | {level: <8} | {name}:{function}:{line} - {message}"
    
    # Log file paths
    LOG_DIR = Path(__file__).parent.parent / "logs"
    LOG_DIR.mkdir(exist_ok=True)
    
    PRODUCER_LOG = LOG_DIR / "producer.log"
    PROCESSOR_LOG = LOG_DIR / "processor.log"
    CONSUMER_LOG = LOG_DIR / "consumer.log"
    DASHBOARD_LOG = LOG_DIR / "dashboard.log"
    
    # Rotation settings
    ROTATION = "100 MB"
    RETENTION = "7 days"


class ProcessingConfig:
    """Stream processing configuration"""
    # Batch settings
    BATCH_SIZE = 100
    BATCH_TIMEOUT = 5  # seconds
    
    # Processing settings
    MAX_RETRIES = 3
    RETRY_DELAY = 1  # seconds
    
    # Validation
    REQUIRED_FIELDS = [
        "event_id", "event_type", "timestamp", "user_id", 
        "session_id", "country", "device_type"
    ]
    
    # Event validation
    VALID_EVENT_TYPES = [
        "PAGE_VIEW",
        "PRODUCT_VIEW", 
        "ADD_TO_CART",
        "REMOVE_FROM_CART",
        "PURCHASE",
        "SEARCH",
        "WISHLIST_ADD",
        "REVIEW"
    ]
    
    # Amount validation
    MIN_AMOUNT = 0.0
    MAX_AMOUNT = 1000000.0  # 1 million max
    
    # Country validation (matches producer country list)
    VALID_COUNTRIES = ["US", "GB", "CA", "DE", "FR", "AU", "IT", "ES", "BR", "IN", "MX", "AE", "Other"]
    
    # Invalid event types for testing
    INVALID_EVENT_TYPES = ["INVALID_EVENT", "CORRUPTED_DATA", "MALFORMED_EVENT"]


class DashboardConfig:
    """Dashboard configuration"""
    TITLE = "E-Commerce Real-Time Analytics"
    PORT = 8501
    REFRESH_INTERVAL = 30  # seconds
    
    # Query limits
    MAX_ROWS = 1000
    DEFAULT_ROWS = 100
    
    # Chart settings
    CHART_HEIGHT = 400
    TABLE_HEIGHT = 400


class SparkConfig:
    """Spark configuration"""
    APP_NAME = "E-Commerce Analytics"
    MASTER = "spark://spark-master:7077"
    
    # Resources
    EXECUTOR_MEMORY = "2g"
    EXECUTOR_CORES = 2
    DRIVER_MEMORY = "1g"


