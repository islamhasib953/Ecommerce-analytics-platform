# Airflow Plugins

Custom Airflow operators, sensors, and hooks for E-commerce pipeline.

## 📁 Contents

### `snowflake_custom_operators.py`
Custom Snowflake operators with business logic:
- **SnowflakeDataQualityOperator**: Automated data quality checks with thresholds
- **SnowflakeTableRefreshOperator**: Smart table refresh (full/incremental)
- **SnowflakeMetricsCollectorOperator**: Business metrics collection with alerting

### `kafka_monitoring_plugin.py`
Kafka health monitoring components:
- **KafkaTopicLagSensor**: Monitor consumer lag before proceeding
- **KafkaHealthCheckOperator**: Comprehensive Kafka health validation

## 🎯 Usage Examples

### Data Quality Check
```python
from plugins.snowflake_custom_operators import SnowflakeDataQualityOperator

check_completeness = SnowflakeDataQualityOperator(
    task_id='check_data_completeness',
    check_name='customer_id_completeness',
    sql="SELECT COUNT(CUSTOMER_ID) / COUNT(*) * 100 FROM events",
    threshold=95.0,  # Fail if < 95%
    snowflake_conn_id='snowflake_default'
)
```

### Kafka Health Check
```python
from plugins.kafka_monitoring_plugin import KafkaHealthCheckOperator

kafka_health = KafkaHealthCheckOperator(
    task_id='verify_kafka',
    topics=['raw_events', 'processed_events'],
    bootstrap_servers='localhost:29092'
)
```

## 🔧 Integration

These plugins are automatically loaded by Airflow. Use them in your DAGs like standard operators.
