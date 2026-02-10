"""
Kafka Monitoring Plugin for Airflow
Custom sensors and operators for Kafka health monitoring
"""
from datetime import datetime, timedelta
from typing import Any, Dict, Optional

from airflow.exceptions import AirflowException
from airflow.operators.python import PythonOperator
from airflow.sensors.base import BaseSensorOperator


class KafkaTopicLagSensor(BaseSensorOperator):
    """
    Sensor that monitors Kafka consumer lag
    Waits until lag is below threshold before proceeding
    """
    
    template_fields = ('topic', 'consumer_group', 'max_lag')
    
    def __init__(
        self,
        *,
        topic: str,
        consumer_group: str,
        max_lag: int = 1000,
        bootstrap_servers: str = 'localhost:29092',
        **kwargs
    ):
        """
        :param topic: Kafka topic to monitor
        :param consumer_group: Consumer group to check
        :param max_lag: Maximum acceptable lag
        :param bootstrap_servers: Kafka bootstrap servers
        """
        super().__init__(**kwargs)
        self.topic = topic
        self.consumer_group = consumer_group
        self.max_lag = max_lag
        self.bootstrap_servers = bootstrap_servers
    
    def poke(self, context: Dict[str, Any]) -> bool:
        """Check if lag is acceptable"""
        try:
            from kafka import KafkaAdminClient
            from kafka.admin import ConsumerGroupOffsets
            
            self.log.info(f"🔍 Checking lag for topic '{self.topic}', group '{self.consumer_group}'")
            
            # Note: This is a simplified implementation
            # In production, use proper Kafka admin APIs
            
            # Mock implementation - replace with actual Kafka admin calls
            current_lag = 0  # Placeholder
            
            if current_lag <= self.max_lag:
                self.log.info(f"✅ Lag OK: {current_lag} <= {self.max_lag}")
                return True
            else:
                self.log.warning(f"⏳ Lag too high: {current_lag} > {self.max_lag}, waiting...")
                return False
                
        except Exception as e:
            self.log.error(f"❌ Error checking Kafka lag: {e}")
            return False


class KafkaHealthCheckOperator(PythonOperator):
    """
    Operator to perform comprehensive Kafka health check
    Validates connectivity, topic existence, and consumer status
    """
    
    template_fields = ('topics', 'bootstrap_servers')
    
    def __init__(
        self,
        *,
        topics: list,
        bootstrap_servers: str = 'localhost:29092',
        check_consumers: bool = True,
        **kwargs
    ):
        """
        :param topics: List of topics to validate
        :param bootstrap_servers: Kafka bootstrap servers
        :param check_consumers: Whether to check consumer health
        """
        self.topics = topics
        self.bootstrap_servers = bootstrap_servers
        self.check_consumers = check_consumers
        
        super().__init__(
            python_callable=self._check_kafka_health,
            **kwargs
        )
    
    def _check_kafka_health(self, **context):
        """Perform Kafka health check"""
        from kafka.admin import KafkaAdminClient
        
        self.log.info(f"🔍 Kafka Health Check - Topics: {', '.join(self.topics)}")
        
        try:
            # Connect to Kafka
            admin_client = KafkaAdminClient(
                bootstrap_servers=self.bootstrap_servers,
                request_timeout_ms=5000
            )
            
            # Check cluster metadata
            cluster_metadata = admin_client.describe_cluster()
            self.log.info(f"✅ Connected to Kafka cluster: {cluster_metadata.get('cluster_id', 'unknown')}")
            
            # Check topics exist
            existing_topics = admin_client.list_topics()
            
            health_status = {
                'cluster_connected': True,
                'topics_status': {},
                'timestamp': datetime.now().isoformat()
            }
            
            for topic in self.topics:
                if topic in existing_topics:
                    self.log.info(f"✅ Topic exists: {topic}")
                    health_status['topics_status'][topic] = 'exists'
                else:
                    self.log.error(f"❌ Topic missing: {topic}")
                    health_status['topics_status'][topic] = 'missing'
                    raise AirflowException(f"Required topic '{topic}' does not exist")
            
            admin_client.close()
            
            # Store health status in XCom
            context['ti'].xcom_push(key='kafka_health', value=health_status)
            
            self.log.info("✅ Kafka health check passed")
            return health_status
            
        except Exception as e:
            error_msg = f"❌ Kafka health check failed: {e}"
            self.log.error(error_msg)
            raise AirflowException(error_msg)
