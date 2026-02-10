# Architecture Guide

This document provides an in-depth explanation of the E-Commerce Analytics Platform architecture.

## Table of Contents

- [Overview](#overview)
- [Components](#components)
- [Data Flow](#data-flow)
- [Technology Stack](#technology-stack)
- [Deployment](#deployment)
- [Scaling Considerations](#scaling-considerations)

---

## Overview

The platform follows a modern data engineering architecture with the following principles:

1. **Real-time Processing**: Sub-second latency from event generation to storage
2. **Scalability**: Horizontal scaling via Kafka partitions and Snowflake compute
3. **Reliability**: Fault-tolerant with consumer offsets and retry mechanisms
4. **Modularity**: Independent components that can be developed and deployed separately
5. **Observability**: Comprehensive logging and monitoring via Airflow

---

## Components

### 1. Event Producer
- **File**: `src/producers/enhanced_event_producer.py`
- **Responsibility**: Generate realistic e-commerce events
- **Technology**: Python, kafka-python, Faker
- **Output**: JSON events to Kafka `raw_events` topic
- **Rate**: 10-20 events/second

### 2. Stream Processor
- **File**: `src/processors/stream_processor.py`
- **Responsibility**: Validate, clean, and enrich events
- **Technology**: Python, Pydantic, kafka-python
- **Input**: Kafka `raw_events` topic
- **Output**: Kafka `clean_events` topic
- **Processing**: Schema validation, data sanitization, enrichment

### 3. Snowflake Consumer
- **File**: `src/consumers/snowflake_consumer.py`
- **Responsibility**: Load clean events into data warehouse
- **Technology**: Python, snowflake-connector-python, kafka-python
- **Input**: Kafka `clean_events` topic
- **Output**: Snowflake `KAFKA_EVENTS_SILVER` table
- **Batch Size**: 100 events per insert

### 4. dbt Transformations
- **Location**: `dbt/models/`
- **Responsibility**: Transform raw data into analytics tables
- **Technology**: dbt, SQL, Jinja
- **Input**: `RAW_DATA.KAFKA_EVENTS_SILVER`
- **Output**: `RAW_DATA_ANALYTICS` schema (9 models)
- **Execution**: Daily via Airflow DAG

### 5. Airflow Orchestration
- **Location**: `dags/`
- **Responsibility**: Schedule and monitor workflows
- **Technology**: Apache Airflow, Astronomer
- **DAGs**: 
  - `ecommerce_dbt_daily_analytics` (daily at 2 AM)
  - `realtime_monitoring` (every 15 minutes)

### 6. Streamlit Dashboards
- **Location**: `src/dashboard/`
- **Responsibility**: Visualize data for end users
- **Technology**: Streamlit, Plotly, Redis
- **Dashboards**:
  - Business Analytics (port 8501)
  - Real-time Events (port 8502)

---

## Data Flow

See the [Data Flow Diagram](images/data-flow-diagram.png) for a visual representation.

### Step-by-Step Flow

1. **Event Generation** (0ms)
   - Producer generates event (PAGE_VIEW, PRODUCT_VIEW, ADD_TO_CART, PURCHASE)
   - Event includes customer, session, product, and metadata
   - Sent to Kafka `raw_events` topic

2. **Stream Processing** (<100ms)
   - Processor consumes from `raw_events`
   - Validates schema using Pydantic
   - Sanitizes data (removes special chars)
   - Enriches with processing timestamp
   - Publishes to `clean_events` topic

3. **Data Warehouse Loading** (<1 second)
   - Consumer consumes from `clean_events`
   - Batches 100 events together
   - Transforms JSON to tabular format
   - Inserts into Snowflake `KAFKA_EVENTS_SILVER`

4. **Transformation** (daily at 2 AM, ~10 minutes)
   - Airflow triggers dbt DAG
   - dbt runs staging models (parse JSON, deduplicate)
   - dbt runs mart models (create analytics tables)
   - dbt runs tests (validate data quality)
   - Results stored in `RAW_DATA_ANALYTICS` schema

5. **Visualization** (on-demand)
   - User opens dashboard
   - Dashboard queries Snowflake
   - Results cached in Redis (5 min TTL)
   - Charts rendered with Plotly

---

## Technology Stack

### Data Processing
- **Kafka**: Event streaming (Confluent Platform 7.5.0)
- **Zookeeper**: Kafka coordination
- **Python**: Event processing logic
- **Pydantic**: Data validation

### Data Storage
- **Snowflake**: Cloud data warehouse
- **Redis**: Query result caching

### Data Transformation
- **dbt**: SQL-based data modeling

### Orchestration
- **Airflow**: Workflow scheduling (Astronomer runtime 12.1.1)

### Visualization
- **Streamlit**: Dashboard framework
- **Plotly**: Interactive charts

### Infrastructure
- **Docker**: Containerization
- **Docker Compose**: Multi-container orchestration

---

## Deployment

### Local Development
1. Clone repository
2. Install dependencies (uv, Astro CLI)
3. Configure `.env` with Snowflake credentials
4. Run `astro dev start`
5. Create Kafka topics
6. Run dbt models
7. Start producer, processor, consumer, dashboards

### Production Deployment

#### Option 1: Astronomer Cloud
1. Sign up at astronomer.io
2. Deploy Airflow DAGs via `astro deploy`
3. Configure connections in Airflow UI
4. Set up monitoring and alerts

#### Option 2: Self-Hosted
1. Deploy Kafka cluster (3+ brokers for HA)
2. Set up Snowflake with appropriate warehouses
3. Deploy Airflow on Kubernetes
4. Run producer/processor/consumer as systemd services
5. Deploy dashboards with Nginx reverse proxy
6. Set up monitoring (Prometheus + Grafana)

---

## Scaling Considerations

### Kafka
- **Current**: 3 partitions per topic
- **Scaling**: Increase partitions to 10+ for higher throughput
- **Consumer Groups**: Run multiple consumer instances

### Snowflake
- **Current**: COMPUTE_WH (Small)
- **Scaling**: Upgrade to Medium/Large for faster queries
- **Auto-scaling**: Enable auto-suspend and auto-resume

### dbt
- **Current**: All models run sequentially
- **Scaling**: Use dbt Cloud for parallel execution
- **Incremental models**: Switch to incremental for large tables

### Dashboards
- **Current**: Single Streamlit instances
- **Scaling**: Deploy multiple instances behind load balancer
- **Caching**: Increase Redis cache TTL for static data

---

## Monitoring

### Key Metrics

#### Kafka
- Consumer lag (should be < 1000 messages)
- Producer throughput (events/second)
- Error rate (should be < 1%)

#### Snowflake
- Query execution time (should be < 5 seconds)
- Warehouse utilization (should be 50-80%)
- Credit usage (monitor costs)

#### Airflow
- DAG success rate (should be > 99%)
- Task duration (monitor for slowdowns)
- Schedule delay (should be < 5 minutes)

#### Dashboards
- Page load time (should be < 2 seconds)
- Redis cache hit rate (should be > 80%)
- Concurrent users (capacity planning)

---

## Security

### Data in Transit
- Kafka: SSL/TLS encryption
- Snowflake: SSL connections only

### Data at Rest
- Snowflake: AES-256 encryption
- Kafka: Encrypted volumes

### Access Control
- Snowflake: Role-based access control (RBAC)
- Airflow: User authentication (admin/users)
- Kafka: ACLs for topic access

### Secrets Management
- `.env` file for local development
- Airflow Connections for credentials
- Production: AWS Secrets Manager or HashiCorp Vault

---

## Troubleshooting

### Common Issues

#### Kafka Consumer Lag
- **Symptom**: Consumer lag increasing over time
- **Cause**: Slow Snowflake inserts or network issues
- **Solution**: Increase batch size, optimize Snowflake schema

#### dbt Model Failures
- **Symptom**: dbt DAG fails with SQL errors
- **Cause**: Schema changes, missing source data
- **Solution**: Check `dbt/logs/`, validate source tables

#### Dashboard Loading Slow
- **Symptom**: Dashboard takes > 5 seconds to load
- **Cause**: Large result sets, expired cache
- **Solution**: Reduce query scope, increase cache TTL

---

## Future Enhancements

1. **Machine Learning**: Add predictions for churn, recommendations
2. **CDC**: Implement Change Data Capture for real-time updates
3. **Multi-region**: Deploy across multiple cloud regions
4. **Data Catalog**: Add metadata management (Datahub, Amundsen)
5. **Alerts**: Implement PagerDuty integration for critical issues

---

## References

- [Apache Kafka Documentation](https://kafka.apache.org/documentation/)
- [Snowflake Documentation](https://docs.snowflake.com/)
- [dbt Documentation](https://docs.getdbt.com/)
- [Airflow Documentation](https://airflow.apache.org/docs/)
- [Streamlit Documentation](https://docs.streamlit.io/)
