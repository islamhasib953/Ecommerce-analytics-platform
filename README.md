# Real-Time E-Commerce Analytics Platform

<div align="center">

![Platform Architecture](https://img.shields.io/badge/Architecture-Real--Time-blue)
![Status](https://img.shields.io/badge/Status-Production%20Ready-success)
![License](https://img.shields.io/badge/License-MIT-green)

**A production-grade, real-time data analytics platform for e-commerce events**

Built with modern data engineering stack to process, transform, and visualize streaming e-commerce data at scale.

</div>

---

## 📋 Table of Contents

- [Overview](#-overview)
- [Tech Stack](#-tech-stack)
- [Architecture](#-architecture)
- [Features](#-features)
- [Prerequisites](#-prerequisites)
- [Installation](#-installation)
- [Configuration](#-configuration)
- [Usage](#-usage)
- [Project Structure](#-project-structure)
- [Dashboards](#-dashboards)
- [Troubleshooting](#-troubleshooting)
- [Contributing](#-contributing)

---

## 🎯 Overview

This platform demonstrates a complete real-time analytics pipeline that:

- **Generates** realistic e-commerce events (page views, product views, add-to-cart, purchases)
- **Streams** events through Apache Kafka with multiple topics
- **Processes** data with stream processing and data quality validation
- **Stores** events in Snowflake data warehouse
- **Transforms** data using dbt (data build tool) for analytics-ready datasets
- **Orchestrates** workflows with Apache Airflow
- **Visualizes** real-time and historical metrics in Streamlit dashboards

**Use Cases:**
- Real-time business intelligence
- Customer behavior analysis
- Product performance monitoring
- Revenue tracking and forecasting
- Operational dashboards for e-commerce teams

---

## 🛠 Tech Stack

### Data Infrastructure

| Tool | Purpose | Version |
|------|---------|---------|
| ![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-231F20?style=flat&logo=apache-kafka&logoColor=white) | **Apache Kafka** | Event streaming platform for high-throughput data pipelines |
| ![Apache Airflow](https://img.shields.io/badge/Apache%20Airflow-017CEE?style=flat&logo=apache-airflow&logoColor=white) | **Apache Airflow** | Workflow orchestration and scheduling |
| ![Snowflake](https://img.shields.io/badge/Snowflake-29B5E8?style=flat&logo=snowflake&logoColor=white) | **Snowflake** | Cloud data warehouse for analytics |
| ![dbt](https://img.shields.io/badge/dbt-FF694B?style=flat&logo=dbt&logoColor=white) | **dbt** | Data transformation and modeling |
| ![Redis](https://img.shields.io/badge/Redis-DC382D?style=flat&logo=redis&logoColor=white) | **Redis** | In-memory caching for dashboard performance |

### Development Tools

| Tool | Purpose |
|------|---------|
| ![Python](https://img.shields.io/badge/Python-3776AB?style=flat&logo=python&logoColor=white) **Python 3.11+** | Core programming language |
| ![Docker](https://img.shields.io/badge/Docker-2496ED?style=flat&logo=docker&logoColor=white) **Docker** | Containerization platform |
| ![Streamlit](https://img.shields.io/badge/Streamlit-FF4B4B?style=flat&logo=streamlit&logoColor=white) **Streamlit** | Interactive dashboard framework |
| ![UV](https://img.shields.io/badge/UV-Package%20Manager-purple) **uv** | Fast Python package installer |
| ![PostgreSQL](https://img.shields.io/badge/PostgreSQL-316192?style=flat&logo=postgresql&logoColor=white) **PostgreSQL** | Airflow metadata database |
| ![Zookeeper](https://img.shields.io/badge/Zookeeper-Kafka%20Coordination-orange) **Zookeeper** | Kafka cluster coordination |

---

## 🏗 Architecture

![Project Architecture](project_structure.png)

### Data Flow Explained

**Real-Time Layer (24/7 Processing):**
1. **Event Generation**: Python producer generates realistic e-commerce events using Faker library
2. **Kafka Bronze Layer**: Events stream into `raw_events` topic (unvalidated JSON)
3. **Stream Processing**: Processor validates data using custom validators → `clean_events` topic
4. **Kafka Silver Layer**: Clean, validated events ready for consumption
5. **Snowflake Consumer**: Batch writes (100 events) to `KAFKA_EVENTS_SILVER` table

**Batch Layer (Daily at 2 AM):**
6. **Airflow Orchestration**: Triggers dbt transformations on schedule
7. **dbt Transformations**: 
   - Staging models: Parse and deduplicate Silver layer events
   - Mart models: Create 7 business analytics tables (Gold layer)
8. **Gold Layer Storage**: Analytics-ready tables in `RAW_DATA_ANALYTICS` schema

**Visualization Layer:**
9. **Real-time Dashboard** (Port 8502): Reads from Silver layer (`RAW_DATA` schema)
10. **Business Analytics Dashboard** (Port 8501): Reads from Gold layer (`RAW_DATA_ANALYTICS` schema)
11. **Redis Caching**: 5-minute TTL for dashboard query acceleration

> **📝 Note:** All configuration is in `config/settings.py` - no `.env` file needed!

---

## ✨ Features

### Real-Time Processing
- ⚡ **Sub-second latency** from event generation to visualization
- 🔄 **Automatic recovery** from failures with Kafka consumer offsets
- 📊 **Live metrics** with auto-refresh every 10 seconds

### Data Quality
- ✅ **Schema validation** with custom Python validators
- 🧹 **Data cleaning** and deduplication in stream processor
- 🔍 **Anomaly detection** in monitoring DAG

### Advanced Analytics
- 📈 **10+ KPIs** including Revenue/Customer, Cart Abandonment, Conversion Rates
- 🎯 **Customer segmentation** by behavior and lifetime value
- 💰 **Revenue analysis** by product, category, and time periods
- ⏰ **Hourly patterns** for traffic and conversion optimization
- 🛒 **Funnel analysis** from view to purchase

### Observability
- 📝 **Comprehensive logging** in all components
- 🚨 **Airflow alerting** on DAG failures
- 🖥 **Kafka UI** for topic monitoring ([localhost:8082](http://localhost:8082))

---

## 📦 Prerequisites

Before starting, ensure you have:

### Required Software
- **Docker Desktop**: Latest version ([Download](https://www.docker.com/products/docker-desktop))
- **Python 3.11+**: With pip ([Download](https://www.python.org/downloads/))
- **Git**: For cloning the repository ([Download](https://git-scm.com/downloads))

### Snowflake Account
- Sign up at [snowflake.com](https://signup.snowflake.com/) (Free trial available)
- Note your account identifier (e.g., `nm06988.me-central-1.aws`)
- Create a warehouse named `COMPUTE_WH` (or use an existing one)

### System Requirements
- **RAM**: 8GB minimum, 16GB recommended
- **Disk Space**: 10GB free for Docker images and data
- **OS**: Windows 10/11, macOS 11+, or Linux

### Optional Tools
- **VSCode** with Docker extension for better development experience

---

## 🚀 Installation

Follow these steps carefully to set up the platform:

### Step 1: Clone the Repository

```bash
git clone https://github.com/islamhasib953/Ecommerce-analytics-platform.git
cd Ecommerce-analytics-platform
```

### Step 2: Install UV Package Manager

UV is a fast Python package installer (10-100x faster than pip).

**Windows (PowerShell):**
```powershell
powershell -c "irm https://astral.sh/uv/install.ps1 | iex"
```

**macOS/Linux:**
```bash
curl -LsSf https://astral.sh/uv/install.sh | sh
```

**Verify installation:**
```bash
uv --version
```

### Step 3: Install Astro CLI

Astro CLI manages local Airflow development.

**Windows:**
```powershell
winget install -e --id Astronomer.Astro
```

**macOS:**
```bash
brew install astro
```

**Linux:**
```bash
curl -sSL install.astronomer.io | sudo bash -s
```

**Verify installation:**
```bash
astro version
```

### Step 4: Create Python Virtual Environment

```bash
# Create virtual environment using UV
uv venv

# Activate the environment
# Windows:
.\.venv\Scripts\activate
# macOS/Linux:
source .venv/bin/activate

# Install Python dependencies
uv pip install -r requirements.txt
```

### Step 5: Configure Snowflake Credentials

**Edit `config/settings.py`** with your Snowflake credentials:

```python
class SnowflakeConfig:
    """Snowflake connection settings"""
    ACCOUNT = "your_account.region.cloud"  # e.g., nm06988.me-central-1.aws
    USER = "YOUR_USERNAME"
    PASSWORD = "YOUR_PASSWORD"
    WAREHOUSE = "COMPUTE_WH"
    DATABASE = "ECOMMERCE_DB"
    SCHEMA = "RAW_DATA"
    ROLE = "ACCOUNTADMIN"
```

**Also update `dbt/profiles.yml`:**

```yaml
ecommerce_analytics:
  target: dev
  outputs:
    dev:
      account: your_account.region.cloud
      user: YOUR_USERNAME
      password: YOUR_PASSWORD
      # ... rest stays same
```

> **💡 Tip:** All other settings (Kafka, Redis) use default values and work with Docker Compose without changes.

### Step 6: Modify Astro Dockerfile

The Dockerfile needs modifications to include dbt and other dependencies.

**Edit `Dockerfile`:**

```dockerfile
FROM quay.io/astronomer/astro-runtime:12.1.1

# Install system dependencies
USER root
RUN apt-get update && apt-get install -y \
    gcc \
    g++ \
    && apt-get clean

# Switch back to astro user
USER astro

# Install Python packages
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Install dbt
RUN pip install --no-cache-dir \
    dbt-core==1.7.0 \
    dbt-snowflake==1.7.0

# Copy project files
COPY dags/ ${AIRFLOW_HOME}/dags/
COPY dbt/ ${AIRFLOW_HOME}/dbt/
COPY src/ ${AIRFLOW_HOME}/src/
COPY config/ ${AIRFLOW_HOME}/config/
```

**Edit `docker-compose.override.yml`:**

Add Kafka, Zookeeper, Redis, and Kafka UI services:

```yaml
version: "3.1"
services:
  scheduler:
    env_file:
      - .env
    volumes:
      - ./dbt:/usr/local/airflow/dbt:rw
      - ./src:/usr/local/airflow/src:rw

  webserver:
    env_file:
      - .env

  triggerer:
    env_file:
      - .env

  # Zookeeper for Kafka coordination
  zookeeper:
    image: confluentinc/cp-zookeeper:7.5.0
    hostname: zookeeper
    container_name: ${PROJECT_NAME}_zookeeper
    ports:
      - "2181:2181"
    environment:
      ZOOKEEPER_CLIENT_PORT: 2181
      ZOOKEEPER_TICK_TIME: 2000
    volumes:
      - zookeeper_data:/var/lib/zookeeper/data
      - zookeeper_log:/var/lib/zookeeper/log
    healthcheck:
      test: ["CMD", "nc", "-z", "localhost", "2181"]
      interval: 10s
      timeout: 5s
      retries: 5

  # Kafka broker
  kafka:
    image: confluentinc/cp-kafka:7.5.0
    hostname: kafka
    container_name: ${PROJECT_NAME}_kafka
    depends_on:
      - zookeeper
    ports:
      - "29092:29092"
      - "9092:9092"
    environment:
      KAFKA_BROKER_ID: 1
      KAFKA_ZOOKEEPER_CONNECT: 'zookeeper:2181'
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: PLAINTEXT:PLAINTEXT,PLAINTEXT_HOST:PLAINTEXT
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka:9092,PLAINTEXT_HOST://localhost:29092
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 1
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 1
      KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS: 0
      KAFKA_AUTO_CREATE_TOPICS_ENABLE: 'true'
    volumes:
      - kafka_data:/var/lib/kafka/data
    healthcheck:
      test: ["CMD", "kafka-broker-api-versions", "--bootstrap-server", "kafka:9092"]
      interval: 10s
      timeout: 10s
      retries: 5

  # Kafka UI for monitoring
  kafka-ui:
    image: provectuslabs/kafka-ui:latest
    container_name: ${PROJECT_NAME}_kafka-ui
    depends_on:
      - kafka
    ports:
      - "8082:8080"
    environment:
      KAFKA_CLUSTERS_0_NAME: local
      KAFKA_CLUSTERS_0_BOOTSTRAPSERVERS: kafka:9092
      KAFKA_CLUSTERS_0_ZOOKEEPER: zookeeper:2181

  # Redis for dashboard caching
  redis:
    image: redis:7.2-alpine
    hostname: redis
    container_name: ${PROJECT_NAME}_redis
    ports:
      - "6379:6379"
    volumes:
      - redis_data:/data
    healthcheck:
      test: ["CMD", "redis-cli", "ping"]
      interval: 10s
      timeout: 5s
      retries: 5

volumes:
  zookeeper_data:
  zookeeper_log:
  kafka_data:
  redis_data:
```

### Step 7: Initialize Snowflake Database

Run the setup script to create database and schema:

```bash
python -c "
from src.utils.connections import get_snowflake_connection

conn = get_snowflake_connection()
cursor = conn.cursor()

# Create database
cursor.execute('CREATE DATABASE IF NOT EXISTS ECOMMERCE_DB')
cursor.execute('USE DATABASE ECOMMERCE_DB')

# Create schemas
cursor.execute('CREATE SCHEMA IF NOT EXISTS RAW_DATA')
cursor.execute('CREATE SCHEMA IF NOT EXISTS RAW_DATA_ANALYTICS')

# Create table for Kafka events
cursor.execute('''
CREATE TABLE IF NOT EXISTS RAW_DATA.KAFKA_EVENTS_SILVER (
    EVENT_ID VARCHAR(100) PRIMARY KEY,
    EVENT_TYPE VARCHAR(50),
    USER_ID VARCHAR(100),
    SESSION_ID VARCHAR(100),
    TIMESTAMP TIMESTAMP_NTZ,
    METADATA VARIANT,
    CREATED_AT TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
)
''')

cursor.close()
conn.close()
print('✅ Snowflake database initialized successfully')
"
```

---

## ▶️ Usage

### Starting the Platform

1. **Start Docker containers (Airflow, Kafka, Redis):**

```bash
astro dev start
```

This command will:
- Build Docker images (~5-10 minutes first time)
- Start 8 containers: scheduler, webserver, triggerer, postgres, kafka, zookeeper, kafka-ui, redis
- Initialize Airflow database
- Create default Airflow user (admin/admin)

**Wait for**: "Airflow is ready" message (typically 60-90 seconds)

2. **Verify all services are running:**

```bash
astro dev ps
```

Expected output:
```
Name                        State    Ports
----------------------------------------------
ecommerce_scheduler         Up       
ecommerce_webserver         Up       0.0.0.0:8080->8080/tcp
ecommerce_triggerer         Up       
ecommerce_postgres          Up       5432/tcp
ecommerce_kafka             Up       0.0.0.0:9092->9092/tcp
ecommerce_zookeeper         Up       2181/tcp
ecommerce_kafka-ui          Up       0.0.0.0:8082->8080/tcp
ecommerce_redis             Up       0.0.0.0:6379->6379/tcp
```

3. **Create Kafka topics:**

```bash
# Create raw events topic
docker exec ecommerce_kafka kafka-topics --create \
  --topic raw_events \
  --bootstrap-server kafka:9092 \
  --partitions 3 \
  --replication-factor 1

# Create clean events topic
docker exec ecommerce_kafka kafka-topics --create \
  --topic clean_events \
  --bootstrap-server kafka:9092 \
  --partitions 3 \
  --replication-factor 1

# Verify topics created
docker exec ecommerce_kafka kafka-topics --list --bootstrap-server kafka:9092
```

4. **Run dbt models to create analytics tables:**

```bash
cd dbt
.\run-dbt.ps1  # Windows
# OR
./run-dbt.sh   # macOS/Linux (if created)
```

This will create 9 analytics models in `RAW_DATA_ANALYTICS` schema.

### Running the Data Pipeline

Open **4 separate terminal windows** (all with virtual environment activated):

**Terminal 1 - Event Producer:**
```bash
# Windows
.\.venv\Scripts\activate
python src/producers/enhanced_event_producer.py

# macOS/Linux
source .venv/bin/activate
python src/producers/enhanced_event_producer.py
```
Generates 10-20 events/second (page views, carts, purchases)

**Terminal 2 - Stream Processor:**
```bash
# Windows
.\.venv\Scripts\activate
python src/processors/stream_processor.py

# macOS/Linux
source .venv/bin/activate
python src/processors/stream_processor.py
```
Validates and cleans events from `raw_events` → `clean_events`

**Terminal 3 - Snowflake Consumer:**
```bash
# Windows
.\.venv\Scripts\activate
python src/consumers/snowflake_consumer.py

# macOS/Linux
source .venv/bin/activate
python src/consumers/snowflake_consumer.py
```
Writes clean events to Snowflake `KAFKA_EVENTS_SILVER` table

**Terminal 4 - Business Dashboard:**
```bash
# Windows
.\.venv\Scripts\activate
$env:SNOWFLAKE_DATABASE='ECOMMERCE_DB'
$env:SNOWFLAKE_SCHEMA='RAW_DATA_ANALYTICS'
streamlit run src/dashboard/business_analytics_v2.py --server.port 8501

# macOS/Linux
source .venv/bin/activate
export SNOWFLAKE_DATABASE='ECOMMERCE_DB'
export SNOWFLAKE_SCHEMA='RAW_DATA_ANALYTICS'
streamlit run src/dashboard/business_analytics_v2.py --server.port 8501
```

**Optional Terminal 5 - Real-time Dashboard:**
```bash
# Windows
.\.venv\Scripts\activate
$env:SNOWFLAKE_DATABASE='ECOMMERCE_DB'
$env:SNOWFLAKE_SCHEMA='RAW_DATA'
streamlit run src/dashboard/realtime_live_v2.py --server.port 8502

# macOS/Linux
source .venv/bin/activate
export SNOWFLAKE_DATABASE='ECOMMERCE_DB'
export SNOWFLAKE_SCHEMA='RAW_DATA'
streamlit run src/dashboard/realtime_live_v2.py --server.port 8502
```

### Accessing Services

| Service | URL | Credentials |
|---------|-----|-------------|
| **Airflow UI** | [http://localhost:8080](http://localhost:8080) | admin / admin |
| **Business Dashboard** | [http://localhost:8501](http://localhost:8501) | No auth |
| **Real-time Dashboard** | [http://localhost:8502](http://localhost:8502) | No auth |
| **Kafka UI** | [http://localhost:8082](http://localhost:8082) | No auth |

### Airflow DAGs

Enable and run the DAGs in Airflow UI:

1. **`ecommerce_dbt_daily_analytics`**: Runs dbt models daily at 2 AM
   - Refreshes all analytics tables
   - Runs data quality tests
   - Updates dashboard cache

2. **`realtime_monitoring`**: Runs every 15 minutes
   - Monitors system health
   - Tracks real-time metrics
   - Alerts on anomalies

### Stopping the Platform

```bash
# Stop all containers
astro dev stop

# Stop and remove volumes (clean slate)
astro dev stop --volumes
```

---

## 📂 Project Structure

```
ecommerce-analytics-platform/
├── .astro/                      # Astro CLI configuration
├── dags/                        # Airflow DAG definitions
│   ├── dbt_daily_analytics.py   # Daily dbt execution DAG
│   ├── realtime_monitoring.py   # Real-time monitoring DAG
│   └── example_hello_world.py   # Example DAG
├── dbt/                         # dbt project
│   ├── models/
│   │   ├── staging/             # Staging models (raw data cleaning)
│   │   │   ├── stg_kafka_events.sql
│   │   │   └── stg_events.sql
│   │   └── marts/               # Business logic models
│   │       ├── daily_sales_summary.sql
│   │       ├── product_performance.sql
│   │       ├── category_performance.sql
│   │       ├── customer_lifetime_value.sql
│   │       ├── revenue_analysis.sql
│   │       ├── hourly_patterns.sql
│   │       └── real_time_dashboard.sql
│   ├── dbt_project.yml          # dbt configuration
│   ├── profiles.yml             # Database connection profiles
│   └── run-dbt.ps1              # Helper script to run dbt
├── src/                         # Source code
│   ├── producers/               # Event generators
│   │   └── enhanced_event_producer.py  # Production-ready event producer
│   ├── processors/              # Stream processors
│   │   └── stream_processor.py  # Kafka stream processor with validation
│   ├── consumers/               # Data consumers
│   │   └── snowflake_consumer.py  # Snowflake data loader
│   ├── dashboard/               # Streamlit dashboards
│   │   ├── business_analytics_v2.py  # Enhanced Business Analytics Dashboard
│   │   └── realtime_live_v2.py       # Enhanced Real-time Events Dashboard
│   └── utils/                   # Shared utilities
│       ├── connections.py       # Database connections
│       ├── logger.py            # Logging configuration
│       ├── validators.py        # Data validation utilities
│       └── redis_cache_enhanced.py  # Redis caching layer
├── config/                      # Configuration files
│   └── settings.py              # All application settings (Snowflake, Kafka, Redis)
├── tests/                       # Unit tests
├── include/                     # Static files
├── logs/                        # Application logs
├── project_structure.png        # Architecture diagram
├── docker-compose.override.yml  # Additional Docker services
├── Dockerfile                   # Airflow Docker image
├── requirements.txt             # Python dependencies
├── pyproject.toml               # Python project metadata
├── packages.txt                 # OS-level packages
├── airflow_settings.yaml        # Airflow connections/variables
└── README.md                    # This file
```

> **📝 Note**: All configurations are in `config/settings.py` - no `.env` file needed!

---

## 📊 Dashboards

### Business Analytics Dashboard (Port 8501)

**Enhanced Features:**
- **Primary KPIs**: Total Revenue, Orders, Customers, AOV, Conversion Rate, Items/Order
- **Advanced Metrics**: 
  - Revenue per Customer
  - Cart Abandonment Rate
  - View to Cart Conversion Rate
  - Total Items Sold
- **Revenue Analysis**: Daily trends with 7-day moving average
- **Product Performance**: Top products by revenue with conversion rates
- **Category Analysis**: Sales by category with seasonal trends
- **Customer Insights**: Lifetime value, retention, and segmentation
- **Hourly Patterns**: Traffic and conversion optimization data

**Technologies:**
- Streamlit for interactive UI
- Plotly for dynamic, interactive charts
- Redis caching with 5-minute TTL for query acceleration
- Reads from Snowflake `RAW_DATA_ANALYTICS` schema (Gold Layer)

### Real-Time Dashboard (Port 8502)

**Live Monitoring Features:**
- **Live Event Stream**: Last 100 events with continuous updates
- **Real-time Metrics**: Active users, events/second, error rates  
- **Event Type Distribution**: Live breakdown of page views, cart actions, purchases
- **System Health**: Kafka consumer lag, Snowflake latency monitoring
- **Active Sessions**: Current user sessions and behavior

**Technologies:**
- Auto-refresh every 10 seconds
- Direct queries to `RAW_DATA.KAFKA_EVENTS_SILVER` (Silver Layer)
- Redis for recent event caching with 5-minute TTL
- Animated UI with live indicators

---

## 🐛 Troubleshooting

### Kafka Issues

**Problem**: Kafka container won't start or is stuck
```bash
# Check Kafka logs
docker logs ecommerce_kafka

# Restart with clean volumes
astro dev stop
docker volume rm ecommerce_kafka_data ecommerce_zookeeper_data ecommerce_zookeeper_log
astro dev start
```

**Problem**: "Connection refused" to Kafka
- Ensure you're using `localhost:29092` for external connections
- Use `kafka:9092` only inside Docker network

### Snowflake Issues

**Problem**: "Authentication failed"
- Verify credentials in `config/settings.py` and `dbt/profiles.yml`
- Check Snowflake account identifier format (should include region and cloud)
- Ensure warehouse is running

**Problem**: "Table not found" in dashboards
- Run dbt models first: `cd dbt && .\run-dbt.ps1`
- Check DAG ran successfully in Airflow UI

### Dashboard Issues

**Problem**: Dashboard shows "Run dbt models first"
- Execute: `cd dbt && .\run-dbt.ps1`
- Or trigger `ecommerce_dbt_daily_analytics` DAG in Airflow

**Problem**: Port already in use
```bash
# Windows - Find and kill process
Get-NetTCPConnection -LocalPort 8501 | ForEach-Object { Stop-Process -Id $_.OwningProcess -Force }

# macOS/Linux
lsof -ti:8501 | xargs kill -9
```

### Airflow Issues

**Problem**: DAG not appearing
- Check file syntax: `astro dev parse`
- Refresh Airflow UI
- Check scheduler logs: `docker logs ecommerce_scheduler`

**Problem**: Task failing
- Click on task in Airflow UI → View Logs
- Common fixes:
  - Add Snowflake connection in Airflow UI (Admin → Connections)
  - Ensure dbt is installed in Dockerfile

### Docker Issues

**Problem**: Out of memory
- Increase Docker memory limit (Settings → Resources → Memory → 8GB+)

**Problem**: Containers won't start
```bash
# Clean everything and restart
astro dev stop
docker system prune -af --volumes
astro dev start
```

---

## 📊 Data Flow Architecture

![Data Flow Diagram](https://raw.githubusercontent.com/islamhasib953/Ecommerce-analytics-platform/main/docs/images/data-flow-diagram.png)

### Pipeline Overview

The platform processes data through 6 main stages:

1. **Event Generation** → Producer generates realistic e-commerce events
2. **Stream Processing** → Kafka processes and validates events in real-time  
3. **Data Loading** → Consumer loads clean data into Snowflake
4. **Transformation** → dbt creates analytics-ready tables
5. **Orchestration** → Airflow schedules and monitors workflows
6. **Visualization** → Streamlit dashboards display insights

For detailed component documentation, see the [Architecture Guide](docs/ARCHITECTURE.md)

---

## 🤝 Contributing

Contributions are welcome! Please follow these guidelines:

1. **Fork the repository**
2. **Create a feature branch**: `git checkout -b feature/amazing-feature`
3. **Make your changes** and commit: `git commit -m 'Add amazing feature'`
4. **Push to branch**: `git push origin feature/amazing-feature`
5. **Open a Pull Request**

### Development Setup

```bash
# Install development dependencies
uv pip install -r requirements-dev.txt

# Run tests
pytest tests/

# Format code
black src/ dags/
isort src/ dags/

# Lint
flake8 src/ dags/
```

---

## 📝 License

This project is licensed under the MIT License - see the [LICENSE](LICENSE) file for details.

---

## 🙏 Acknowledgments

- **Apache Airflow** community for excellent orchestration tools
- **dbt Labs** for revolutionizing data transformation
- **Confluent** for Kafka Docker images
- **Streamlit** team for making dashboards easy
- **Snowflake** for generous free trial

---

<div align="center">

**Built with ❤️ by the Data Engineering Team**

⭐ Star this repo if you find it useful!

</div>
