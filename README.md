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

> **📝 Note:** All configuration is loaded from `.env` file - copy `env.example` to `.env` and update with your credentials!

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

### Step 5: Configure Environment Variables

Copy the example environment file and fill in your Snowflake credentials:

**Windows (PowerShell):**
```powershell
Copy-Item env.example .env
```

**macOS/Linux:**
```bash
cp env.example .env
```

Then edit the `.env` file with your credentials:

```bash
# Open .env file in your editor
# Windows: notepad .env
# macOS: nano .env
# Linux: nano .env
```

**Update these values in `.env`:**
```dotenv
SNOWFLAKE_ACCOUNT=your_account.region.cloud  # e.g., nm06988.me-central-1.aws
SNOWFLAKE_USER=YOUR_USERNAME
SNOWFLAKE_PASSWORD=YOUR_PASSWORD
SNOWFLAKE_WAREHOUSE=COMPUTE_WH
SNOWFLAKE_DATABASE=ECOMMERCE_DB
SNOWFLAKE_SCHEMA=RAW_DATA
SNOWFLAKE_ROLE=ACCOUNTADMIN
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

---

### Understanding the Pipeline Flow

Before running the components, understand how data flows through the system:

```
1. Producer → Kafka (raw_events)
2. Processor → Reads from raw_events → Validates → Kafka (clean_events)
3. Consumer → Reads from clean_events → Snowflake (KAFKA_EVENTS_SILVER)
4. Dashboards → Read from Snowflake tables
```

**Important Notes:**
- ⚠️ **Order matters:** Start in sequence (Producer → Processor → Consumer → Dashboards)
- 🔄 **Keep running:** All terminals must stay open and running
- ⏱️ **Wait time:** Allow 10-30 seconds between starting each component
- 📊 **Data flow:** If Producer stops, no new data flows through the pipeline
- 🔍 **Monitoring:** Watch terminal outputs to ensure no errors

---

### Running the Data Pipeline

**Important:** You need to run these components in **4 separate terminals**. Each component must run continuously.

#### Step 1: Start Event Producer (Terminal 1)

The producer generates realistic e-commerce events and sends them to Kafka.

**Windows (PowerShell):**
```powershell
# Navigate to project directory
cd C:\learn\Ecommerce-analytics-platform

# Activate virtual environment
.\.venv\Scripts\activate

# Run producer
python src\producers\enhanced_event_producer.py
```

**macOS/Linux:**
```bash
# Navigate to project directory
cd ~/Ecommerce-analytics-platform

# Activate virtual environment
source .venv/bin/activate

# Run producer
python src/producers/enhanced_event_producer.py
```

**Expected Output:** You should see messages like:
```
✅ Connected to Kafka
📤 Produced event: PAGE_VIEW | User: user_123 | Session: session_456
📤 Produced event: PRODUCT_VIEW | Product: prod_789
```

---

#### Step 2: Start Stream Processor (Terminal 2)

The processor validates and cleans events from `raw_events` → `clean_events` topic.

**Windows (PowerShell):**
```powershell
# Open NEW terminal window
cd C:\learn\Ecommerce-analytics-platform

# Activate virtual environment
.\.venv\Scripts\activate

# Run processor
python src\processors\stream_processor.py
```

**macOS/Linux:**
```bash
# Open NEW terminal window
cd ~/Ecommerce-analytics-platform

# Activate virtual environment
source .venv/bin/activate

# Run processor
python src/processors/stream_processor.py
```

**Expected Output:**
```
✅ Stream processor started
🔄 Processing event: event_id_123 | Type: PRODUCT_VIEW
✅ Valid event sent to clean_events
```

---

#### Step 3: Start Snowflake Consumer (Terminal 3)

The consumer loads clean events into Snowflake `KAFKA_EVENTS_SILVER` table.

**Windows (PowerShell):**
```powershell
# Open NEW terminal window
cd C:\learn\Ecommerce-analytics-platform

# Activate virtual environment
.\.venv\Scripts\activate

# Run consumer
python src\consumers\snowflake_consumer.py
```

**macOS/Linux:**
```bash
# Open NEW terminal window
cd ~/Ecommerce-analytics-platform

# Activate virtual environment
source .venv/bin/activate

# Run consumer
python src/consumers/snowflake_consumer.py
```

**Expected Output:**
```
✅ Connected to Snowflake
✅ Connected to Kafka
💾 Batch inserted: 100 events to Snowflake
📊 Total processed: 500 events
```

---

#### Step 4: Start Business Dashboard (Terminal 4)

The dashboard visualizes analytics from the `RAW_DATA_ANALYTICS` schema.

**Windows (PowerShell):**
```powershell
# Open NEW terminal window
cd C:\learn\Ecommerce-analytics-platform

# Activate virtual environment
.\.venv\Scripts\activate

# Run dashboard
streamlit run src\dashboard\business_analytics_v2.py --server.port 8501
```

**macOS/Linux:**
```bash
# Open NEW terminal window
cd ~/Ecommerce-analytics-platform

# Activate virtual environment
source .venv/bin/activate

# Run dashboard
streamlit run src/dashboard/business_analytics_v2.py --server.port 8501
```

**Access Dashboard:** Open browser at [http://localhost:8501](http://localhost:8501)

---

#### Optional: Start Real-time Dashboard (Terminal 5)

Monitor live events from the `RAW_DATA` schema in real-time.

**Windows (PowerShell):**
```powershell
# Open NEW terminal window
cd C:\learn\Ecommerce-analytics-platform

# Activate virtual environment
.\.venv\Scripts\activate

# Run real-time dashboard
streamlit run src\dashboard\realtime_live_v2.py --server.port 8502
```

**macOS/Linux:**
```bash
# Open NEW terminal window
cd ~/Ecommerce-analytics-platform

# Activate virtual environment
source .venv/bin/activate

# Run real-time dashboard
streamlit run src/dashboard/realtime_live_v2.py --server.port 8502
```

**Access Dashboard:** Open browser at [http://localhost:8502](http://localhost:8502)

---

### 📋 Quick Commands Summary

For quick reference, here are all commands in one place:

**Windows (PowerShell):**
```powershell
# Terminal 1 - Producer
.\.venv\Scripts\activate
python src\producers\enhanced_event_producer.py

# Terminal 2 - Processor
.\.venv\Scripts\activate
python src\processors\stream_processor.py

# Terminal 3 - Consumer
.\.venv\Scripts\activate
python src\consumers\snowflake_consumer.py

# Terminal 4 - Dashboard
.\.venv\Scripts\activate
streamlit run src\dashboard\business_analytics_v2.py --server.port 8501

# Terminal 5 - Real-time Dashboard (Optional)
.\.venv\Scripts\activate
streamlit run src\dashboard\realtime_live_v2.py --server.port 8502
```

**macOS/Linux:**
```bash
# Terminal 1 - Producer
source .venv/bin/activate
python src/producers/enhanced_event_producer.py

# Terminal 2 - Processor
source .venv/bin/activate
python src/processors/stream_processor.py

# Terminal 3 - Consumer
source .venv/bin/activate
python src/consumers/snowflake_consumer.py

# Terminal 4 - Dashboard
source .venv/bin/activate
streamlit run src/dashboard/business_analytics_v2.py --server.port 8501

# Terminal 5 - Real-time Dashboard (Optional)
source .venv/bin/activate
streamlit run src/dashboard/realtime_live_v2.py --server.port 8502
```

---

### Accessing Services

| Service | URL | Credentials |
|---------|-----|-------------|
| **Airflow UI** | [http://localhost:8080](http://localhost:8080) | admin / admin |
| **Business Dashboard** | [http://localhost:8501](http://localhost:8501) | No auth |
| **Real-time Dashboard** | [http://localhost:8502](http://localhost:8502) | No auth |
| **Kafka UI** | [http://localhost:8082](http://localhost:8082) | No auth |

---

### ⚠️ Common Issues When Running Components

#### Producer Issues

**Problem:** `ModuleNotFoundError: No module named 'kafka'`
```powershell
# Solution: Install dependencies
.\.venv\Scripts\activate
uv pip install -r requirements.txt
```

**Problem:** `Connection refused to Kafka`
```powershell
# Solution: Ensure Kafka is running
docker ps | Select-String kafka
# If not running, start Docker services
astro dev start
```

#### Processor Issues

**Problem:** `No messages in raw_events topic`
```
# Solution: Ensure Producer is running first
# Check Terminal 1 - Producer should show "Produced event" messages
```

**Problem:** `Consumer group rebalancing`
```
# Normal behavior - wait 30 seconds for stabilization
```

#### Consumer Issues

**Problem:** `Snowflake authentication failed`
```powershell
# Solution: Check .env file credentials
notepad .env
# Verify SNOWFLAKE_ACCOUNT, SNOWFLAKE_USER, SNOWFLAKE_PASSWORD
```

**Problem:** `Table KAFKA_EVENTS_SILVER does not exist`
```powershell
# Solution: Run Snowflake initialization script (Step 7)
python -c "from src.utils.connections import get_snowflake_connection; ..."
```

#### Dashboard Issues

**Problem:** `No data showing in dashboard`
```powershell
# Solution 1: Run dbt models first
cd dbt
.\run-dbt.ps1

# Solution 2: Ensure Consumer has written data to Snowflake
# Check Terminal 3 - Consumer should show "Batch inserted" messages
```

**Problem:** `Port 8501 already in use`
```powershell
# Solution: Kill process using the port
Get-NetTCPConnection -LocalPort 8501 | ForEach-Object { Stop-Process -Id $_.OwningProcess -Force }
```

---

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

---

### ✅ Verify Pipeline is Working

Follow these steps to confirm everything is running correctly:

#### 1. Check Kafka Topics

**Verify topics exist:**
```powershell
docker exec ecommerce_kafka kafka-topics --list --bootstrap-server kafka:9092
```

**Expected output:**
```
raw_events
clean_events
```

**Check messages in raw_events topic:**
```powershell
docker exec ecommerce_kafka kafka-console-consumer --bootstrap-server kafka:9092 --topic raw_events --from-beginning --max-messages 5
```

You should see JSON event data.

#### 2. Check Snowflake Data

**Query Snowflake to verify data is being inserted:**
```sql
-- In Snowflake UI or using Python
SELECT COUNT(*) as total_events, 
       MAX(CREATED_AT) as latest_event
FROM RAW_DATA.KAFKA_EVENTS_SILVER;

-- Should show increasing count and recent timestamp
```

**Check event distribution:**
```sql
SELECT EVENT_TYPE, COUNT(*) as count
FROM RAW_DATA.KAFKA_EVENTS_SILVER
GROUP BY EVENT_TYPE
ORDER BY count DESC;
```

#### 3. Monitor Terminal Outputs

**Terminal 1 (Producer):** Should show:
```
✅ Connected to Kafka
📤 Event produced: event_id_123 | Type: PRODUCT_VIEW
📊 Total events produced: 1500
```

**Terminal 2 (Processor):** Should show:
```
✅ Processor started
🔄 Processing batch of 100 events
✅ Sent to clean_events topic
```

**Terminal 3 (Consumer):** Should show:
```
✅ Connected to Snowflake
💾 Batch of 100 events inserted
📊 Total inserted: 2500 events
```

**Terminal 4 (Dashboard):** Should show:
```
You can now view your Streamlit app in your browser.
Local URL: http://localhost:8501
```

#### 4. Check Dashboards

**Business Dashboard (http://localhost:8501):**
- Should show KPIs with numbers (not zeros)
- Revenue chart should show data points
- Product table should list products

**Real-time Dashboard (http://localhost:8502):**
- Event stream should update every 10 seconds
- Event type distribution chart should show data
- Active sessions count should be > 0

#### 5. Check Kafka UI

Open [http://localhost:8082](http://localhost:8082) and verify:
- Topics `raw_events` and `clean_events` exist
- Messages are flowing (check message count)
- No consumer group lag (lag should be < 100)

---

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
│   └── settings.py              # Application settings (loaded from .env)
├── tests/                       # Unit tests
├── include/                     # Static files
├── logs/                        # Application logs
├── .env                         # Environment variables (copy from env.example)
├── env.example                  # Example environment configuration
├── project_structure.png        # Architecture diagram
├── docker-compose.override.yml  # Additional Docker services
├── Dockerfile                   # Airflow Docker image
├── requirements.txt             # Python dependencies
├── pyproject.toml               # Python project metadata
├── packages.txt                 # OS-level packages
├── airflow_settings.yaml        # Airflow connections/variables
└── README.md                    # This file
```

> **📝 Note**: Configuration is loaded from `.env` file - copy `env.example` to `.env` and update with your credentials!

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
