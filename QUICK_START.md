# Quick Start Guide

## 🚀 5-Minute Setup

### Prerequisites Check
```powershell
# Verify installations
docker --version        # Should show 20.x or higher
python --version        # Should show 3.11 or higher
uv --version           # Should work
astro version          # Should work
```

### 1. Clone & Setup
```powershell
git clone https://github.com/islamhasib953/Ecommerce-analytics-platform.git
cd Ecommerce-analytics-platform

# Create virtual environment
uv venv
.\.venv\Scripts\activate

# Install dependencies
uv pip install -r requirements.txt
```

### 2. Configure Snowflake
Edit these files with your Snowflake credentials:

**config/settings.py:**
```python
class SnowflakeConfig:
    ACCOUNT = "your_account.region.cloud"
    USER = "YOUR_USERNAME"
    PASSWORD = "YOUR_PASSWORD"
```

**dbt/profiles.yml:**
```yaml
account: your_account.region.cloud
user: YOUR_USERNAME
password: YOUR_PASSWORD
```

### 3. Start Infrastructure
```powershell
# Start Docker containers (Kafka, Redis, Airflow)
astro dev start

# Wait 60-90 seconds for "Airflow is ready"
```

### 4. Initialize Database
```powershell
# Run from project root with venv activated
python -c "
from src.utils.connections import get_snowflake_connection
conn = get_snowflake_connection()
cursor = conn.cursor()
cursor.execute('CREATE DATABASE IF NOT EXISTS ECOMMERCE_DB')
cursor.execute('CREATE SCHEMA IF NOT EXISTS ECOMMERCE_DB.RAW_DATA')
cursor.execute('CREATE SCHEMA IF NOT EXISTS ECOMMERCE_DB.RAW_DATA_ANALYTICS')
print('✅ Database initialized')
"
```

### 5. Create Kafka Topics
```powershell
# Create raw events topic
docker exec -it $(docker ps -qf "name=kafka") kafka-topics --create --topic raw_events --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1

# Create clean events topic
docker exec -it $(docker ps -qf "name=kafka") kafka-topics --create --topic clean_events --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1
```

### 6. Run dbt Models
```powershell
cd dbt
.\run-dbt.ps1
cd ..
```

### 7. Start Pipeline Components

Open **4 separate PowerShell terminals:**

**Terminal 1 - Producer:**
```powershell
.\.venv\Scripts\activate
python src/producers/enhanced_event_producer.py
```

**Terminal 2 - Processor:**
```powershell
.\.venv\Scripts\activate
python src/processors/stream_processor.py
```

**Terminal 3 - Consumer:**
```powershell
.\.venv\Scripts\activate
python src/consumers/snowflake_consumer.py
```

**Terminal 4 - Business Dashboard:**
```powershell
.\.venv\Scripts\activate
streamlit run src/dashboard/business_analytics_v2.py --server.port 8501
```

**Terminal 5 - Real-time Dashboard (Optional):**
```powershell
.\.venv\Scripts\activate
streamlit run src/dashboard/realtime_live_v2.py --server.port 8502
```

---

## 🌐 Access Your Dashboards

| Service | URL | Description |
|---------|-----|-------------|
| Business Analytics | http://localhost:8501 | KPIs, Revenue, Products, Categories |
| Real-time Events | http://localhost:8502 | Live events, Active users, System health |
| Airflow UI | http://localhost:8080 | DAG management (admin/admin) |
| Kafka UI | http://localhost:8082 | Topic monitoring |

---

## ✅ Verification Checklist

- [ ] All Docker containers running: `astro dev ps`
- [ ] Kafka topics created: `docker exec -it $(docker ps -qf "name=kafka") kafka-topics --list --bootstrap-server localhost:9092`
- [ ] Producer generating events (check terminal output)
- [ ] Processor validating events (check terminal output)
- [ ] Consumer writing to Snowflake (check terminal output)
- [ ] Dashboards accessible on ports 8501 and 8502
- [ ] Snowflake tables exist: `RAW_DATA.KAFKA_EVENTS_SILVER` and `RAW_DATA_ANALYTICS.*`

---

## 🛑 Common Issues

**Port Already in Use:**
```powershell
# Kill process on port
$port = 8501
Stop-Process -Id (Get-NetTCPConnection -LocalPort $port).OwningProcess -Force
```

**Docker Out of Memory:**
- Increase Docker memory to 8GB+ (Docker Desktop → Settings → Resources)

**Snowflake Connection Failed:**
- Verify credentials in `config/settings.py` and `dbt/profiles.yml`
- Check account format: `account.region.cloud` (e.g., `nm06988.me-central-1.aws`)

**No Data in Dashboards:**
- Wait 2-3 minutes for pipeline to process events
- Run dbt models: `cd dbt && .\run-dbt.ps1`
- Check Airflow DAGs ran successfully

---

## 🎉 You're All Set!

Your real-time e-commerce analytics platform is now running. Events are flowing through Kafka, being processed, stored in Snowflake, and visualized in dashboards.

**Next Steps:**
- Explore the Business Analytics Dashboard to see revenue trends
- Monitor live events in the Real-time Dashboard
- Check Airflow UI for scheduled dbt runs
- Customize dbt models for your specific analytics needs
