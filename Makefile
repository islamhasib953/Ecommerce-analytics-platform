# ===========================================
# E-COMMERCE DATA PIPELINE - Quick Start
# ===========================================

.PHONY: help setup start stop clean logs producer processor consumer dashboard all

help:
	@echo "==================================================================="
	@echo "  E-Commerce Real-Time Data Pipeline"
	@echo "==================================================================="
	@echo ""
	@echo "Quick Start:"
	@echo "  make setup        - Install dependencies and create topics"
	@echo "  make start        - Start all Docker services"
	@echo "  make all          - Show next steps"
	@echo ""
	@echo "Run Pipeline (use 4 terminals):"
	@echo "  make producer     - Terminal 1: Run Kafka producer"
	@echo "  make processor    - Terminal 2: Run stream processor"
	@echo "  make consumer     - Terminal 3: Run Snowflake consumer"
	@echo "  make dashboard    - Terminal 4: Run Streamlit dashboard"
	@echo ""
	@echo "Management:"
	@echo "  make logs         - Show Docker logs"
	@echo "  make stop         - Stop all services"
	@echo "  make clean        - Stop and remove all containers"
	@echo ""
	@echo "DBT:"
	@echo "  make dbt-run      - Run DBT models"
	@echo "  make dbt-test     - Run DBT tests"
	@echo "  make dbt-docs     - Generate and serve DBT docs"
	@echo ""

# Setup environment
setup:
	@echo "🔧 Setting up environment..."
	@uv pip install -r requirements.txt
	@timeout /t 10 /nobreak >nul
	@.venv\Scripts\python.exe scripts\create_topics.py
	@.venv\Scripts\python.exe scripts\setup_snowflake.py
	@echo "✅ Setup complete!"

# Start Docker services
start:
	@echo "🚀 Starting Docker services..."
	@docker-compose up -d
	@echo "✅ Docker services started!"
	@echo ""
	@echo "Services running:"
	@echo "  - Kafka UI:      http://localhost:8080"
	@echo "  - Airflow:       http://localhost:8081"
	@echo "  - Grafana:       http://localhost:3000"
	@echo "  - Spark Master:  http://localhost:8082"
	@echo "  - MinIO Console: http://localhost:9001"

# Run Producer
producer:
	@echo "📤 Starting Kafka Producer..."
	@.venv\Scripts\python.exe scripts\run_producer.py

# Run Processor
processor:
	@echo "🔄 Starting Stream Processor..."
	@.venv\Scripts\python.exe scripts\run_processor.py

# Run Consumer
consumer:
	@echo "📥 Starting Snowflake Consumer..."
	@.venv\Scripts\python.exe scripts\run_consumer.py

# Run Dashboard
dashboard:
	@echo "📊 Starting Dashboard..."
	@streamlit run src\dashboard\app.py --server.port 8501

# Start everything
all: start
	@echo ""
	@echo "🎯 Complete pipeline ready!"
	@echo ""
	@echo "Next steps - Open 4 new PowerShell terminals:"
	@echo ""
	@echo "  Terminal 1: make producer"
	@echo "  Terminal 2: make processor"
	@echo "  Terminal 3: make consumer"
	@echo "  Terminal 4: make dashboard"
	@echo ""
	@echo "Dashboard will be at: http://localhost:8501"
	@echo ""

# Show logs
logs:
	@docker-compose logs -f

# Stop services
stop:
	@echo "⏹️  Stopping services..."
	@docker-compose stop
	@echo "✅ Services stopped!"

# Clean everything
clean:
	@echo "🧹 Cleaning up..."
	@docker-compose down -v
	@echo "✅ Cleanup complete!"

# DBT commands
dbt-run:
	@cd dbt\ecommerce && dbt run

dbt-test:
	@cd dbt\ecommerce && dbt test

dbt-docs:
	@cd dbt\ecommerce && dbt docs generate && dbt docs serve

	@echo "  make docker-restart - Restart all Docker services"
	@echo "  make docker-logs    - View Docker logs"
	@echo "  make clean          - Clean temporary files"
	@echo "  make clean-all      - Clean everything (including Docker volumes)"
	@echo ""
	@echo "==================================================================="

install:
	@echo Installing Python dependencies...
	uv pip install -r requirements.txt
	@echo Dependencies installed successfully!

setup:
	@if not exist .env (copy .env.example .env && echo .env file created! Please update it with your Snowflake credentials.) else (echo .env already exists)

# Docker commands
docker-up:
	@echo Starting all Docker services (12 services)...
	docker-compose up -d
	@echo Waiting for services to initialize...
	timeout /t 15
	@echo Services started! Check status with: docker-compose ps

docker-down:
	@echo Stopping all Docker services...
	docker-compose down

docker-restart:
	@echo Restarting all Docker services...
	docker-compose restart

docker-logs:
	docker-compose logs -f

# Data generation and loading
generate-data:
	@echo Generating sample data (10K products, 100K customers)...
	python scripts/run_generate_data.py

load-data:
	@echo Loading data to Snowflake...
	python scripts/run_load_data.py

# dbt
run-dbt:
	@echo Running dbt transformations...
	cd dbt && dbt deps && dbt run && dbt test

# Elasticsearch
index-es:
	@echo Indexing data to Elasticsearch...
	python scripts/run_elasticsearch_indexer.py

# Run pipeline components
run-producer:
	@echo Running event producer...
	python scripts/run_enhanced_producer.py

run-processor:
	@echo Running stream processor...
	python scripts/run_stream_processor.py

run-consumer:
	@echo Running Snowflake consumer...
	python scripts/run_snowflake_consumer.py

run-dashboard:
	@echo Running Streamlit dashboard...
	python scripts/run_dashboard.py

run-api:
	@echo Running FastAPI server...
	python scripts/run_api.py

# Testing
test:
	@echo Running unit tests...
	python -m pytest tests/ -v

quality:
	@echo Running data quality checks...
	python scripts/run_quality_checks.py

validate:
	@echo Validating environment setup...
	python validate_setup.py

# Cleanup
clean:
	@echo Cleaning temporary files...
	@if exist __pycache__ rmdir /s /q __pycache__
	@if exist .pytest_cache rmdir /s /q .pytest_cache
	@for /d /r . %%d in (__pycache__) do @if exist "%%d" rmdir /s /q "%%d"
	@if exist .mypy_cache rmdir /s /q .mypy_cache
	@echo Cleaned temporary files!

clean-all: clean
	@echo WARNING: This will remove all Docker volumes and data!
	@echo Press Ctrl+C to cancel, or
	@pause
	docker-compose down -v
	@echo All Docker volumes removed!
