# Include Folder

Shared resources and utilities used by Airflow DAGs.

## 📁 Structure

```
include/
├── sql_queries/
│   ├── data_quality_checks.sql    # Data validation queries
│   └── business_kpis.sql          # Real-time KPI calculations
└── helpers/
    ├── __init__.py
    └── dag_utils.py               # Shared Python utilities
```

## 📊 SQL Queries

### `data_quality_checks.sql`
Production-ready data quality checks:
- **Freshness checks**: Events in last hour
- **Completeness checks**: NULL value detection
- **Accuracy checks**: Revenue calculation validation
- **Consistency checks**: Duplicate detection, funnel logic
- **Anomaly detection**: Volume spike/drop detection

### `business_kpis.sql`
Real-time business metrics:
- Revenue metrics (15-min, hourly)
- Conversion funnel analysis
- Top performing products
- Customer activity segmentation
- System health monitoring
- Anomaly alerts

## 🐍 Python Helpers

### `dag_utils.py`
Utility functions for DAGs:
- `format_execution_summary()`: Formatted logging
- `calculate_business_metrics()`: Standard KPI calculations
- `check_threshold_alert()`: Automated alerting
- `build_slack_notification()`: Slack message formatting
- `parse_dbt_run_results()`: dbt results parser
- `validate_data_freshness()`: Data age validation

## 🎯 Usage in DAGs

### Using SQL Queries
```python
# Load and execute SQL file
with open('/usr/local/airflow/include/sql_queries/business_kpis.sql', 'r') as f:
    sql = f.read()

check_kpis = SnowflakeOperator(
    task_id='check_business_kpis',
    sql=sql,
    snowflake_conn_id='snowflake_default'
)
```

### Using Python Helpers
```python
from include.helpers import calculate_business_metrics, check_threshold_alert

# Calculate metrics
metrics = calculate_business_metrics(
    total_revenue=50000,
    total_orders=1000,
    unique_customers=500,
    total_views=10000,
    total_cart_adds=2000
)

# Check alerts
alert = check_threshold_alert(
    metric_name='conversion_rate',
    current_value=metrics['conversion_rate'],
    threshold=5.0,
    comparison='less_than'
)
```

## 🔗 Integration

These resources are automatically accessible to all DAGs in the `/usr/local/airflow/include` directory.
