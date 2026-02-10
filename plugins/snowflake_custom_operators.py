"""
Custom Snowflake Operators for E-commerce Pipeline
Extends base Snowflake operators with business-specific functionality
"""
from datetime import datetime
from typing import Any, Dict, Optional

from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
from airflow.providers.snowflake.operators.snowflake import SnowflakeOperator


class SnowflakeDataQualityOperator(SnowflakeOperator):
    """
    Custom operator for data quality checks in Snowflake
    Validates data completeness, freshness, and accuracy
    """
    
    template_fields = ('sql', 'parameters', 'check_name')
    
    def __init__(
        self,
        *,
        check_name: str,
        threshold: Optional[float] = None,
        fail_on_error: bool = True,
        **kwargs
    ):
        """
        :param check_name: Name of the quality check
        :param threshold: Threshold value for quality metric
        :param fail_on_error: Whether to fail task if check fails
        """
        super().__init__(**kwargs)
        self.check_name = check_name
        self.threshold = threshold
        self.fail_on_error = fail_on_error
    
    def execute(self, context: Dict[str, Any]):
        """Execute quality check"""
        self.log.info(f"🔍 Running data quality check: {self.check_name}")
        
        # Run the SQL query
        hook = SnowflakeHook(snowflake_conn_id=self.snowflake_conn_id)
        result = hook.get_first(self.sql, parameters=self.parameters)
        
        if result is None:
            if self.fail_on_error:
                raise ValueError(f"Data quality check '{self.check_name}' returned no results")
            else:
                self.log.warning(f"⚠️ Data quality check '{self.check_name}' returned no results")
                return None
        
        # Extract metric value (assumes first column is the metric)
        metric_value = result[0] if isinstance(result, tuple) else result
        
        self.log.info(f"📊 Quality metric '{self.check_name}': {metric_value}")
        
        # Check threshold if provided
        if self.threshold is not None:
            if metric_value < self.threshold:
                error_msg = f"❌ Quality check '{self.check_name}' failed: {metric_value} < {self.threshold}"
                if self.fail_on_error:
                    raise ValueError(error_msg)
                else:
                    self.log.warning(error_msg)
            else:
                self.log.info(f"✅ Quality check '{self.check_name}' passed: {metric_value} >= {self.threshold}")
        
        # Store result in XCom
        context['ti'].xcom_push(key=f'quality_check_{self.check_name}', value=metric_value)
        
        return metric_value


class SnowflakeTableRefreshOperator(SnowflakeOperator):
    """
    Custom operator to refresh materialized views or tables
    Handles incremental updates and full refreshes
    """
    
    template_fields = ('target_table', 'source_query', 'parameters')
    
    def __init__(
        self,
        *,
        target_table: str,
        source_query: str,
        refresh_mode: str = 'incremental',
        partition_column: Optional[str] = None,
        lookback_days: int = 7,
        **kwargs
    ):
        """
        :param target_table: Target table to refresh (schema.table)
        :param source_query: Query to fetch source data
        :param refresh_mode: 'incremental' or 'full'
        :param partition_column: Column for incremental refresh
        :param lookback_days: Days to look back for incremental refresh
        """
        self.target_table = target_table
        self.source_query = source_query
        self.refresh_mode = refresh_mode
        self.partition_column = partition_column
        self.lookback_days = lookback_days
        
        # Build SQL based on refresh mode
        if refresh_mode == 'full':
            sql = f"""
            -- Full table refresh
            CREATE OR REPLACE TABLE {target_table} AS
            {source_query};
            """
        elif refresh_mode == 'incremental':
            if not partition_column:
                raise ValueError("partition_column required for incremental refresh")
            
            sql = f"""
            -- Incremental refresh
            MERGE INTO {target_table} target
            USING (
                {source_query}
                WHERE {partition_column} >= DATEADD(day, -{lookback_days}, CURRENT_DATE())
            ) source
            ON target.{partition_column} = source.{partition_column}
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *;
            """
        else:
            raise ValueError(f"Invalid refresh_mode: {refresh_mode}")
        
        super().__init__(sql=sql, **kwargs)
    
    def execute(self, context: Dict[str, Any]):
        """Execute table refresh"""
        self.log.info(f"🔄 Refreshing table: {self.target_table} (mode: {self.refresh_mode})")
        
        start_time = datetime.now()
        result = super().execute(context)
        duration = (datetime.now() - start_time).total_seconds()
        
        self.log.info(f"✅ Table refresh completed in {duration:.2f} seconds")
        
        # Store metrics in XCom
        context['ti'].xcom_push(key='refresh_duration', value=duration)
        context['ti'].xcom_push(key='refresh_mode', value=self.refresh_mode)
        
        return result


class SnowflakeMetricsCollectorOperator(SnowflakeOperator):
    """
    Collects business metrics from Snowflake and stores in XCom
    Used for monitoring and alerting
    """
    
    template_fields = ('sql', 'parameters', 'metric_names')
    
    def __init__(
        self,
        *,
        metric_names: list,
        alert_thresholds: Optional[Dict[str, float]] = None,
        **kwargs
    ):
        """
        :param metric_names: List of metric names (should match SQL column names)
        :param alert_thresholds: Dict of metric_name: threshold for alerts
        """
        super().__init__(**kwargs)
        self.metric_names = metric_names
        self.alert_thresholds = alert_thresholds or {}
    
    def execute(self, context: Dict[str, Any]):
        """Collect metrics"""
        self.log.info(f"📈 Collecting metrics: {', '.join(self.metric_names)}")
        
        hook = SnowflakeHook(snowflake_conn_id=self.snowflake_conn_id)
        result = hook.get_first(self.sql, parameters=self.parameters)
        
        if not result:
            self.log.warning("⚠️ No metrics returned from query")
            return None
        
        # Map metrics to names
        metrics = dict(zip(self.metric_names, result))
        
        # Log and check thresholds
        for metric_name, value in metrics.items():
            self.log.info(f"   {metric_name}: {value}")
            
            # Check alert threshold
            if metric_name in self.alert_thresholds:
                threshold = self.alert_thresholds[metric_name]
                if value < threshold:
                    self.log.warning(f"🚨 ALERT: {metric_name} = {value} < threshold {threshold}")
        
        # Store all metrics in XCom
        context['ti'].xcom_push(key='business_metrics', value=metrics)
        
        return metrics
