"""
Tests for Real-time Monitoring DAG
Validates DAG structure, configuration, and task dependencies
"""
from datetime import datetime, timedelta

import pytest
from airflow.models import DagBag


@pytest.fixture
def dag_bag():
    """Load DAG bag"""
    return DagBag(dag_folder='dags/', include_examples=False)


class TestRealtimeMonitoringDAG:
    """Test suite for ecommerce_realtime_monitoring DAG"""
    
    DAG_ID = 'ecommerce_realtime_monitoring'
    
    def test_dag_loaded(self, dag_bag):
        """Test that DAG is loaded without errors"""
        assert self.DAG_ID in dag_bag.dags
        assert len(dag_bag.import_errors) == 0
    
    def test_dag_structure(self, dag_bag):
        """Test DAG basic structure and configuration"""
        dag = dag_bag.get_dag(self.DAG_ID)
        
        # Check basic config
        assert dag is not None
        assert dag.description is not None
        assert dag.schedule_interval == '*/15 * * * *'  # Every 15 minutes
        assert dag.catchup is False
        assert dag.max_active_runs == 1
        
    def test_dag_tags(self, dag_bag):
        """Test DAG has proper tags"""
        dag = dag_bag.get_dag(self.DAG_ID)
        expected_tags = ['real-time', 'monitoring', 'live', 'alerts']
        
        assert all(tag in dag.tags for tag in expected_tags)
    
    def test_default_args(self, dag_bag):
        """Test default arguments are properly configured"""
        dag = dag_bag.get_dag(self.DAG_ID)
        
        assert dag.default_args['owner'] == 'ops_team'
        assert dag.default_args['retries'] == 1
        assert dag.default_args['retry_delay'] == timedelta(minutes=2)
        assert dag.default_args['email_on_failure'] is True
        assert dag.default_args['depends_on_past'] is False
    
    def test_required_tasks_exist(self, dag_bag):
        """Test that all critical tasks exist"""
        dag = dag_bag.get_dag(self.DAG_ID)
        
        required_tasks = [
            'initiate_health_check',
            'validate_kafka_ingestion',
            'detect_data_gaps',
            'check_silver_table_health',
            'calculate_realtime_kpis',
            'update_redis_cache',
            'detect_anomalies',
            'check_revenue_threshold',
            'log_monitoring_summary',
        ]
        
        task_ids = [task.task_id for task in dag.tasks]
        
        for task_id in required_tasks:
            assert task_id in task_ids, f"Task '{task_id}' not found in DAG"
    
    def test_task_dependencies(self, dag_bag):
        """Test critical task dependencies"""
        dag = dag_bag.get_dag(self.DAG_ID)
        
        # Get tasks
        start_monitor = dag.get_task('initiate_health_check')
        validate_kafka = dag.get_task('validate_kafka_ingestion')
        calc_kpis = dag.get_task('calculate_realtime_kpis')
        update_cache = dag.get_task('update_redis_cache')
        
        # Verify dependencies
        assert validate_kafka in start_monitor.downstream_list
        assert update_cache in calc_kpis.downstream_list
    
    def test_no_cycles_in_dag(self, dag_bag):
        """Test that DAG has no cycles"""
        dag = dag_bag.get_dag(self.DAG_ID)
        
        try:
            dag.test_cycle()
        except ValueError as e:
            pytest.fail(f"DAG has a cycle: {e}")
    
    def test_task_count(self, dag_bag):
        """Test that DAG has expected number of tasks"""
        dag = dag_bag.get_dag(self.DAG_ID)
        
        # Update this number if you add/remove tasks
        expected_task_count = 12
        actual_task_count = len(dag.tasks)
        
        assert actual_task_count >= expected_task_count, \
            f"Expected at least {expected_task_count} tasks, found {actual_task_count}"
    
    def test_snowflake_operators_configured(self, dag_bag):
        """Test that Snowflake operators have connection ID"""
        dag = dag_bag.get_dag(self.DAG_ID)
        
        from airflow.providers.snowflake.operators.snowflake import \
            SnowflakeOperator
        
        snowflake_tasks = [task for task in dag.tasks if isinstance(task, SnowflakeOperator)]
        
        for task in snowflake_tasks:
            assert task.snowflake_conn_id == 'snowflake_default'
    
    def test_execution_timeout(self, dag_bag):
        """Test that tasks have execution timeout"""
        dag = dag_bag.get_dag(self.DAG_ID)
        
        # Should be short for real-time monitoring
        assert dag.default_args['execution_timeout'] == timedelta(minutes=10)
    
    def test_schedule_frequency(self, dag_bag):
        """Test that schedule is appropriate for real-time monitoring"""
        dag = dag_bag.get_dag(self.DAG_ID)
        
        # Should run every 15 minutes
        assert dag.schedule_interval == '*/15 * * * *'


if __name__ == '__main__':
    pytest.main([__file__, '-v'])
