"""
Tests for DBT Daily Analytics DAG
Validates DAG structure, configuration, and task dependencies
"""
from datetime import datetime, timedelta

import pytest
from airflow.models import DagBag
from airflow.utils.task_group import TaskGroup


@pytest.fixture
def dag_bag():
    """Load DAG bag"""
    return DagBag(dag_folder='dags/', include_examples=False)


class TestDbtDailyAnalyticsDAG:
    """Test suite for ecommerce_dbt_daily_analytics DAG"""
    
    DAG_ID = 'ecommerce_dbt_daily_analytics'
    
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
        assert dag.schedule_interval == '0 2 * * *'  # Daily at 2 AM
        assert dag.catchup is False
        assert dag.max_active_runs == 1
        
    def test_dag_tags(self, dag_bag):
        """Test DAG has proper tags"""
        dag = dag_bag.get_dag(self.DAG_ID)
        expected_tags = ['dbt', 'analytics', 'daily', 'business-intelligence']
        
        assert all(tag in dag.tags for tag in expected_tags)
    
    def test_default_args(self, dag_bag):
        """Test default arguments are properly configured"""
        dag = dag_bag.get_dag(self.DAG_ID)
        
        assert dag.default_args['owner'] == 'data_team'
        assert dag.default_args['retries'] == 2
        assert dag.default_args['retry_delay'] == timedelta(minutes=3)
        assert dag.default_args['email_on_failure'] is True
        assert dag.default_args['depends_on_past'] is False
    
    def test_required_tasks_exist(self, dag_bag):
        """Test that all critical tasks exist"""
        dag = dag_bag.get_dag(self.DAG_ID)
        
        required_tasks = [
            'log_pipeline_start',
            'verify_snowflake_connection',
            'dbt_debug',
            'dbt_deps',
            'dbt_seed',
            'dbt_run_staging_models',
            'dbt_run_marts_models',
            'dbt_test',
            'generate_dbt_docs',
            'log_pipeline_complete',
            'send_completion_notification',
        ]
        
        task_ids = [task.task_id for task in dag.tasks]
        
        for task_id in required_tasks:
            assert task_id in task_ids, f"Task '{task_id}' not found in DAG"
    
    def test_task_dependencies(self, dag_bag):
        """Test critical task dependencies"""
        dag = dag_bag.get_dag(self.DAG_ID)
        
        # Get tasks
        start_log = dag.get_task('log_pipeline_start')
        verify_sf = dag.get_task('verify_snowflake_connection')
        dbt_run_staging = dag.get_task('dbt_run_staging_models')
        dbt_run_marts = dag.get_task('dbt_run_marts_models')
        dbt_test = dag.get_task('dbt_test')
        complete_log = dag.get_task('log_pipeline_complete')
        
        # Verify dependencies
        assert verify_sf in start_log.downstream_list
        assert dbt_run_marts in dbt_run_staging.downstream_list
        assert dbt_test in dbt_run_marts.downstream_list
        assert complete_log in dbt_test.downstream_list
    
    def test_no_cycles_in_dag(self, dag_bag):
        """Test that DAG has no cycles"""
        dag = dag_bag.get_dag(self.DAG_ID)
        
        # This should not raise ValueError
        try:
            dag.test_cycle()
        except ValueError as e:
            pytest.fail(f"DAG has a cycle: {e}")
    
    def test_task_count(self, dag_bag):
        """Test that DAG has expected number of tasks"""
        dag = dag_bag.get_dag(self.DAG_ID)
        
        # Update this number if you add/remove tasks
        expected_task_count = 15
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
        
        assert dag.default_args['execution_timeout'] == timedelta(minutes=45)


if __name__ == '__main__':
    pytest.main([__file__, '-v'])
