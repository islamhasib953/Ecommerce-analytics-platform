"""
Pytest configuration for DAG tests
Shared fixtures and configuration
"""
import os
import sys
from pathlib import Path

# Add project root to Python path
project_root = Path(__file__).parent.parent.parent
sys.path.insert(0, str(project_root))

# Set Airflow home for testing
os.environ['AIRFLOW_HOME'] = str(project_root)
os.environ['AIRFLOW__CORE__DAGS_FOLDER'] = str(project_root / 'dags')
os.environ['AIRFLOW__CORE__PLUGINS_FOLDER'] = str(project_root / 'plugins')
os.environ['AIRFLOW__CORE__LOAD_EXAMPLES'] = 'False'


def pytest_configure(config):
    """Configure pytest"""
    # Suppress Airflow warnings during testing
    import warnings
    warnings.filterwarnings('ignore', category=DeprecationWarning)
    warnings.filterwarnings('ignore', category=FutureWarning)
