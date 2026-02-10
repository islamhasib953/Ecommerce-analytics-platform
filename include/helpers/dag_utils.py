"""
Shared utility functions for Airflow DAGs
Common operations for data pipeline tasks
"""
import json
from datetime import datetime, timedelta
from typing import Any, Dict, List, Optional


def format_execution_summary(context: Dict[str, Any]) -> str:
    """
    Format execution summary for logging
    
    Args:
        context: Airflow task context
        
    Returns:
        Formatted summary string
    """
    execution_date = context['execution_date']
    task_instance = context['ti']
    dag_run = context['dag_run']
    
    summary = f"""
    {'='*60}
    DAG Execution Summary
    {'='*60}
    DAG ID: {task_instance.dag_id}
    Task ID: {task_instance.task_id}
    Execution Date: {execution_date}
    Run ID: {dag_run.run_id}
    Start Time: {task_instance.start_date}
    Operator: {task_instance.operator}
    {'='*60}
    """
    
    return summary


def calculate_business_metrics(
    total_revenue: float,
    total_orders: int,
    unique_customers: int,
    total_views: int,
    total_cart_adds: int
) -> Dict[str, float]:
    """
    Calculate standard business KPIs
    
    Args:
        total_revenue: Total revenue amount
        total_orders: Number of orders
        unique_customers: Number of unique customers
        total_views: Number of product views
        total_cart_adds: Number of add-to-cart events
        
    Returns:
        Dictionary of calculated metrics
    """
    metrics = {}
    
    # Average Order Value
    metrics['aov'] = round(total_revenue / total_orders, 2) if total_orders > 0 else 0
    
    # Revenue per Customer
    metrics['revenue_per_customer'] = round(
        total_revenue / unique_customers, 2
    ) if unique_customers > 0 else 0
    
    # Conversion Rates
    metrics['conversion_rate'] = round(
        100.0 * total_orders / total_views, 2
    ) if total_views > 0 else 0
    
    metrics['view_to_cart_rate'] = round(
        100.0 * total_cart_adds / total_views, 2
    ) if total_views > 0 else 0
    
    metrics['cart_to_purchase_rate'] = round(
        100.0 * total_orders / total_cart_adds, 2
    ) if total_cart_adds > 0 else 0
    
    # Cart Abandonment
    metrics['cart_abandonment_rate'] = round(
        100.0 * (total_cart_adds - total_orders) / total_cart_adds, 2
    ) if total_cart_adds > 0 else 0
    
    return metrics


def check_threshold_alert(
    metric_name: str,
    current_value: float,
    threshold: float,
    comparison: str = 'less_than'
) -> Dict[str, Any]:
    """
    Check if metric breaches threshold
    
    Args:
        metric_name: Name of the metric
        current_value: Current metric value
        threshold: Threshold value
        comparison: 'less_than' or 'greater_than'
        
    Returns:
        Alert dictionary with status and message
    """
    alert = {
        'metric_name': metric_name,
        'current_value': current_value,
        'threshold': threshold,
        'timestamp': datetime.now().isoformat(),
        'triggered': False,
        'message': ''
    }
    
    if comparison == 'less_than':
        if current_value < threshold:
            alert['triggered'] = True
            alert['message'] = f"🚨 ALERT: {metric_name} = {current_value} < {threshold}"
    elif comparison == 'greater_than':
        if current_value > threshold:
            alert['triggered'] = True
            alert['message'] = f"🚨 ALERT: {metric_name} = {current_value} > {threshold}"
    
    return alert


def build_slack_notification(
    dag_id: str,
    task_id: str,
    status: str,
    metrics: Optional[Dict[str, Any]] = None,
    errors: Optional[List[str]] = None
) -> str:
    """
    Build Slack notification message
    
    Args:
        dag_id: DAG identifier
        task_id: Task identifier
        status: Execution status
        metrics: Optional metrics dictionary
        errors: Optional list of errors
        
    Returns:
        Formatted Slack message
    """
    emoji_map = {
        'success': '✅',
        'failure': '❌',
        'warning': '⚠️',
        'running': '🔄'
    }
    
    emoji = emoji_map.get(status, '📬')
    
    message = f"{emoji} *{dag_id}* - {task_id}\n"
    message += f"Status: *{status.upper()}*\n"
    message += f"Time: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n"
    
    if metrics:
        message += "\n*Metrics:*\n"
        for key, value in metrics.items():
            message += f"  • {key}: {value}\n"
    
    if errors:
        message += "\n*Errors:*\n"
        for error in errors:
            message += f"  • {error}\n"
    
    return message


def parse_dbt_run_results(results_json_path: str) -> Dict[str, Any]:
    """
    Parse dbt run_results.json file
    
    Args:
        results_json_path: Path to run_results.json
        
    Returns:
        Summary dictionary with success/failure counts
    """
    try:
        with open(results_json_path, 'r') as f:
            results = json.load(f)
        
        summary = {
            'success': 0,
            'error': 0,
            'skipped': 0,
            'total': 0,
            'execution_time': 0,
            'models': []
        }
        
        for result in results.get('results', []):
            summary['total'] += 1
            status = result.get('status', 'unknown')
            
            if status == 'success':
                summary['success'] += 1
            elif status == 'error':
                summary['error'] += 1
            elif status == 'skipped':
                summary['skipped'] += 1
            
            summary['models'].append({
                'name': result.get('unique_id', 'unknown'),
                'status': status,
                'execution_time': result.get('execution_time', 0)
            })
            
            summary['execution_time'] += result.get('execution_time', 0)
        
        return summary
        
    except Exception as e:
        print(f"Error parsing dbt results: {e}")
        return {'error': str(e)}


def validate_data_freshness(
    last_update_time: datetime,
    max_age_minutes: int = 60
) -> Dict[str, Any]:
    """
    Validate data freshness
    
    Args:
        last_update_time: Timestamp of last data update
        max_age_minutes: Maximum acceptable age in minutes
        
    Returns:
        Validation result dictionary
    """
    current_time = datetime.now()
    age_minutes = (current_time - last_update_time).total_seconds() / 60
    
    result = {
        'last_update': last_update_time.isoformat(),
        'current_time': current_time.isoformat(),
        'age_minutes': round(age_minutes, 2),
        'max_age_minutes': max_age_minutes,
        'is_fresh': age_minutes <= max_age_minutes,
        'status': 'FRESH' if age_minutes <= max_age_minutes else 'STALE'
    }
    
    if age_minutes > max_age_minutes:
        result['message'] = f"⚠️ Data is {age_minutes:.1f} minutes old (max: {max_age_minutes})"
    else:
        result['message'] = f"✅ Data is fresh ({age_minutes:.1f} minutes old)"
    
    return result
