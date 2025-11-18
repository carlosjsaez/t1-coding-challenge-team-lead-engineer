"""
Student Data Engineer Challenge - Energy Data Pipeline
Terra One Coding Challenge

Author: Carlos Saez
Date: 2025-11-14
"""

from datetime import datetime, timedelta
from pathlib import Path
import sys
import os
import json
import logging
import pandas as pd
import numpy as np

# Add utils directory to path for importing custom modules BEFORE any utils imports
# Get the parent directory of the dags folder (where utils is located)
# In Docker: /opt/airflow/dags/file.py -> parent is /opt/airflow
airflow_home = Path(__file__).parent.parent
if str(airflow_home) not in sys.path:
    sys.path.insert(0, str(airflow_home))

# Now import Airflow components
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.models.param import Param

# Import custom utils modules
from utils.config import PipelineRuntimeConfig, DataSourceType

# Import business logic from tasks module
from tasks import (
    create_output_directories_logic,
    validate_data_quality_logic,
    clean_and_standardize_data_logic,
    partition_and_store_data_logic,
    calculate_hourly_aggregations_logic,
    simulate_market_clearing_logic,
    renewable_impact_analysis_logic,
    generate_final_summary_logic,
    setup_monitoring_logic
)

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Default DAG arguments
default_args = {
    'owner': 'carlos-saez',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# Initialize DAG with parameters support
dag = DAG(
    'energy_data_pipeline',
    default_args=default_args,
    description='Energy market data processing pipeline for Terra One challenge',
    schedule_interval=None,  # Manual trigger for challenge
    catchup=False,
    tags=['team-lead-challenge', 'energy-data', 'terra-one'],
    # Enable DAG-level parameters (passed via UI or API)
    params={
        # Data source configuration
        'source_type': Param(
            default='csv',
            type='string',
            enum=[e.value for e in DataSourceType],
            description='Type of data source (csv, parquet, api, database, s3)'
        ),
        'source_path': Param(
            default='/opt/airflow/dags/energy_data.csv',
            type='string',
            description='Path to data source (file path, URL, connection string)'
        ),
        
        # Output configuration
        'output_dir': Param(
            default='/opt/airflow/output',
            type='string',
            description='Directory for output files'
        ),
        'processed_data_dir': Param(
            default='/opt/airflow/processed_data',
            type='string',
            description='Directory for processed/partitioned data'
        ),
        
        # Validation thresholds
        'max_missing_percent': Param(
            default=10.0,
            type='number',
            description='Maximum allowed percentage of missing values (0-100)'
        ),
        'price_min_threshold': Param(
            default=-500.0,
            type='number',
            description='Minimum price threshold in €/MWh'
        ),
        'price_max_threshold': Param(
            default=500.0,
            type='number',
            description='Maximum price threshold in €/MWh'
        ),
        'volume_min_threshold': Param(
            default=0.0,
            type='number',
            description='Minimum volume threshold in MWh'
        ),
        'volume_max_threshold': Param(
            default=1000000.0,
            type='number',
            description='Maximum volume threshold in MWh'
        ),
        'outlier_zscore_threshold': Param(
            default=3.0,
            type='number',
            description='Z-score threshold for outlier detection'
        ),
        'max_gap_hours': Param(
            default=2.0,
            type='number',
            description='Maximum allowed gap between timestamps in hours'
        ),
        
        # Renewable scenario configuration
        'scenario_high_renewable_mwh': Param(
            default=2000.0,
            type='number',
            description='Volume shift (MWh) for high renewable energy scenario'
        ),
        'scenario_low_renewable_mwh': Param(
            default=-2000.0,
            type='number',
            description='Volume shift (MWh) for low renewable energy scenario'
        ),
    },
)


def get_runtime_config(**context) -> PipelineRuntimeConfig:
    """
    Get runtime configuration from Airflow context.
    
    Priority:
    1. DAG run conf (triggered via UI/API with params)
    2. Default values (from Pydantic model)
    """
    config = PipelineRuntimeConfig.from_airflow_context(context)
    logger.info(f"Runtime config: source_type={config.source_type}, source_path={config.source_path}")
    return config

def validate_data_quality(**context):
    """
    Airflow Task 1: Data Validation & Quality Check
    
    This is a thin wrapper that handles Airflow-specific concerns (context, XCom)
    and delegates business logic to tasks.validate_data_quality_logic().
    """
    # Get runtime configuration from Airflow context
    config = get_runtime_config(**context)
    
    # Delegate to business logic layer
    report_dict, df = validate_data_quality_logic(config)
    
    # Handle Airflow-specific concerns: save validated data and push to XCom
    validated_data_path = f"{config.output_dir}/validated_data.csv"
    df.to_csv(validated_data_path, index=False)
    
    context['ti'].xcom_push(key='validated_data_path', value=validated_data_path)
    context['ti'].xcom_push(key='validation_report', value=report_dict)
    
    return report_dict

def clean_and_standardize_data(**context):
    """
    Airflow Task 2: Data Cleaning & Standardization
    
    Thin wrapper handling Airflow XCom and context management.
    Delegates business logic to tasks.clean_and_standardize_data_logic().
    """
    # Get runtime configuration from Airflow context
    config = get_runtime_config(**context)
    
    # Get validated data path from previous task via XCom
    validated_data_path = context['ti'].xcom_pull(key='validated_data_path', task_ids='validate_data_quality')
    
    if not validated_data_path:
        raise ValueError("No validated data path found from previous task. Pipeline flow broken.")
    
    # Delegate to business logic layer
    cleaned_path, metadata = clean_and_standardize_data_logic(validated_data_path, config)
    
    # Handle Airflow XCom
    context['ti'].xcom_push(key='cleaned_data_path', value=cleaned_path)
    context['ti'].xcom_push(key='cleaning_metadata', value=metadata)
    
    return f"Data cleaned successfully: {metadata['final_records']} records"

def partition_and_store_data(**context):
    """
    Airflow Task 3: Data Partitioning & Storage
    
    Thin wrapper handling Airflow XCom and context management.
    Delegates business logic to tasks.partition_and_store_data_logic().
    """
    # Get runtime configuration from Airflow context
    config = get_runtime_config(**context)
    
    # Get data from previous task via XCom
    cleaned_data_path = context['ti'].xcom_pull(key='cleaned_data_path', task_ids='clean_and_standardize_data')
    cleaning_metadata = context['ti'].xcom_pull(key='cleaning_metadata', task_ids='clean_and_standardize_data')
    
    # Delegate to business logic layer
    partition_dates, summary = partition_and_store_data_logic(cleaned_data_path, cleaning_metadata, config)
    
    # Handle Airflow XCom
    context['ti'].xcom_push(key='partition_dates', value=partition_dates)
    context['ti'].xcom_push(key='partitioning_summary', value=summary)
    
    return f"Data partitioned into {len(partition_dates)} days"

def calculate_hourly_aggregations(**context):
    """
    Airflow Task 4: Hourly Aggregations
    
    Thin wrapper handling Airflow XCom and context management.
    Delegates business logic to tasks.calculate_hourly_aggregations_logic().
    """
    # Get runtime configuration from Airflow context
    config = get_runtime_config(**context)
    
    # Get partition dates from previous task via XCom
    partition_dates = context['ti'].xcom_pull(key='partition_dates', task_ids='partition_and_store_data')
    
    # Delegate to business logic layer
    hourly_parquet_path = calculate_hourly_aggregations_logic(partition_dates, config)
    
    # Handle Airflow XCom
    context['ti'].xcom_push(key='hourly_aggregations_path', value=hourly_parquet_path)
    
    return f"Hourly aggregations calculated"

def simulate_market_clearing(**context):
    """
    Airflow Task 5: Market Analysis - Market Clearing Simulation
    
    Thin wrapper handling Airflow XCom and context management.
    Delegates business logic to tasks.simulate_market_clearing_logic().
    """
    # Get runtime configuration from Airflow context
    config = get_runtime_config(**context)
    
    # Get partition dates from previous task via XCom
    partition_dates = context['ti'].xcom_pull(key='partition_dates', task_ids='partition_and_store_data')
    
    # Delegate to business logic layer
    equilibrium_path = simulate_market_clearing_logic(partition_dates, config)
    
    # Handle Airflow XCom
    context['ti'].xcom_push(key='equilibrium_results_path', value=equilibrium_path)
    
    return f"Market clearing simulation completed"

def renewable_impact_analysis(**context):
    """
    Airflow Task 6: Renewable Energy Impact Simulation
    
    Thin wrapper handling Airflow XCom and context management.
    Delegates business logic to tasks.renewable_impact_analysis_logic().
    """
    # Get runtime configuration from Airflow context
    config = get_runtime_config(**context)
    
    # Get partition dates from previous task via XCom
    partition_dates = context['ti'].xcom_pull(key='partition_dates', task_ids='partition_and_store_data')
    
    # Delegate to business logic layer
    scenarios_path = renewable_impact_analysis_logic(partition_dates, config)
    
    # Handle Airflow XCom
    context['ti'].xcom_push(key='renewable_scenarios_path', value=scenarios_path)
    
    return f"Renewable impact analysis completed"

def generate_final_summary(**context):
    """
    Airflow Task 7: Output Generation
    
    Thin wrapper handling Airflow XCom and context management.
    Delegates business logic to tasks.generate_final_summary_logic().
    """
    # Get runtime configuration from Airflow context
    config = get_runtime_config(**context)
    
    # Get paths from previous tasks via XCom
    hourly_agg_path = context['ti'].xcom_pull(key='hourly_aggregations_path', task_ids='calculate_hourly_aggregations')
    equilibrium_path = context['ti'].xcom_pull(key='equilibrium_results_path', task_ids='simulate_market_clearing')
    scenarios_path = context['ti'].xcom_pull(key='renewable_scenarios_path', task_ids='renewable_impact_analysis')
    
    # Delegate to business logic layer
    summary_path, stats_report = generate_final_summary_logic(
        hourly_agg_path, 
        equilibrium_path, 
        scenarios_path, 
        config
    )
    
    # Handle Airflow XCom
    context['ti'].xcom_push(key='final_summary_path', value=summary_path)
    context['ti'].xcom_push(key='summary_statistics', value=stats_report)
    
    return f"Final summary created"

def setup_monitoring(**context):
    """
    Airflow Task 8: Pipeline Monitoring
    
    Thin wrapper handling Airflow XCom and context management.
    Delegates business logic to tasks.setup_monitoring_logic().
    """
    # Get runtime configuration from Airflow context
    config = get_runtime_config(**context)
    
    # Gather all metadata from previous tasks via XCom
    validation_report = context['ti'].xcom_pull(key='validation_report', task_ids='validate_data_quality')
    cleaning_metadata = context['ti'].xcom_pull(key='cleaning_metadata', task_ids='clean_and_standardize_data')
    partitioning_summary = context['ti'].xcom_pull(key='partitioning_summary', task_ids='partition_and_store_data')
    summary_statistics = context['ti'].xcom_pull(key='summary_statistics', task_ids='generate_final_summary')
    final_summary_path = context['ti'].xcom_pull(key='final_summary_path', task_ids='generate_final_summary')
    
    # Delegate to business logic layer
    monitoring_results = setup_monitoring_logic(
        validation_report,
        cleaning_metadata,
        partitioning_summary,
        summary_statistics,
        final_summary_path,
        config
    )
    
    return f"Monitoring configured: {monitoring_results['pipeline_status']}"

def create_output_directories(**context):
    """
    Airflow Task 0: Create output directory structure
    
    Thin wrapper handling Airflow context management.
    Delegates business logic to tasks.create_output_directories_logic().
    """
    # Get runtime configuration from Airflow context
    config = get_runtime_config(**context)
    
    # Delegate to business logic layer
    result = create_output_directories_logic(config)
    
    return result

# Create directory structure
create_directories = PythonOperator(
    task_id='create_directories',
    python_callable=create_output_directories,
    dag=dag,
)

# Task 1: Data Quality Validation
validate_quality = PythonOperator(
    task_id='validate_data_quality',
    python_callable=validate_data_quality,
    dag=dag,
)

# Task 2: Data Cleaning
clean_data = PythonOperator(
    task_id='clean_and_standardize_data', 
    python_callable=clean_and_standardize_data,
    dag=dag,
)

# Task 3: Data Partitioning
partition_data = PythonOperator(
    task_id='partition_and_store_data',
    python_callable=partition_and_store_data,
    dag=dag,
)

# Task 4: Hourly Aggregations
hourly_aggs = PythonOperator(
    task_id='calculate_hourly_aggregations',
    python_callable=calculate_hourly_aggregations,
    dag=dag,
)

# Task 5: Market Clearing
market_clearing = PythonOperator(
    task_id='simulate_market_clearing',
    python_callable=simulate_market_clearing,
    dag=dag,
)

# Task 6: Renewable Impact
renewable_analysis = PythonOperator(
    task_id='renewable_impact_analysis',
    python_callable=renewable_impact_analysis,
    dag=dag,
)

# Task 7: Final Summary
final_summary = PythonOperator(
    task_id='generate_final_summary',
    python_callable=generate_final_summary,
    dag=dag,
)

# Task 8: Monitoring Setup
monitoring = PythonOperator(
    task_id='setup_monitoring',
    python_callable=setup_monitoring,
    dag=dag,
)

# Define task dependencies
create_directories >> validate_quality >> clean_data >> partition_data
partition_data >> hourly_aggs >> market_clearing >> renewable_analysis
renewable_analysis >> final_summary
final_summary >> monitoring
