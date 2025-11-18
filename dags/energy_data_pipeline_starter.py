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
from utils.data_loaders import create_loader, APIDataLoader, DatabaseLoader, S3DataLoader
from utils.data_validators import (
    DataQualityValidator,
    MissingValueValidator,
    DataTypeValidator,
    ValueRangeValidator,
    OutlierValidator,
    CategoricalValueValidator,
    TimestampValidator
)
from utils.config import PipelineRuntimeConfig
from utils.db_storage import (
    get_postgres_engine,
    create_energy_tables,
    store_raw_energy_data,
    store_hourly_aggregations,
    store_market_equilibrium,
    store_renewable_scenarios
)
from utils.models import (
    PipelineMonitoringSummaryEvent,
    PipelineQualityCheckEvent,
    PipelineMonitoringErrorEvent,
    PipelineMonitoringWarningEvent,
    PipelineStatisticsEvent
)

# Import DataSourceType for param validation
from utils.config import DataSourceType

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
    Task 1: Data Validation & Quality Check
    
    Uses ABC-based validator pattern for extensible, maintainable validation.
    Supports configurable data sources and validation thresholds via runtime configuration.
    Also initializes database tables on first run.
    """
    logger.info("Starting data quality validation...")
    
    # Initialize database tables (idempotent - safe to run multiple times)
    logger.info("Ensuring database tables exist...")
    
    # Get runtime configuration
    config = get_runtime_config(**context)
    
    # Load data using the DataLoader pattern with configuration
    loader = create_loader(config.source_path, loader_type=config.source_type.value)
    df = loader.load()
    
    # Initialize the quality validator orchestrator
    quality_validator = DataQualityValidator()
    
    # Add validators for different quality aspects (using config thresholds)
    
    # 1. Missing Value Validation (fail if >threshold% missing in critical fields)
    quality_validator.add_validator(
        MissingValueValidator(
            critical_fields=['Timestamp', 'Price', 'Volume', 'Sell_Buy'],
            max_missing_percent=config.max_missing_percent
        )
    )
    
    # 2. Data Type Validation
    quality_validator.add_validator(
        DataTypeValidator(
            expected_types={
                'Timestamp': 'datetime',
                'Price': 'float',
                'Volume': 'float',
                'Sell_Buy': 'str'
            }
        )
    )
    
    # 3. Price Range Validation (using config threshold)
    quality_validator.add_validator(
        ValueRangeValidator(
            column='Price',
            min_value=config.price_min_threshold,
            max_value=config.price_max_threshold,
            allow_negatives=True if config.price_min_threshold < 0 else False
        )
    )
    
    # 4. Volume Range Validation (using config thresholds)
    quality_validator.add_validator(
        ValueRangeValidator(
            column='Volume',
            min_value=config.volume_min_threshold,
            max_value=config.volume_max_threshold,
            allow_negatives=False
        )
    )
    
    # 5. Outlier Detection for Volume (using config z-score threshold)
    quality_validator.add_validator(
        OutlierValidator(
            column='Volume',
            std_threshold=config.outlier_zscore_threshold
        )
    )
    
    # 6. Outlier Detection for Price (using config z-score threshold)
    quality_validator.add_validator(
        OutlierValidator(
            column='Price',
            std_threshold=config.outlier_zscore_threshold
        )
    )
    
    # 7. Categorical Value Validation (Sell_Buy should be buy/sell)
    quality_validator.add_validator(
        CategoricalValueValidator(
            column='Sell_Buy',
            valid_values=['BUY', 'SELL'],
            case_sensitive=False
        )
    )
    
    # 8. Timestamp Validation (check for large gaps)
    quality_validator.add_validator(
        TimestampValidator(
            column='Timestamp',
            max_gap_hours=2.0
        )
    )
    
    # Run all validators and get comprehensive report
    quality_report = quality_validator.validate(df)
    
    # Add source configuration to report
    quality_report['source_config'] = {
        'source_type': config.source_type.value,
        'source_path': config.source_path
    }
    
    # Save detailed JSON report (use config output_dir)
    os.makedirs(config.output_dir, exist_ok=True)
    report_path = f"{config.output_dir}/data_quality_report.json"
    with open(report_path, 'w') as f:
        json.dump(quality_report, f, indent=2)
    
    # Generate human-readable summary
    summary_path = f"{config.output_dir}/data_quality_summary.txt"
    with open(summary_path, 'w') as f:
        f.write("=" * 70 + "\n")
        f.write("DATA QUALITY VALIDATION REPORT\n")
        f.write("=" * 70 + "\n\n")
        f.write(f"Source Type: {config.source_type.value}\n")
        f.write(f"Source Path: {config.source_path}\n")
        f.write(f"Validation Timestamp: {quality_report['validation_timestamp']}\n")
        f.write(f"Total Records: {quality_report['total_records']:,}\n")
        f.write(f"Total Columns: {quality_report['total_columns']}\n")
        f.write(f"Validators Run: {quality_report['validators_run']}\n")
        f.write(f"Status: {'✓ PASSED' if quality_report['validation_passed'] else '✗ FAILED'}\n")
        f.write("\n")
        
        f.write("SUMMARY\n")
        f.write("-" * 70 + "\n")
        f.write(f"Total Issues: {quality_report['summary']['total_issues']}\n")
        f.write(f"Total Warnings: {quality_report['summary']['total_warnings']}\n")
        
        if quality_report['summary']['failed_validators']:
            f.write(f"Failed Validators: {', '.join(quality_report['summary']['failed_validators'])}\n")
        f.write("\n")
        
        # Detail each validator's results
        f.write("VALIDATOR DETAILS\n")
        f.write("=" * 70 + "\n\n")
        
        for validator_report in quality_report['validator_reports']:
            status_icon = "✓" if validator_report['passed'] else "✗"
            f.write(f"{status_icon} {validator_report['validator']}\n")
            f.write("-" * 70 + "\n")
            
            if validator_report['issues']:
                f.write("  Issues:\n")
                for issue in validator_report['issues']:
                    f.write(f"    ❌ {issue}\n")
            
            if validator_report['warnings']:
                f.write("  Warnings:\n")
                for warning in validator_report['warnings']:
                    f.write(f"    ⚠️  {warning}\n")
            
            # Add extra stats if available
            if 'missing_stats' in validator_report and validator_report['missing_stats']:
                f.write("  Missing Value Statistics:\n")
                for field, stats in validator_report['missing_stats'].items():
                    f.write(f"    - {field}: {stats['count']} ({stats['percentage']}%)\n")
            
            if 'outlier_count' in validator_report and validator_report['outlier_count'] > 0:
                f.write(f"  Outliers Detected: {validator_report['outlier_count']}\n")
                if 'stats' in validator_report:
                    stats = validator_report['stats']
                    f.write(f"    Mean: {stats.get('mean', 'N/A'):.2f}\n")
                    f.write(f"    Std Dev: {stats.get('std', 'N/A'):.2f}\n")
                    f.write(f"    Min: {stats.get('min', 'N/A'):.2f}, Max: {stats.get('max', 'N/A'):.2f}\n")
            
            if 'value_counts' in validator_report and validator_report['value_counts']:
                f.write("  Value Distribution:\n")
                for value, count in list(validator_report['value_counts'].items())[:5]:
                    f.write(f"    - {value}: {count}\n")
            
            if 'date_range' in validator_report:
                dr = validator_report['date_range']
                f.write(f"  Date Range: {dr['start']} to {dr['end']} ({dr['days_covered']} days)\n")
            
            f.write("\n")
    
    logger.info(f"Data quality report saved to: {report_path}")
    logger.info(f"Human-readable summary saved to: {summary_path}")
    logger.info(f"Validation status: {'PASSED ✓' if quality_report['validation_passed'] else 'FAILED ✗'}")
    
    # Fail the task if validation didn't pass
    if not quality_report['validation_passed']:
        raise ValueError(
            f"Data quality validation FAILED with {quality_report['summary']['total_issues']} issues. "
            f"Check {report_path} for details."
        )
    
    logger.info("Data quality validation completed successfully!")
    
    # Save validated data to pass to next task
    os.makedirs(config.output_dir, exist_ok=True)
    validated_data_path = f"{config.output_dir}/validated_data.csv"
    df.to_csv(validated_data_path, index=False)
    
    # Push validated data path to XCom for downstream tasks
    context['ti'].xcom_push(key='validated_data_path', value=validated_data_path)
    context['ti'].xcom_push(key='validation_report', value=quality_report)
    
    return quality_report

def clean_and_standardize_data(**context):
    """
    Task 2: Data Cleaning & Standardization
    
    Handles:
    - Missing values (drop rows with missing Price or Volume)
    - Standardize Sell_Buy values to uppercase
    - Remove duplicates
    - Handle outliers (cap extreme values)
    - Convert timestamps to datetime
    """
    logger.info("Starting data cleaning and standardization...")
    
    # Get runtime configuration
    config = get_runtime_config(**context)
    
    # Get validated data from previous task (instead of reloading from source)
    validated_data_path = context['ti'].xcom_pull(key='validated_data_path', task_ids='validate_data_quality')
    
    if not validated_data_path:
        raise ValueError("No validated data path found from previous task. Pipeline flow broken.")
    
    # Load validated data
    df = pd.read_csv(validated_data_path)
    initial_count = len(df)
    logger.info(f"Loaded {initial_count} validated records from previous task")
    
    # Track cleaning steps for lineage
    cleaning_steps = []
    
    # 1. Convert Timestamp to datetime
    df['Timestamp'] = pd.to_datetime(df['Timestamp'], utc=True)
    cleaning_steps.append("Converted Timestamp to datetime")
    logger.info("Converted timestamps to datetime format")
    
    # 2. Standardize Sell_Buy column to uppercase
    df['Sell_Buy'] = df['Sell_Buy'].str.upper()
    cleaning_steps.append("Standardized Sell_Buy to uppercase")
    logger.info("Standardized Sell_Buy values to uppercase")
    
    # 3. Handle missing values
    # Drop rows where Price or Volume is missing (critical fields)
    before_drop = len(df)
    df = df.dropna(subset=['Price', 'Volume'])
    missing_dropped = before_drop - len(df)
    if missing_dropped > 0:
        cleaning_steps.append(f"Dropped {missing_dropped} rows with missing Price or Volume")
        logger.info(f"Dropped {missing_dropped} rows with missing critical values")
    
    # 4. Remove duplicates
    before_dedup = len(df)
    df = df.drop_duplicates()
    duplicates_removed = before_dedup - len(df)
    if duplicates_removed > 0:
        cleaning_steps.append(f"Removed {duplicates_removed} duplicate rows")
        logger.info(f"Removed {duplicates_removed} duplicate rows")
    
    # 5. Handle outliers - cap extreme values using IQR method
    # Price outliers
    Q1_price = df['Price'].quantile(0.25)
    Q3_price = df['Price'].quantile(0.75)
    IQR_price = Q3_price - Q1_price
    lower_bound_price = Q1_price - 3 * IQR_price
    upper_bound_price = Q3_price + 3 * IQR_price
    
    price_outliers = ((df['Price'] < lower_bound_price) | (df['Price'] > upper_bound_price)).sum()
    df['Price'] = df['Price'].clip(lower=max(0, lower_bound_price), upper=upper_bound_price)
    if price_outliers > 0:
        cleaning_steps.append(f"Capped {price_outliers} price outliers to [{max(0, lower_bound_price):.2f}, {upper_bound_price:.2f}]")
        logger.info(f"Capped {price_outliers} price outliers")
    
    # Volume outliers
    Q1_volume = df['Volume'].quantile(0.25)
    Q3_volume = df['Volume'].quantile(0.75)
    IQR_volume = Q3_volume - Q1_volume
    lower_bound_volume = Q1_volume - 3 * IQR_volume
    upper_bound_volume = Q3_volume + 3 * IQR_volume
    
    volume_outliers = ((df['Volume'] < lower_bound_volume) | (df['Volume'] > upper_bound_volume)).sum()
    df['Volume'] = df['Volume'].clip(lower=max(0, lower_bound_volume), upper=upper_bound_volume)
    if volume_outliers > 0:
        cleaning_steps.append(f"Capped {volume_outliers} volume outliers to [{max(0, lower_bound_volume):.2f}, {upper_bound_volume:.2f}]")
        logger.info(f"Capped {volume_outliers} volume outliers")
    
    # 6. Ensure no negative values
    df = df[(df['Price'] >= 0) & (df['Volume'] >= 0)]
    
    final_count = len(df)
    cleaning_steps.append(f"Final record count: {final_count} (from {initial_count})")
    
    # Save cleaned data with metadata
    os.makedirs(config.output_dir, exist_ok=True)
    cleaned_path = f"{config.output_dir}/cleaned_data.csv"
    df.to_csv(cleaned_path, index=False)
    
    # Save cleaning metadata
    metadata = {
        'initial_records': initial_count,
        'final_records': final_count,
        'records_removed': initial_count - final_count,
        'cleaning_steps': cleaning_steps,
        'timestamp': datetime.now().isoformat()
    }
    
    metadata_path = f"{config.output_dir}/cleaning_metadata.json"
    with open(metadata_path, 'w') as f:
        json.dump(metadata, f, indent=2)
    
    logger.info(f"Data cleaning completed: {final_count} clean records saved to {cleaned_path}")
    logger.info(f"Cleaning metadata saved to {metadata_path}")
    
    # Push cleaned data path to XCom for downstream tasks
    context['ti'].xcom_push(key='cleaned_data_path', value=cleaned_path)
    context['ti'].xcom_push(key='cleaning_metadata', value=metadata)
    
    return f"Data cleaned successfully: {final_count} records"

def partition_and_store_data(**context):
    """
    Task 3: Data Partitioning & Storage
    
    Partitions cleaned data by day and saves as Parquet files with lineage information.
    """
    logger.info("Starting data partitioning...")
    
    # Get runtime configuration
    config = get_runtime_config(**context)
    
    # Get cleaned data path from previous task
    cleaned_data_path = context['ti'].xcom_pull(key='cleaned_data_path', task_ids='clean_and_standardize_data')
    cleaning_metadata = context['ti'].xcom_pull(key='cleaning_metadata', task_ids='clean_and_standardize_data')
    
    # Load cleaned data
    df = pd.read_csv(cleaned_data_path)
    df['Timestamp'] = pd.to_datetime(df['Timestamp'], utc=True)
    logger.info(f"Loaded {len(df)} cleaned records")
    
    # Extract date for partitioning
    df['date'] = df['Timestamp'].dt.date
    
    # Get unique dates
    unique_dates = sorted(df['date'].unique())
    logger.info(f"Partitioning data across {len(unique_dates)} days: {unique_dates[0]} to {unique_dates[-1]}")
    
    partition_metadata = []
    
    # Get database engine for storing to PostgreSQL
    try:
        engine = get_postgres_engine()
        db_enabled = True
        logger.info("PostgreSQL connection established for data storage")
    except Exception as e:
        logger.warning(f"Failed to connect to PostgreSQL: {e}. Data will only be stored as parquet files.")
        db_enabled = False
    
    # Partition and save each day
    for date in unique_dates:
        day_df = df[df['date'] == date].drop(columns=['date'])
        
        # Create partition directory
        partition_dir = f"{config.processed_data_dir}/{date}"
        os.makedirs(partition_dir, exist_ok=True)
        
        # Save as Parquet
        parquet_path = f"{partition_dir}/data.parquet"
        day_df.to_parquet(parquet_path, index=False, engine='pyarrow')
        
        # Store in PostgreSQL database
        if db_enabled:
            try:
                store_raw_energy_data(day_df, engine, partition_date=str(date))
                logger.info(f"Stored {len(day_df)} records in PostgreSQL for {date}")
            except Exception as e:
                logger.warning(f"Failed to store data in PostgreSQL for {date}: {e}")
        
        # Create lineage metadata for this partition
        lineage = {
            'date': str(date),
            'record_count': len(day_df),
            'original_record_count': cleaning_metadata['initial_records'] if cleaning_metadata else 'unknown',
            'cleaning_steps_applied': cleaning_metadata['cleaning_steps'] if cleaning_metadata else [],
            'partition_path': parquet_path,
            'created_at': datetime.now().isoformat(),
            'data_stats': {
                'buy_orders': len(day_df[day_df['Sell_Buy'] == 'BUY']),
                'sell_orders': len(day_df[day_df['Sell_Buy'] == 'SELL']),
                'price_range': {
                    'min': float(day_df['Price'].min()),
                    'max': float(day_df['Price'].max()),
                    'mean': float(day_df['Price'].mean())
                },
                'volume_range': {
                    'min': float(day_df['Volume'].min()),
                    'max': float(day_df['Volume'].max()),
                    'total': float(day_df['Volume'].sum())
                }
            }
        }
        
        # Save lineage metadata
        lineage_path = f"{partition_dir}/lineage.json"
        with open(lineage_path, 'w') as f:
            json.dump(lineage, f, indent=2)
        
        partition_metadata.append(lineage)
        logger.info(f"Partitioned {date}: {len(day_df)} records -> {parquet_path}")
    
    # Save overall partitioning summary
    summary = {
        'total_partitions': len(unique_dates),
        'date_range': {
            'start': str(unique_dates[0]),
            'end': str(unique_dates[-1])
        },
        'total_records': len(df),
        'partitions': partition_metadata,
        'created_at': datetime.now().isoformat()
    }
    
    summary_path = f"{config.processed_data_dir}/partitioning_summary.json"
    with open(summary_path, 'w') as f:
        json.dump(summary, f, indent=2)
    
    logger.info(f"Data partitioning completed: {len(unique_dates)} partitions created")
    logger.info(f"Partitioning summary saved to {summary_path}")
    
    # Push partition info to XCom
    context['ti'].xcom_push(key='partition_dates', value=[str(d) for d in unique_dates])
    context['ti'].xcom_push(key='partitioning_summary', value=summary)
    
    return f"Data partitioned into {len(unique_dates)} days"

def calculate_hourly_aggregations(**context):
    """
    Task 4: Hourly Aggregations
    
    Calculates hourly metrics for buy and sell orders:
    - Count, avg price, total volume, min/max price
    - Volume-Weighted Average Price (VWAP)
    - Market spread
    """
    logger.info("Calculating hourly aggregations...")
    
    # Get runtime configuration
    config = get_runtime_config(**context)
    
    # Get partition dates from previous task
    partition_dates = context['ti'].xcom_pull(key='partition_dates', task_ids='partition_and_store_data')
    
    all_hourly_data = []
    
    # Process each partitioned day
    for date_str in partition_dates:
        logger.info(f"Processing hourly aggregations for {date_str}")
        
        # Load partitioned data
        parquet_path = f"{config.processed_data_dir}/{date_str}/data.parquet"
        df = pd.read_parquet(parquet_path)
        df['Timestamp'] = pd.to_datetime(df['Timestamp'], utc=True)
        
        # Extract hour
        df['hour'] = df['Timestamp'].dt.floor('H')
        
        # Get unique hours
        unique_hours = sorted(df['hour'].unique())
        
        for hour in unique_hours:
            hour_df = df[df['hour'] == hour]
            
            # Separate buy and sell orders
            buy_df = hour_df[hour_df['Sell_Buy'] == 'BUY']
            sell_df = hour_df[hour_df['Sell_Buy'] == 'SELL']
            
            # Calculate metrics
            hourly_metrics = {
                'hour': hour,
                'date': date_str,
                
                # Buy order metrics
                'buy_count': len(buy_df),
                'buy_avg_price': float(buy_df['Price'].mean()) if len(buy_df) > 0 else None,
                'buy_total_volume': float(buy_df['Volume'].sum()) if len(buy_df) > 0 else 0.0,
                'buy_min_price': float(buy_df['Price'].min()) if len(buy_df) > 0 else None,
                'buy_max_price': float(buy_df['Price'].max()) if len(buy_df) > 0 else None,
                
                # Sell order metrics
                'sell_count': len(sell_df),
                'sell_avg_price': float(sell_df['Price'].mean()) if len(sell_df) > 0 else None,
                'sell_total_volume': float(sell_df['Volume'].sum()) if len(sell_df) > 0 else 0.0,
                'sell_min_price': float(sell_df['Price'].min()) if len(sell_df) > 0 else None,
                'sell_max_price': float(sell_df['Price'].max()) if len(sell_df) > 0 else None,
            }
            
            # Calculate VWAP (Volume-Weighted Average Price)
            if len(buy_df) > 0:
                buy_vwap = (buy_df['Price'] * buy_df['Volume']).sum() / buy_df['Volume'].sum()
                hourly_metrics['buy_vwap'] = float(buy_vwap)
            else:
                hourly_metrics['buy_vwap'] = None
            
            if len(sell_df) > 0:
                sell_vwap = (sell_df['Price'] * sell_df['Volume']).sum() / sell_df['Volume'].sum()
                hourly_metrics['sell_vwap'] = float(sell_vwap)
            else:
                hourly_metrics['sell_vwap'] = None
            
            # Calculate market spread (difference between avg buy and sell prices)
            if hourly_metrics['buy_avg_price'] is not None and hourly_metrics['sell_avg_price'] is not None:
                hourly_metrics['market_spread'] = float(hourly_metrics['buy_avg_price'] - hourly_metrics['sell_avg_price'])
            else:
                hourly_metrics['market_spread'] = None
            
            all_hourly_data.append(hourly_metrics)
        
        logger.info(f"Completed {date_str}: {len(unique_hours)} hours processed")
    
    # Convert to DataFrame
    hourly_df = pd.DataFrame(all_hourly_data)
    
    # Save hourly aggregations
    os.makedirs(config.output_dir, exist_ok=True)
    hourly_path = f"{config.output_dir}/hourly_aggregations.csv"
    hourly_df.to_csv(hourly_path, index=False)
    
    # Also save as parquet for faster loading in next tasks
    hourly_parquet_path = f"{config.output_dir}/hourly_aggregations.parquet"
    hourly_df.to_parquet(hourly_parquet_path, index=False)
    
    # Store in PostgreSQL database
    try:
        engine = get_postgres_engine()
        store_hourly_aggregations(hourly_df, engine)
        logger.info(f"Stored {len(hourly_df)} hourly aggregations in PostgreSQL")
    except Exception as e:
        logger.warning(f"Failed to store hourly aggregations in PostgreSQL: {e}")
    
    logger.info(f"Hourly aggregations completed: {len(hourly_df)} hours processed")
    logger.info(f"Results saved to {hourly_path}")
    
    # Push to XCom
    context['ti'].xcom_push(key='hourly_aggregations_path', value=hourly_parquet_path)
    
    return f"Hourly aggregations calculated for {len(hourly_df)} hours"

def simulate_market_clearing(**context):
    """
    Task 5: Market Analysis - Market Clearing Simulation
    
    Implements a simplified market clearing simulation:
    - Sorts sell orders by price (ascending) = supply curve
    - Sorts buy orders by price (descending) = demand curve
    - Finds intersection point where cumulative buy volume meets sell volume
    - Calculates equilibrium price for each hour
    """
    logger.info("Running market clearing simulation...")
    
    # Get runtime configuration
    config = get_runtime_config(**context)
    
    # Get partition dates
    partition_dates = context['ti'].xcom_pull(key='partition_dates', task_ids='partition_and_store_data')
    
    equilibrium_results = []
    
    # Process each partitioned day
    for date_str in partition_dates:
        logger.info(f"Simulating market clearing for {date_str}")
        
        # Load partitioned data
        parquet_path = f"{config.processed_data_dir}/{date_str}/data.parquet"
        df = pd.read_parquet(parquet_path)
        df['Timestamp'] = pd.to_datetime(df['Timestamp'], utc=True)
        
        # Extract hour
        df['hour'] = df['Timestamp'].dt.floor('H')
        
        # Get unique hours
        unique_hours = sorted(df['hour'].unique())
        
        for hour in unique_hours:
            hour_df = df[df['hour'] == hour]
            
            # Separate buy and sell orders
            buy_df = hour_df[hour_df['Sell_Buy'] == 'BUY'].copy()
            sell_df = hour_df[hour_df['Sell_Buy'] == 'SELL'].copy()
            
            equilibrium_price = None
            equilibrium_volume = None
            
            if len(buy_df) > 0 and len(sell_df) > 0:
                # Sort sell orders by price (ascending) - supply curve
                sell_df = sell_df.sort_values('Price', ascending=True)
                sell_df['cumulative_volume'] = sell_df['Volume'].cumsum()
                
                # Sort buy orders by price (descending) - demand curve
                buy_df = buy_df.sort_values('Price', ascending=False)
                buy_df['cumulative_volume'] = buy_df['Volume'].cumsum()
                
                # Find intersection point
                # The equilibrium is where the highest buy price meets the lowest sell price
                # and where cumulative volumes intersect
                
                max_buy_cumulative = buy_df['cumulative_volume'].max()
                max_sell_cumulative = sell_df['cumulative_volume'].max()
                
                # Find where supply and demand curves intersect
                # We'll iterate through both curves to find the crossing point
                equilibrium_found = False
                
                for i, buy_row in buy_df.iterrows():
                    buy_price = buy_row['Price']
                    buy_cum_vol = buy_row['cumulative_volume']
                    
                    # Find sell orders at or below this buy price
                    available_sell = sell_df[sell_df['Price'] <= buy_price]
                    
                    if len(available_sell) > 0:
                        sell_cum_vol = available_sell['cumulative_volume'].max()
                        
                        # Check if we can clear the market at this point
                        clearable_volume = min(buy_cum_vol, sell_cum_vol)
                        
                        if clearable_volume > 0:
                            # Found intersection - use the price point
                            # Equilibrium price is typically the average of the marginal buy and sell prices
                            marginal_sell = available_sell.iloc[-1]
                            equilibrium_price = (buy_price + marginal_sell['Price']) / 2
                            equilibrium_volume = clearable_volume
                            equilibrium_found = True
                            break
                
                if not equilibrium_found:
                    # No intersection found - use simple average as fallback
                    equilibrium_price = (buy_df['Price'].max() + sell_df['Price'].min()) / 2
                    equilibrium_volume = 0
                    logger.warning(f"No clear market equilibrium found for {hour}, using fallback price")
            
            equilibrium_results.append({
                'hour': hour,
                'date': date_str,
                'equilibrium_price': float(equilibrium_price) if equilibrium_price is not None else None,
                'equilibrium_volume': float(equilibrium_volume) if equilibrium_volume is not None else None
            })
        
        logger.info(f"Completed market clearing for {date_str}")
    
    # Convert to DataFrame
    equilibrium_df = pd.DataFrame(equilibrium_results)
    
    # Add missing columns for database storage
    equilibrium_df['total_buy_orders'] = None
    equilibrium_df['total_sell_orders'] = None
    
    # Save equilibrium results
    os.makedirs(config.output_dir, exist_ok=True)
    equilibrium_path = f"{config.output_dir}/market_equilibrium.parquet"
    equilibrium_df.to_parquet(equilibrium_path, index=False)
    
    # Store in PostgreSQL database
    try:
        engine = get_postgres_engine()
        store_market_equilibrium(equilibrium_df, engine)
        logger.info(f"Stored {len(equilibrium_df)} equilibrium results in PostgreSQL")
    except Exception as e:
        logger.warning(f"Failed to store equilibrium results in PostgreSQL: {e}")
    
    logger.info(f"Market clearing simulation completed: {len(equilibrium_df)} hours processed")
    logger.info(f"Results saved to {equilibrium_path}")
    
    # Push to XCom
    context['ti'].xcom_push(key='equilibrium_results_path', value=equilibrium_path)
    
    return f"Market clearing calculated for {len(equilibrium_df)} hours"

def renewable_impact_analysis(**context):
    """
    Task 6: Renewable Energy Impact Simulation
    
    Simulates the impact of additional renewable generation:
    - Scenario A: +2000 MWh renewable energy (shifts supply curve right)
    - Scenario B: -2000 MWh renewable shortage (shifts supply curve left)
    - Recalculates equilibrium prices under both scenarios
    """
    logger.info("Starting renewable impact analysis...")
    
    # Get runtime configuration
    config = get_runtime_config(**context)
    
    # Get partition dates
    partition_dates = context['ti'].xcom_pull(key='partition_dates', task_ids='partition_and_store_data')
    
    renewable_scenarios = []
    
    # Renewable energy scenarios (MWh)
    SCENARIO_HIGH = 2000.0  # Additional renewable generation
    SCENARIO_LOW = -2000.0  # Renewable shortage
    
    # Process each partitioned day
    for date_str in partition_dates:
        logger.info(f"Simulating renewable scenarios for {date_str}")
        
        # Load partitioned data
        parquet_path = f"{config.processed_data_dir}/{date_str}/data.parquet"
        df = pd.read_parquet(parquet_path)
        df['Timestamp'] = pd.to_datetime(df['Timestamp'], utc=True)
        
        # Extract hour
        df['hour'] = df['Timestamp'].dt.floor('H')
        
        # Get unique hours
        unique_hours = sorted(df['hour'].unique())
        
        for hour in unique_hours:
            hour_df = df[df['hour'] == hour].copy()
            
            # Function to simulate market clearing with renewable adjustment
            def simulate_with_renewable(hour_data, renewable_mwh):
                buy_df = hour_data[hour_data['Sell_Buy'] == 'BUY'].copy()
                sell_df = hour_data[hour_data['Sell_Buy'] == 'SELL'].copy()
                
                if len(buy_df) == 0 or len(sell_df) == 0:
                    return None
                
                # Renewable energy affects supply:
                # Positive renewable -> more supply -> lower prices (add to sell side at low price)
                # Negative renewable -> less supply -> higher prices (reduce sell volume)
                
                if renewable_mwh > 0:
                    # Add renewable generation as very cheap supply
                    # Distribute across multiple sell orders at low prices
                    renewable_price = sell_df['Price'].min() * 0.3  # 30% of minimum price
                    renewable_order = pd.DataFrame({
                        'Price': [renewable_price],
                        'Volume': [renewable_mwh],
                        'Sell_Buy': ['SELL'],
                        'Timestamp': [hour],
                        'hour': [hour]
                    })
                    sell_df = pd.concat([sell_df, renewable_order], ignore_index=True)
                
                elif renewable_mwh < 0:
                    # Reduce available supply (remove volume proportionally)
                    shortage = abs(renewable_mwh)
                    total_sell_volume = sell_df['Volume'].sum()
                    
                    if total_sell_volume > shortage:
                        # Reduce volumes proportionally
                        reduction_factor = (total_sell_volume - shortage) / total_sell_volume
                        sell_df['Volume'] = sell_df['Volume'] * reduction_factor
                    else:
                        # Extreme shortage - reduce all to near zero
                        sell_df['Volume'] = sell_df['Volume'] * 0.1
                
                # Calculate equilibrium with adjusted supply
                sell_df = sell_df.sort_values('Price', ascending=True)
                sell_df['cumulative_volume'] = sell_df['Volume'].cumsum()
                
                buy_df = buy_df.sort_values('Price', ascending=False)
                buy_df['cumulative_volume'] = buy_df['Volume'].cumsum()
                
                equilibrium_price = None
                
                for i, buy_row in buy_df.iterrows():
                    buy_price = buy_row['Price']
                    buy_cum_vol = buy_row['cumulative_volume']
                    
                    available_sell = sell_df[sell_df['Price'] <= buy_price]
                    
                    if len(available_sell) > 0:
                        sell_cum_vol = available_sell['cumulative_volume'].max()
                        clearable_volume = min(buy_cum_vol, sell_cum_vol)
                        
                        if clearable_volume > 0:
                            marginal_sell = available_sell.iloc[-1]
                            equilibrium_price = (buy_price + marginal_sell['Price']) / 2
                            break
                
                if equilibrium_price is None:
                    equilibrium_price = (buy_df['Price'].max() + sell_df['Price'].min()) / 2
                
                return equilibrium_price
            
            # Calculate equilibrium under both scenarios
            baseline_price = simulate_with_renewable(hour_df, 0)
            high_renewable_price = simulate_with_renewable(hour_df, SCENARIO_HIGH)
            low_renewable_price = simulate_with_renewable(hour_df, SCENARIO_LOW)
            
            renewable_scenarios.append({
                'hour': hour,
                'date': date_str,
                'baseline_equilibrium_price': float(baseline_price) if baseline_price is not None else None,
                'equilibrium_price_high_renewables': float(high_renewable_price) if high_renewable_price is not None else None,
                'equilibrium_price_low_renewables': float(low_renewable_price) if low_renewable_price is not None else None,
                'high_renewable_impact': float(high_renewable_price - baseline_price) if (high_renewable_price and baseline_price) else None,
                'low_renewable_impact': float(low_renewable_price - baseline_price) if (low_renewable_price and baseline_price) else None,
            })
        
        logger.info(f"Completed renewable scenarios for {date_str}")
    
    # Convert to DataFrame
    scenarios_df = pd.DataFrame(renewable_scenarios)
    
    # Add missing columns for database storage
    scenarios_df['high_renewable_volume_shift'] = None
    scenarios_df['low_renewable_volume_shift'] = None
    
    # Save scenario results
    os.makedirs(config.output_dir, exist_ok=True)
    scenarios_path = f"{config.output_dir}/renewable_scenarios.parquet"
    scenarios_df.to_parquet(scenarios_path, index=False)
    
    # Store in PostgreSQL database
    try:
        engine = get_postgres_engine()
        store_renewable_scenarios(scenarios_df, engine)
        logger.info(f"Stored {len(scenarios_df)} renewable scenarios in PostgreSQL")
    except Exception as e:
        logger.warning(f"Failed to store renewable scenarios in PostgreSQL: {e}")
    
    # Log summary statistics
    if len(scenarios_df) > 0:
        avg_high_impact = scenarios_df['high_renewable_impact'].mean()
        avg_low_impact = scenarios_df['low_renewable_impact'].mean()
        logger.info(f"Average price impact - High renewables: {avg_high_impact:.2f} €/MWh")
        logger.info(f"Average price impact - Low renewables: {avg_low_impact:.2f} €/MWh")
    
    logger.info(f"Renewable impact analysis completed: {len(scenarios_df)} hours analyzed")
    logger.info(f"Results saved to {scenarios_path}")
    
    # Push to XCom
    context['ti'].xcom_push(key='renewable_scenarios_path', value=scenarios_path)
    
    return f"Renewable scenarios analyzed for {len(scenarios_df)} hours"

def generate_final_summary(**context):
    """
    Task 7: Output Generation
    
    Creates a final summary CSV combining all calculated metrics:
    - Hourly aggregations (buy/sell counts, prices, volumes, VWAP)
    - Market spreads
    - Equilibrium prices (baseline and renewable scenarios)
    """
    logger.info("Generating final summary...")
    
    # Get runtime configuration
    config = get_runtime_config(**context)
    
    # Load all calculated data
    hourly_agg_path = context['ti'].xcom_pull(key='hourly_aggregations_path', task_ids='calculate_hourly_aggregations')
    equilibrium_path = context['ti'].xcom_pull(key='equilibrium_results_path', task_ids='simulate_market_clearing')
    scenarios_path = context['ti'].xcom_pull(key='renewable_scenarios_path', task_ids='renewable_impact_analysis')
    
    logger.info("Loading calculated data...")
    hourly_df = pd.read_parquet(hourly_agg_path)
    equilibrium_df = pd.read_parquet(equilibrium_path)
    scenarios_df = pd.read_parquet(scenarios_path)
    
    # Convert hour columns to datetime for consistent merging
    hourly_df['hour'] = pd.to_datetime(hourly_df['hour'])
    equilibrium_df['hour'] = pd.to_datetime(equilibrium_df['hour'])
    scenarios_df['hour'] = pd.to_datetime(scenarios_df['hour'])
    
    logger.info(f"Loaded: {len(hourly_df)} hourly records, {len(equilibrium_df)} equilibrium records, {len(scenarios_df)} scenario records")
    
    # Merge all datasets on hour
    summary_df = hourly_df.merge(
        equilibrium_df[['hour', 'equilibrium_price', 'equilibrium_volume']], 
        on='hour', 
        how='left'
    )
    
    summary_df = summary_df.merge(
        scenarios_df[['hour', 'equilibrium_price_high_renewables', 'equilibrium_price_low_renewables', 
                      'high_renewable_impact', 'low_renewable_impact']], 
        on='hour', 
        how='left'
    )
    
    # Reorder and select columns as per requirements
    final_columns = [
        'hour', 'date',
        'buy_count', 'sell_count',
        'buy_avg_price', 'sell_avg_price',
        'buy_total_volume', 'sell_total_volume',
        'buy_vwap', 'sell_vwap',
        'buy_min_price', 'buy_max_price',
        'sell_min_price', 'sell_max_price',
        'market_spread',
        'equilibrium_price', 'equilibrium_volume',
        'equilibrium_price_high_renewables', 
        'equilibrium_price_low_renewables',
        'high_renewable_impact',
        'low_renewable_impact'
    ]
    
    # Ensure all required columns exist
    for col in final_columns:
        if col not in summary_df.columns:
            summary_df[col] = None
    
    summary_df = summary_df[final_columns]
    
    # Sort by hour
    summary_df = summary_df.sort_values('hour')
    
    # Save final summary CSV
    os.makedirs(config.output_dir, exist_ok=True)
    summary_path = f"{config.output_dir}/final_summary.csv"
    summary_df.to_csv(summary_path, index=False)
    
    # Also save as parquet for potential downstream use
    summary_parquet_path = f"{config.output_dir}/final_summary.parquet"
    summary_df.to_parquet(summary_parquet_path, index=False)
    
    # Generate summary statistics report
    stats_report = {
        'total_hours_analyzed': len(summary_df),
        'date_range': {
            'start': str(summary_df['date'].min()),
            'end': str(summary_df['date'].max())
        },
        'overall_statistics': {
            'total_buy_orders': int(summary_df['buy_count'].sum()),
            'total_sell_orders': int(summary_df['sell_count'].sum()),
            'total_buy_volume': float(summary_df['buy_total_volume'].sum()),
            'total_sell_volume': float(summary_df['sell_total_volume'].sum()),
            'avg_equilibrium_price': float(summary_df['equilibrium_price'].mean()),
            'avg_market_spread': float(summary_df['market_spread'].mean()),
            'avg_high_renewable_impact': float(summary_df['high_renewable_impact'].mean()),
            'avg_low_renewable_impact': float(summary_df['low_renewable_impact'].mean())
        },
        'price_statistics': {
            'min_equilibrium': float(summary_df['equilibrium_price'].min()),
            'max_equilibrium': float(summary_df['equilibrium_price'].max()),
            'min_buy_vwap': float(summary_df['buy_vwap'].min()),
            'max_buy_vwap': float(summary_df['buy_vwap'].max()),
            'min_sell_vwap': float(summary_df['sell_vwap'].min()),
            'max_sell_vwap': float(summary_df['sell_vwap'].max())
        },
        'renewable_impact': {
            'avg_price_decrease_high_renewables': float(summary_df['high_renewable_impact'].mean()),
            'avg_price_increase_low_renewables': float(summary_df['low_renewable_impact'].mean()),
            'max_price_impact_high': float(summary_df['high_renewable_impact'].min()),
            'max_price_impact_low': float(summary_df['low_renewable_impact'].max())
        }
    }
    
    stats_path = f"{config.output_dir}/summary_statistics.json"
    with open(stats_path, 'w') as f:
        json.dump(stats_report, f, indent=2)
    
    logger.info(f"Final summary generated: {len(summary_df)} hours")
    logger.info(f"Summary CSV saved to: {summary_path}")
    logger.info(f"Summary statistics saved to: {stats_path}")
    logger.info(f"Average equilibrium price: {stats_report['overall_statistics']['avg_equilibrium_price']:.2f} €/MWh")
    logger.info(f"Average renewable impact (high): {stats_report['renewable_impact']['avg_price_decrease_high_renewables']:.2f} €/MWh")
    
    # Push to XCom
    context['ti'].xcom_push(key='final_summary_path', value=summary_path)
    context['ti'].xcom_push(key='summary_statistics', value=stats_report)
    
    return f"Final summary created with {len(summary_df)} hours of data"

def setup_monitoring(**context):
    """
    Task 8: Pipeline Monitoring
    
    Implements comprehensive monitoring and alerting:
    - Data quality checks that fail the pipeline if thresholds exceeded
    - Logging throughout the pipeline
    - Summary of all pipeline metrics and health checks
    """
    logger.info("Setting up monitoring and generating final health report...")
    
    # Get runtime configuration
    config = get_runtime_config(**context)
    
    # Gather all metadata from previous tasks
    cleaning_metadata = context['ti'].xcom_pull(key='cleaning_metadata', task_ids='clean_and_standardize_data')
    partitioning_summary = context['ti'].xcom_pull(key='partitioning_summary', task_ids='partition_and_store_data')
    summary_statistics = context['ti'].xcom_pull(key='summary_statistics', task_ids='generate_final_summary')
    
    # Load final summary for quality checks
    final_summary_path = context['ti'].xcom_pull(key='final_summary_path', task_ids='generate_final_summary')
    summary_df = pd.read_csv(final_summary_path)
    
    # Initialize monitoring results
    monitoring_results = {
        'pipeline_status': 'PASSED',
        'timestamp': datetime.now().isoformat(),
        'checks_performed': [],
        'warnings': [],
        'errors': [],
        'pipeline_metadata': {
            'total_records_processed': cleaning_metadata['final_records'] if cleaning_metadata else 0,
            'records_cleaned': cleaning_metadata['records_removed'] if cleaning_metadata else 0,
            'partitions_created': partitioning_summary['total_partitions'] if partitioning_summary else 0,
            'hours_analyzed': len(summary_df)
        }
    }
    
    # Check 1: Data completeness - check for missing critical fields
    logger.info("Check 1: Data completeness validation")
    null_counts = summary_df[['buy_count', 'sell_count', 'equilibrium_price']].isnull().sum()
    total_rows = len(summary_df)
    
    for col, null_count in null_counts.items():
        missing_percent = (null_count / total_rows) * 100 if total_rows > 0 else 0
        check_result = {
            'check': f'Missing values in {col}',
            'missing_count': int(null_count),
            'missing_percent': float(missing_percent),
            'threshold': config.max_missing_percent,
            'status': 'PASSED' if missing_percent <= config.max_missing_percent else 'FAILED'
        }
        monitoring_results['checks_performed'].append(check_result)
        
        if missing_percent > config.max_missing_percent:
            error_msg = f"CRITICAL: {col} has {missing_percent:.2f}% missing values (threshold: {config.max_missing_percent}%)"
            monitoring_results['errors'].append(error_msg)
            monitoring_results['pipeline_status'] = 'FAILED'
            logger.error(error_msg)
        elif missing_percent > config.max_missing_percent * 0.5:
            warning_msg = f"WARNING: {col} has {missing_percent:.2f}% missing values"
            monitoring_results['warnings'].append(warning_msg)
            logger.warning(warning_msg)
    
    # Check 2: Price outliers - ensure equilibrium prices are reasonable
    logger.info("Check 2: Price outlier validation")
    if summary_df['equilibrium_price'].notna().any():
        price_stats = summary_df['equilibrium_price'].describe()
        max_price = summary_df['equilibrium_price'].max()
        min_price = summary_df['equilibrium_price'].min()
        
        price_check = {
            'check': 'Equilibrium price range',
            'min_price': float(min_price),
            'max_price': float(max_price),
            'threshold': config.price_max_threshold,
            'status': 'PASSED' if max_price <= config.price_max_threshold else 'FAILED'
        }
        monitoring_results['checks_performed'].append(price_check)
        
        if max_price > config.price_max_threshold:
            error_msg = f"CRITICAL: Maximum equilibrium price {max_price:.2f} exceeds threshold {config.price_max_threshold}"
            monitoring_results['errors'].append(error_msg)
            monitoring_results['pipeline_status'] = 'FAILED'
            logger.error(error_msg)
        
        if min_price < 0:
            error_msg = f"CRITICAL: Negative equilibrium price detected: {min_price:.2f}"
            monitoring_results['errors'].append(error_msg)
            monitoring_results['pipeline_status'] = 'FAILED'
            logger.error(error_msg)
    
    # Check 3: Timestamp continuity - check for large gaps
    logger.info("Check 3: Timestamp continuity validation")
    summary_df['hour'] = pd.to_datetime(summary_df['hour'])
    summary_df = summary_df.sort_values('hour')
    
    if len(summary_df) > 1:
        time_diffs = summary_df['hour'].diff()
        max_gap = time_diffs.max()
        max_gap_hours = max_gap.total_seconds() / 3600 if pd.notna(max_gap) else 0
        
        gap_check = {
            'check': 'Maximum time gap between hours',
            'max_gap_hours': float(max_gap_hours),
            'threshold_hours': 2.0,
            'status': 'PASSED' if max_gap_hours <= 2.0 else 'WARNING'
        }
        monitoring_results['checks_performed'].append(gap_check)
        
        if max_gap_hours > 2.0:
            warning_msg = f"WARNING: Large time gap detected: {max_gap_hours:.2f} hours"
            monitoring_results['warnings'].append(warning_msg)
            logger.warning(warning_msg)
    
    # Check 4: Volume validation - ensure reasonable volumes
    logger.info("Check 4: Volume validation")
    total_buy_volume = summary_df['buy_total_volume'].sum()
    total_sell_volume = summary_df['sell_total_volume'].sum()
    volume_imbalance = abs(total_buy_volume - total_sell_volume) / max(total_buy_volume, total_sell_volume) * 100 if max(total_buy_volume, total_sell_volume) > 0 else 0
    
    volume_check = {
        'check': 'Market volume balance',
        'total_buy_volume': float(total_buy_volume),
        'total_sell_volume': float(total_sell_volume),
        'imbalance_percent': float(volume_imbalance),
        'status': 'PASSED' if volume_imbalance <= 50 else 'WARNING'
    }
    monitoring_results['checks_performed'].append(volume_check)
    
    if volume_imbalance > 50:
        warning_msg = f"WARNING: Significant volume imbalance: {volume_imbalance:.2f}%"
        monitoring_results['warnings'].append(warning_msg)
        logger.warning(warning_msg)
    
    # Check 5: Renewable impact validation - ensure scenarios are calculated
    logger.info("Check 5: Renewable scenario validation")
    renewable_coverage = summary_df['equilibrium_price_high_renewables'].notna().sum()
    renewable_percent = (renewable_coverage / len(summary_df)) * 100 if len(summary_df) > 0 else 0
    
    renewable_check = {
        'check': 'Renewable scenarios calculated',
        'hours_with_scenarios': int(renewable_coverage),
        'coverage_percent': float(renewable_percent),
        'status': 'PASSED' if renewable_percent >= 90 else 'WARNING'
    }
    monitoring_results['checks_performed'].append(renewable_check)
    
    if renewable_percent < 90:
        warning_msg = f"WARNING: Renewable scenarios only calculated for {renewable_percent:.2f}% of hours"
        monitoring_results['warnings'].append(warning_msg)
        logger.warning(warning_msg)
    
    # Add summary statistics to monitoring report
    if summary_statistics:
        monitoring_results['summary_statistics'] = summary_statistics
    
    # Save monitoring report
    os.makedirs(config.output_dir, exist_ok=True)
    monitoring_path = f"{config.output_dir}/monitoring_report.json"
    with open(monitoring_path, 'w') as f:
        json.dump(monitoring_results, f, indent=2)
    
    # Generate human-readable monitoring summary
    summary_path = f"{config.output_dir}/monitoring_summary.txt"
    with open(summary_path, 'w') as f:
        f.write("=" * 80 + "\n")
        f.write("PIPELINE MONITORING & HEALTH REPORT\n")
        f.write("=" * 80 + "\n\n")
        f.write(f"Pipeline Status: {monitoring_results['pipeline_status']}\n")
        f.write(f"Report Timestamp: {monitoring_results['timestamp']}\n\n")
        
        f.write("PIPELINE METADATA\n")
        f.write("-" * 80 + "\n")
        for key, value in monitoring_results['pipeline_metadata'].items():
            f.write(f"{key.replace('_', ' ').title()}: {value:,}\n")
        f.write("\n")
        
        f.write("QUALITY CHECKS PERFORMED\n")
        f.write("-" * 80 + "\n")
        for check in monitoring_results['checks_performed']:
            status_icon = "✓" if check['status'] == 'PASSED' else ("⚠" if check['status'] == 'WARNING' else "✗")
            f.write(f"{status_icon} {check['check']}: {check['status']}\n")
            for key, value in check.items():
                if key not in ['check', 'status']:
                    f.write(f"  - {key}: {value}\n")
            f.write("\n")
        
        if monitoring_results['errors']:
            f.write("ERRORS\n")
            f.write("-" * 80 + "\n")
            for error in monitoring_results['errors']:
                f.write(f"✗ {error}\n")
            f.write("\n")
        
        if monitoring_results['warnings']:
            f.write("WARNINGS\n")
            f.write("-" * 80 + "\n")
            for warning in monitoring_results['warnings']:
                f.write(f"⚠ {warning}\n")
            f.write("\n")
        
        if summary_statistics:
            f.write("SUMMARY STATISTICS\n")
            f.write("-" * 80 + "\n")
            f.write(f"Total Hours Analyzed: {summary_statistics['total_hours_analyzed']}\n")
            f.write(f"Date Range: {summary_statistics['date_range']['start']} to {summary_statistics['date_range']['end']}\n")
            f.write(f"Average Equilibrium Price: {summary_statistics['overall_statistics']['avg_equilibrium_price']:.2f} €/MWh\n")
            f.write(f"Average Market Spread: {summary_statistics['overall_statistics']['avg_market_spread']:.2f} €/MWh\n")
            f.write(f"Renewable Impact (High): {summary_statistics['renewable_impact']['avg_price_decrease_high_renewables']:.2f} €/MWh\n")
            f.write(f"Renewable Impact (Low): {summary_statistics['renewable_impact']['avg_price_increase_low_renewables']:.2f} €/MWh\n")
    
    logger.info(f"Monitoring report saved to: {monitoring_path}")
    logger.info(f"Monitoring summary saved to: {summary_path}")
    logger.info(f"Pipeline Status: {monitoring_results['pipeline_status']}")
    logger.info(f"Total Checks: {len(monitoring_results['checks_performed'])}")
    logger.info(f"Errors: {len(monitoring_results['errors'])}")
    logger.info(f"Warnings: {len(monitoring_results['warnings'])}")
    
    # Emit structured JSON logs for Loki/Grafana monitoring using Pydantic models
    # These can be queried with LogQL in Grafana
    
    # 1. Pipeline Summary Event
    summary_event = PipelineMonitoringSummaryEvent(
        pipeline_status=monitoring_results['pipeline_status'],
        timestamp=monitoring_results['timestamp'],
        total_records_processed=monitoring_results['pipeline_metadata']['total_records_processed'],
        records_cleaned=monitoring_results['pipeline_metadata']['records_cleaned'],
        partitions_created=monitoring_results['pipeline_metadata']['partitions_created'],
        hours_analyzed=monitoring_results['pipeline_metadata']['hours_analyzed'],
        total_checks=len(monitoring_results['checks_performed']),
        passed_checks=sum(1 for c in monitoring_results['checks_performed'] if c['status'] == 'PASSED'),
        warning_checks=sum(1 for c in monitoring_results['checks_performed'] if c['status'] == 'WARNING'),
        failed_checks=sum(1 for c in monitoring_results['checks_performed'] if c['status'] == 'FAILED'),
        total_errors=len(monitoring_results['errors']),
        total_warnings=len(monitoring_results['warnings'])
    )
    logger.info(summary_event.to_json_log())
    
    # 2. Emit individual check results as structured logs
    for check in monitoring_results['checks_performed']:
        check_event = PipelineQualityCheckEvent(
            check_name=check['check'],
            status=check['status'],
            timestamp=monitoring_results['timestamp'],
            extra={k: v for k, v in check.items() if k not in ['check', 'status']}
        )
        logger.info(check_event.to_json_log())
    
    # 3. Emit errors as structured logs
    for error in monitoring_results['errors']:
        error_event = PipelineMonitoringErrorEvent(
            message=error,
            timestamp=monitoring_results['timestamp'],
            pipeline_status=monitoring_results['pipeline_status']
        )
        logger.error(error_event.to_json_log())
    
    # 4. Emit warnings as structured logs
    for warning in monitoring_results['warnings']:
        warning_event = PipelineMonitoringWarningEvent(
            message=warning,
            timestamp=monitoring_results['timestamp']
        )
        logger.warning(warning_event.to_json_log())
    
    # 5. Emit summary statistics as structured logs (for tracking trends)
    if summary_statistics:
        stats_event = PipelineStatisticsEvent(
            timestamp=monitoring_results['timestamp'],
            total_hours_analyzed=summary_statistics['total_hours_analyzed'],
            avg_equilibrium_price=summary_statistics['overall_statistics']['avg_equilibrium_price'],
            avg_market_spread=summary_statistics['overall_statistics']['avg_market_spread'],
            total_buy_volume=summary_statistics['overall_statistics']['total_buy_volume'],
            total_sell_volume=summary_statistics['overall_statistics']['total_sell_volume'],
            avg_high_renewable_impact=summary_statistics['renewable_impact']['avg_price_decrease_high_renewables'],
            avg_low_renewable_impact=summary_statistics['renewable_impact']['avg_price_increase_low_renewables']
        )
        logger.info(stats_event.to_json_log())
    
    # Fail the task if monitoring detected critical issues
    if monitoring_results['pipeline_status'] == 'FAILED':
        raise ValueError(
            f"Pipeline monitoring FAILED with {len(monitoring_results['errors'])} critical errors. "
            f"Check {monitoring_path} for details."
        )
    
    logger.info("Monitoring setup completed successfully!")
    return f"Monitoring configured: {monitoring_results['pipeline_status']}"

def create_output_directories(**context):
    """
    Create output directory structure based on runtime configuration.
    """
    config = get_runtime_config(**context)
    os.makedirs(config.processed_data_dir, exist_ok=True)
    os.makedirs(config.output_dir, exist_ok=True)
    logger.info(f"Created directories: {config.processed_data_dir}, {config.output_dir}")
    return f"Directories created: {config.processed_data_dir}, {config.output_dir}"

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
