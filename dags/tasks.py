"""
Business Logic Layer for Energy Data Pipeline

This module contains pure Python functions that implement the core business logic
for the energy data pipeline. These functions are framework-agnostic and can be
tested independently of Airflow.

The DAG file (energy_data_pipeline_starter.py) acts as the orchestration layer,
handling Airflow-specific concerns like XCom, context, and task dependencies.

Separation of Concerns:
- tasks.py (this file): Pure business logic, data processing, transformations
- DAG file: Airflow orchestration, task dependencies, XCom, context handling
"""

import logging
import os
import json
from datetime import datetime
from typing import Dict, List, Tuple, Any, Optional
import pandas as pd

from utils.config import PipelineRuntimeConfig
from utils.data_loaders import create_loader
from utils.data_validators import (
    DataQualityValidator,
    MissingValueValidator,
    DataTypeValidator,
    ValueRangeValidator,
    OutlierValidator,
    CategoricalValueValidator,
    TimestampValidator
)
from utils.db_storage import (
    get_postgres_engine,
    store_raw_energy_data,
    store_hourly_aggregations,
    store_market_equilibrium,
    store_renewable_scenarios
)
from utils.human_readable_summaries import (
    write_data_quality_summary,
    write_monitoring_summary
)
from utils.models import (
    PipelineMonitoringSummaryEvent,
    PipelineQualityCheckEvent,
    PipelineMonitoringErrorEvent,
    PipelineMonitoringWarningEvent,
    PipelineStatisticsEvent
)

logger = logging.getLogger(__name__)


def create_output_directories_logic(config: PipelineRuntimeConfig) -> str:
    """
    Create output directory structure.
    
    Args:
        config: Pipeline runtime configuration
        
    Returns:
        Status message
    """
    os.makedirs(config.processed_data_dir, exist_ok=True)
    os.makedirs(config.output_dir, exist_ok=True)
    logger.info(f"Created directories: {config.processed_data_dir}, {config.output_dir}")
    return f"Directories created: {config.processed_data_dir}, {config.output_dir}"


def validate_data_quality_logic(config: PipelineRuntimeConfig) -> Tuple[Dict[str, Any], pd.DataFrame]:
    """
    Validate data quality using configurable validators.
    
    This function handles all data validation logic including:
    - Loading data from configured source
    - Running multiple validators (missing values, types, ranges, outliers, etc.)
    - Generating comprehensive validation reports
    
    Args:
        config: Pipeline runtime configuration with source and validation settings
        
    Returns:
        Tuple of (validation_report_dict, validated_dataframe)
        
    Raises:
        ValueError: If validation fails
    """
    logger.info("Starting data quality validation...")
    
    # Load data using the DataLoader pattern with configuration
    loader = create_loader(config.source_path, loader_type=config.source_type.value)
    df = loader.load()
    
    # Initialize the quality validator orchestrator
    quality_validator = DataQualityValidator()
    
    # Add validators for different quality aspects (using config thresholds)
    
    # 1. Missing Value Validation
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
    
    # 3. Price Range Validation
    quality_validator.add_validator(
        ValueRangeValidator(
            column='Price',
            min_value=config.price_min_threshold,
            max_value=config.price_max_threshold,
        )
    )
    
    # 4. Volume Range Validation
    quality_validator.add_validator(
        ValueRangeValidator(
            column='Volume',
            min_value=config.volume_min_threshold,
            max_value=config.volume_max_threshold,
        )
    )
    
    # 5. Outlier Detection for Volume
    quality_validator.add_validator(
        OutlierValidator(
            column='Volume',
            std_threshold=config.outlier_zscore_threshold
        )
    )
    
    # 6. Outlier Detection for Price
    quality_validator.add_validator(
        OutlierValidator(
            column='Price',
            std_threshold=config.outlier_zscore_threshold
        )
    )
    
    # 7. Categorical Value Validation
    quality_validator.add_validator(
        CategoricalValueValidator(
            column='Sell_Buy',
            valid_values=['BUY', 'SELL'],
            case_sensitive=False
        )
    )
    
    # 8. Timestamp Validation
    quality_validator.add_validator(
        TimestampValidator(
            column='Timestamp',
            max_gap_hours=config.max_gap_hours
        )
    )
    
    # Run all validators and get comprehensive report
    quality_report = quality_validator.validate(df)
    
    # Convert to dict for JSON serialization and add source config
    report_dict = quality_report.to_dict()
    report_dict['source_config'] = {
        'source_type': config.source_type.value,
        'source_path': config.source_path
    }
    
    # Save detailed JSON report
    os.makedirs(config.output_dir, exist_ok=True)
    report_path = f"{config.output_dir}/data_quality_report.json"
    with open(report_path, 'w') as f:
        json.dump(report_dict, f, indent=2)
    
    # Generate human-readable summary
    summary_path = f"{config.output_dir}/data_quality_summary.txt"
    with open(summary_path, 'w') as f:
        write_data_quality_summary(
            report=quality_report,
            output_file=f,
            source_type=config.source_type.value,
            source_path=config.source_path
        )
    
    logger.info(f"Data quality report saved to: {report_path}")
    logger.info(f"Human-readable summary saved to: {summary_path}")
    logger.info(f"Validation status: {'PASSED ✓' if quality_report.validation_passed else 'FAILED ✗'}")
    
    # Emit PipelineMonitoringWarningEvent for each warning
    all_warnings = quality_report.get_all_warnings()
    if all_warnings:
        logger.info(f"Emitting {len(all_warnings)} warning events...")
        for warning_msg in all_warnings:
            warning_event = PipelineMonitoringWarningEvent(
                message=warning_msg,
                timestamp=datetime.now().isoformat()
            )
            logger.info(warning_event.to_json_log())
    
    # Fail if validation didn't pass
    if not quality_report.validation_passed:
        raise ValueError(
            f"Data quality validation FAILED with {quality_report.summary.total_issues} issues. "
            f"Check {report_path} for details."
        )
    
    logger.info("Data quality validation completed successfully!")
    
    # Save validated data
    validated_data_path = f"{config.output_dir}/validated_data.csv"
    df.to_csv(validated_data_path, index=False)
    
    return report_dict, df


def clean_and_standardize_data_logic(
    validated_data_path: str,
    config: PipelineRuntimeConfig
) -> Tuple[str, Dict[str, Any]]:
    """
    Clean and standardize data.
    
    Handles:
    - Missing values (preserve for ML imputation)
    - Standardize Sell_Buy values to uppercase
    - Remove duplicates
    - Detect outliers (log warnings, preserve data)
    - Convert timestamps to datetime
    
    Args:
        validated_data_path: Path to validated data CSV
        config: Pipeline runtime configuration
        
    Returns:
        Tuple of (cleaned_data_path, cleaning_metadata_dict)
    """
    logger.info("Starting data cleaning and standardization...")
    
    # Load validated data
    df = pd.read_csv(validated_data_path)
    initial_count = len(df)
    logger.info(f"Loaded {initial_count} validated records")
    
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
    
    # 3. Remove duplicates
    before_dedup = len(df)
    df = df.drop_duplicates()
    duplicates_removed = before_dedup - len(df)
    if duplicates_removed > 0:
        cleaning_steps.append(f"Removed {duplicates_removed} duplicate rows")
        logger.info(f"Removed {duplicates_removed} duplicate rows")
    
    # 4. Check duplicates in the timestamp column (but now with different Sell_Buy/Price/Volume
    timestamp_duplicates = df[['Timestamp', 'Sell_Buy']].duplicated().sum()
    if timestamp_duplicates > 0:
        cleaning_steps.append(f"Found {timestamp_duplicates} duplicate timestamps (preserved)")
        
        # Get the duplicate rows for detailed logging
        duplicate_mask = df[['Timestamp', 'Sell_Buy']].duplicated(keep=False)
        duplicate_rows = df[duplicate_mask].sort_values(['Timestamp', 'Sell_Buy'])
        
        # Create detailed warning message
        warning_msg = f"Data cleaning WARNING: Found {timestamp_duplicates} duplicate timestamps + sell/buy after deduplication."
        logger.warning(warning_msg)
        
        # Emit PipelineMonitoringWarningEvent with duplicate row details
        duplicate_examples = duplicate_rows.head(5).to_dict('records')  # Limit to first 10 for logging
        warning_event = PipelineMonitoringWarningEvent(
            message=f"{warning_msg} Total duplicate pairs: {len(duplicate_rows)}. Examples: {duplicate_examples}",
            timestamp=datetime.now().isoformat()
        )
        logger.info(warning_event.to_json_log())
        
        # Log the duplicate rows as a separate structured event
        for idx, row in enumerate(duplicate_examples, 1):
            duplicate_detail = {
                'event': 'duplicate_timestamp_detail',
                'duplicate_number': idx,
                'timestamp': str(row['Timestamp']),
                'sell_buy': row['Sell_Buy'],
                'price': row['Price'],
                'volume': row['Volume']
            }
            logger.warning(json.dumps(duplicate_detail))

    final_count = len(df)
    cleaning_steps.append(f"Final record count: {final_count} (from {initial_count})")
    cleaning_steps.append(f"Rows with missing values preserved: {df[['Price', 'Volume']].isnull().any(axis=1).sum()}")
    
    # Save cleaned data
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
    
    return cleaned_path, metadata


def partition_and_store_data_logic(
    cleaned_data_path: str,
    cleaning_metadata: Dict[str, Any],
    config: PipelineRuntimeConfig
) -> Tuple[List[str], Dict[str, Any]]:
    """
    Partition cleaned data by day and save as Parquet files with lineage.
    
    Args:
        cleaned_data_path: Path to cleaned data CSV
        cleaning_metadata: Metadata from cleaning step
        config: Pipeline runtime configuration
        
    Returns:
        Tuple of (list_of_partition_dates, partitioning_summary_dict)
    """
    logger.info("Starting data partitioning...")
    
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
        logger.info("PostgreSQL connection established")
    except Exception as e:
        logger.warning(f"Failed to connect to PostgreSQL: {e}")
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
        
        # Create lineage metadata
        lineage = {
            'date': str(date),
            'record_count': len(day_df),
            'original_record_count': cleaning_metadata.get('initial_records', 'unknown'),
            'cleaning_steps_applied': cleaning_metadata.get('cleaning_steps', []),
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
        try:
            with open(lineage_path, 'w') as f:
                json.dump(lineage, f, indent=2)
        except Exception as e:
            logger.warning(f"Failed to save lineage metadata for {date}: {e}")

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
    
    return [str(d) for d in unique_dates], summary


def calculate_hourly_aggregations_logic(
    partition_dates: List[str],
    config: PipelineRuntimeConfig
) -> str:
    """
    Calculate hourly metrics for buy and sell orders.
    
    Metrics include:
    - Count, avg price, total volume, min/max price
    - Volume-Weighted Average Price (VWAP)
    - Market spread
    
    Args:
        partition_dates: List of partition date strings
        config: Pipeline runtime configuration
        
    Returns:
        Path to hourly aggregations parquet file
    """
    logger.info("Calculating hourly aggregations...")
    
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
            
            # Calculate VWAP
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
            
            # Calculate market spread
            if hourly_metrics['buy_avg_price'] is not None and hourly_metrics['sell_avg_price'] is not None:
                hourly_metrics['market_spread'] = float(hourly_metrics['buy_avg_price'] - hourly_metrics['sell_avg_price'])
            else:
                hourly_metrics['market_spread'] = None
            
            all_hourly_data.append(hourly_metrics)
        
        logger.info(f"Completed {date_str}: {len(unique_hours)} hours processed")
    
    # Convert to DataFrame
    hourly_df = pd.DataFrame(all_hourly_data)
    
    # Save hourly aggregations
    hourly_path = f"{config.output_dir}/hourly_aggregations.csv"
    hourly_df.to_csv(hourly_path, index=False)
    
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
    
    return hourly_parquet_path


def simulate_market_clearing_logic(
    partition_dates: List[str],
    config: PipelineRuntimeConfig
) -> str:
    """
    Simulate market clearing to find equilibrium prices.
    
    Implements simplified market clearing:
    - Sorts sell orders by price (ascending) = supply curve
    - Sorts buy orders by price (descending) = demand curve
    - Finds intersection point
    
    Args:
        partition_dates: List of partition date strings
        config: Pipeline runtime configuration
        
    Returns:
        Path to equilibrium results parquet file
    """
    logger.info("Running market clearing simulation...")
    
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
                            # Found intersection
                            marginal_sell = available_sell.iloc[-1]
                            equilibrium_price = (buy_price + marginal_sell['Price']) / 2
                            equilibrium_volume = clearable_volume
                            equilibrium_found = True
                            break
                
                if not equilibrium_found:
                    # No intersection - use fallback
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
    
    return equilibrium_path


def renewable_impact_analysis_logic(
    partition_dates: List[str],
    config: PipelineRuntimeConfig
) -> str:
    """
    Simulate renewable energy impact on market prices.
    
    Scenarios:
    - High renewables: +MWh (from config) shifts supply curve right
    - Low renewables: -MWh (from config) shifts supply curve left
    
    Args:
        partition_dates: List of partition date strings
        config: Pipeline runtime configuration
        
    Returns:
        Path to renewable scenarios parquet file
    """
    logger.info("Starting renewable impact analysis...")
    
    renewable_scenarios = []
    
    # Renewable energy scenarios from config
    SCENARIO_HIGH = config.scenario_high_renewable_mwh
    SCENARIO_LOW = config.scenario_low_renewable_mwh
    
    def simulate_with_renewable(hour_data: pd.DataFrame, renewable_mwh: float) -> Optional[float]:
        """Helper function to simulate market with renewable adjustment"""
        buy_df = hour_data[hour_data['Sell_Buy'] == 'BUY'].copy()
        sell_df = hour_data[hour_data['Sell_Buy'] == 'SELL'].copy()
        
        if len(buy_df) == 0 or len(sell_df) == 0:
            return None
        
        # Adjust supply based on renewable generation
        if renewable_mwh > 0:
            # Add renewable generation as cheap supply
            renewable_price = sell_df['Price'].min() * 0.3
            renewable_order = pd.DataFrame({
                'Price': [renewable_price],
                'Volume': [renewable_mwh],
                'Sell_Buy': ['SELL'],
                'Timestamp': [hour_data['hour'].iloc[0]],
                'hour': [hour_data['hour'].iloc[0]]
            })
            sell_df = pd.concat([sell_df, renewable_order], ignore_index=True)
        
        elif renewable_mwh < 0:
            # Reduce available supply
            shortage = abs(renewable_mwh)
            total_sell_volume = sell_df['Volume'].sum()
            
            if total_sell_volume > shortage:
                reduction_factor = (total_sell_volume - shortage) / total_sell_volume
                sell_df['Volume'] = sell_df['Volume'] * reduction_factor
            else:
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
            
            # Calculate equilibrium under different scenarios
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
    
    return scenarios_path


def generate_final_summary_logic(
    hourly_agg_path: str,
    equilibrium_path: str,
    scenarios_path: str,
    config: PipelineRuntimeConfig
) -> Tuple[str, Dict[str, Any]]:
    """
    Generate final summary combining all calculated metrics.
    
    Args:
        hourly_agg_path: Path to hourly aggregations parquet
        equilibrium_path: Path to equilibrium results parquet
        scenarios_path: Path to renewable scenarios parquet
        config: Pipeline runtime configuration
        
    Returns:
        Tuple of (final_summary_path, summary_statistics_dict)
    """
    logger.info("Generating final summary...")
    
    # Load all calculated data
    hourly_df = pd.read_parquet(hourly_agg_path)
    equilibrium_df = pd.read_parquet(equilibrium_path)
    scenarios_df = pd.read_parquet(scenarios_path)
    
    # Convert hour columns to datetime for consistent merging
    hourly_df['hour'] = pd.to_datetime(hourly_df['hour'])
    equilibrium_df['hour'] = pd.to_datetime(equilibrium_df['hour'])
    scenarios_df['hour'] = pd.to_datetime(scenarios_df['hour'])
    
    logger.info(f"Loaded: {len(hourly_df)} hourly, {len(equilibrium_df)} equilibrium, {len(scenarios_df)} scenario records")
    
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
    
    # Reorder columns - only include required columns for final summary CSV
    final_columns = [
        'hour',
        'buy_count', 'sell_count',
        'buy_avg_price', 'sell_avg_price',
        'buy_total_volume', 'sell_total_volume',
        'buy_vwap', 'sell_vwap',
        'market_spread',
        'equilibrium_price',
        'equilibrium_price_high_renewables', 
        'equilibrium_price_low_renewables'
    ]
    
    # Ensure all required columns exist
    for col in final_columns:
        if col not in summary_df.columns:
            summary_df[col] = None
    
    summary_df = summary_df[final_columns]
    
    # Sort by hour
    summary_df = summary_df.sort_values('hour')
    
    # Save final summary
    summary_path = f"{config.output_dir}/final_summary.csv"
    summary_df.to_csv(summary_path, index=False)
    
    summary_parquet_path = f"{config.output_dir}/final_summary.parquet"
    summary_df.to_parquet(summary_parquet_path, index=False)
    
    # Generate summary statistics report
    # Note: Using data from merged dataframes before column filtering
    stats_report = {
        'total_hours_analyzed': len(summary_df),
        'date_range': {
            'start': str(hourly_df['date'].min()) if 'date' in hourly_df.columns else 'N/A',
            'end': str(hourly_df['date'].max()) if 'date' in hourly_df.columns else 'N/A'
        },
        'overall_statistics': {
            'total_buy_orders': int(summary_df['buy_count'].sum()),
            'total_sell_orders': int(summary_df['sell_count'].sum()),
            'total_buy_volume': float(summary_df['buy_total_volume'].sum()),
            'total_sell_volume': float(summary_df['sell_total_volume'].sum()),
            'avg_equilibrium_price': float(summary_df['equilibrium_price'].mean()),
            'avg_market_spread': float(summary_df['market_spread'].mean())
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
            'avg_high_renewable_price': float(summary_df['equilibrium_price_high_renewables'].mean()),
            'avg_low_renewable_price': float(summary_df['equilibrium_price_low_renewables'].mean()),
            'avg_price_decrease_high_renewables': float(summary_df['equilibrium_price_high_renewables'].mean() - summary_df['equilibrium_price'].mean()),
            'avg_price_increase_low_renewables': float(summary_df['equilibrium_price_low_renewables'].mean() - summary_df['equilibrium_price'].mean())
        }
    }
    
    stats_path = f"{config.output_dir}/summary_statistics.json"
    with open(stats_path, 'w') as f:
        json.dump(stats_report, f, indent=2)
    
    logger.info(f"Final summary generated: {len(summary_df)} hours")
    logger.info(f"Summary CSV saved to: {summary_path}")
    logger.info(f"Summary statistics saved to: {stats_path}")
    logger.info(f"Average equilibrium price: {stats_report['overall_statistics']['avg_equilibrium_price']:.2f} €/MWh")
    
    return summary_path, stats_report


def setup_monitoring_logic(
    validation_report: Dict[str, Any],
    cleaning_metadata: Dict[str, Any],
    partitioning_summary: Dict[str, Any],
    summary_statistics: Dict[str, Any],
    final_summary_path: str,
    config: PipelineRuntimeConfig
) -> Dict[str, Any]:
    """
    Generate pipeline monitoring report and emit structured logs.
    
    Args:
        validation_report: Validation report from Task 1
        cleaning_metadata: Cleaning metadata from Task 2
        partitioning_summary: Partitioning summary from Task 3
        summary_statistics: Summary statistics from Task 7
        final_summary_path: Path to final summary CSV
        config: Pipeline runtime configuration
        
    Returns:
        Monitoring results dictionary
        
    Raises:
        ValueError: If monitoring detects critical issues
    """
    logger.info("Generating pipeline monitoring report...")
    
    # Load final summary for pipeline-level checks
    summary_df = pd.read_csv(final_summary_path)
    
    # Calculate data loss percentage
    initial_records = validation_report.get('total_records', 0) if validation_report else 0
    final_records = cleaning_metadata.get('final_records', 0) if cleaning_metadata else 0
    data_loss_percent = ((initial_records - final_records) / initial_records * 100) if initial_records > 0 else 0
    
    # Initialize monitoring results
    monitoring_results = {
        'pipeline_status': 'PASSED',
        'timestamp': datetime.now().isoformat(),
        'checks_performed': [],
        'warnings': [],
        'errors': [],
        'pipeline_metadata': {
            'initial_records': initial_records,
            'final_records': final_records,
            'data_loss_percent': round(data_loss_percent, 2),
            'records_cleaned': cleaning_metadata.get('records_removed', 0) if cleaning_metadata else 0,
            'partitions_created': partitioning_summary.get('total_partitions', 0) if partitioning_summary else 0,
            'hours_analyzed': len(summary_df)
        }
    }
    
    # Check 1: Data retention rate
    logger.info("Check 1: Data retention validation")
    data_loss_threshold = 0.0
    
    loss_check = {
        'check': 'Data retention rate',
        'initial_records': initial_records,
        'final_records': final_records,
        'data_loss_percent': round(data_loss_percent, 2),
        'threshold_percent': data_loss_threshold,
        'status': 'PASSED' if data_loss_percent <= data_loss_threshold else 'FAILED'
    }
    monitoring_results['checks_performed'].append(loss_check)
    
    if data_loss_percent > data_loss_threshold:
        error_msg = f"CRITICAL: Data loss of {data_loss_percent:.2f}% exceeds threshold"
        monitoring_results['errors'].append(error_msg)
        monitoring_results['pipeline_status'] = 'FAILED'
        logger.error(error_msg)
    elif data_loss_percent > data_loss_threshold * 0.5:
        warning_msg = f"WARNING: Data loss of {data_loss_percent:.2f}% approaching threshold"
        monitoring_results['warnings'].append(warning_msg)
        logger.warning(warning_msg)
    
    # Check 2: Pipeline output completeness
    logger.info("Check 2: Pipeline output completeness validation")
    actual_hours = len(summary_df)
    
    completeness_check = {
        'check': 'Pipeline output completeness',
        'hours_produced': actual_hours,
        'partitions_created': partitioning_summary.get('total_partitions', 0) if partitioning_summary else 0,
        'status': 'PASSED' if actual_hours > 0 else 'FAILED'
    }
    monitoring_results['checks_performed'].append(completeness_check)
    
    if actual_hours == 0:
        error_msg = "CRITICAL: No hourly aggregations were produced"
        monitoring_results['errors'].append(error_msg)
        monitoring_results['pipeline_status'] = 'FAILED'
        logger.error(error_msg)
    
    # Check 3: Market volume balance - Business logic implementation example to be checked in Grafana
    logger.info("Check 3: Market volume balance validation")
    total_buy_volume = summary_df['buy_total_volume'].sum()
    total_sell_volume = summary_df['sell_total_volume'].sum()
    volume_imbalance = abs(total_buy_volume - total_sell_volume) / max(total_buy_volume, total_sell_volume) * 100 if max(total_buy_volume, total_sell_volume) > 0 else 0
    
    volume_check = {
        'check': 'Market volume balance',
        'total_buy_volume': float(total_buy_volume),
        'total_sell_volume': float(total_sell_volume),
        'imbalance_percent': float(volume_imbalance),
        'threshold_percent': 50.0,
        'status': 'PASSED' if volume_imbalance <= 50 else 'WARNING'
    }
    monitoring_results['checks_performed'].append(volume_check)
    
    if volume_imbalance > 50:
        warning_msg = f"WARNING: Significant volume imbalance: {volume_imbalance:.2f}%"
        monitoring_results['warnings'].append(warning_msg)
        logger.warning(warning_msg)
    
    # Check 4: Renewable scenario coverage - Business logic implementation example to be checked in Grafana
    logger.info("Check 4: Renewable scenario coverage validation")
    renewable_coverage = summary_df['equilibrium_price_high_renewables'].notna().sum()
    renewable_percent = (renewable_coverage / len(summary_df)) * 100 if len(summary_df) > 0 else 0
    
    renewable_check = {
        'check': 'Renewable scenarios calculated',
        'hours_with_scenarios': int(renewable_coverage),
        'total_hours': len(summary_df),
        'coverage_percent': float(renewable_percent),
        'threshold_percent': 95.0,
        'status': 'PASSED' if renewable_percent >= 95 else 'WARNING'
    }
    monitoring_results['checks_performed'].append(renewable_check)
    
    if renewable_percent < 95:
        warning_msg = f"WARNING: Renewable scenarios only calculated for {renewable_percent:.2f}% of hours"
        monitoring_results['warnings'].append(warning_msg)
        logger.warning(warning_msg)
    
    # Check 5: Input data quality reference
    logger.info("Check 5: Input data quality (from Task 1)")
    if validation_report:
        validation_check = {
            'check': 'Input data quality validation',
            'validation_passed': validation_report.get('validation_passed', False),
            'total_issues': validation_report.get('summary', {}).get('total_issues', 0),
            'total_warnings': validation_report.get('summary', {}).get('total_warnings', 0),
            'validators_run': validation_report.get('validators_run', 0),
            'status': 'PASSED' if validation_report.get('validation_passed', False) else 'FAILED'
        }
        monitoring_results['checks_performed'].append(validation_check)
    
    # Add summary statistics
    if summary_statistics:
        monitoring_results['summary_statistics'] = summary_statistics
    
    # Save monitoring report
    monitoring_path = f"{config.output_dir}/monitoring_report.json"
    with open(monitoring_path, 'w') as f:
        json.dump(monitoring_results, f, indent=2)
    
    # Generate human-readable summary
    summary_path = f"{config.output_dir}/monitoring_summary.txt"
    with open(summary_path, 'w') as f:
        write_monitoring_summary(
            monitoring_results=monitoring_results,
            output_file=f,
            summary_statistics=summary_statistics
        )
    
    logger.info(f"Monitoring report saved to: {monitoring_path}")
    logger.info(f"Monitoring summary saved to: {summary_path}")
    logger.info(f"Pipeline Status: {monitoring_results['pipeline_status']}")
    logger.info(f"Total Checks: {len(monitoring_results['checks_performed'])}")
    logger.info(f"Errors: {len(monitoring_results['errors'])}")
    logger.info(f"Warnings: {len(monitoring_results['warnings'])}")
    
    # Emit structured JSON logs for Loki/Grafana
    
    # 1. Pipeline Summary Event
    summary_event = PipelineMonitoringSummaryEvent(
        pipeline_status=monitoring_results['pipeline_status'],
        timestamp=monitoring_results['timestamp'],
        total_records_processed=monitoring_results['pipeline_metadata']['final_records'],
        records_cleaned=monitoring_results['pipeline_metadata']['records_cleaned'],
        partitions_created=monitoring_results['pipeline_metadata']['partitions_created'],
        hours_analyzed=monitoring_results['pipeline_metadata']['hours_analyzed'],
        total_checks=len(monitoring_results['checks_performed']),
        passed_checks=len([c for c in monitoring_results['checks_performed'] if c['status'] == 'PASSED']),
        warning_checks=len([c for c in monitoring_results['checks_performed'] if c['status'] == 'WARNING']),
        failed_checks=len([c for c in monitoring_results['checks_performed'] if c['status'] == 'FAILED']),
        total_errors=len(monitoring_results['errors']),
        total_warnings=len(monitoring_results['warnings'])
    )
    logger.info(summary_event.to_json_log())
    
    # 2. Emit individual check results
    for check in monitoring_results['checks_performed']:
        check_event = PipelineQualityCheckEvent(
            check_name=check['check'],
            status=check['status'],
            timestamp=monitoring_results['timestamp'],
            extra={k: v for k, v in check.items() if k not in ['check', 'status']}
        )
        logger.info(check_event.to_json_log())
    
    # 3. Emit errors
    for error in monitoring_results['errors']:
        error_event = PipelineMonitoringErrorEvent(
            message=error,
            timestamp=monitoring_results['timestamp'],
            pipeline_status=monitoring_results['pipeline_status']
        )
        logger.error(error_event.to_json_log())
    
    # 4. Emit warnings
    for warning in monitoring_results['warnings']:
        warning_event = PipelineMonitoringWarningEvent(
            message=warning,
            timestamp=monitoring_results['timestamp']
        )
        logger.warning(warning_event.to_json_log())
    
    # 5. Emit summary statistics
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
    
    # Fail if monitoring detected critical issues
    if monitoring_results['pipeline_status'] == 'FAILED':
        raise ValueError(
            f"Pipeline monitoring FAILED with {len(monitoring_results['errors'])} critical errors. "
            f"Check {monitoring_path} for details."
        )
    
    logger.info("Monitoring setup completed successfully!")
    return monitoring_results
