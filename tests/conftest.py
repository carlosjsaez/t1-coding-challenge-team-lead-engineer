"""
Pytest configuration and fixtures for energy data pipeline tests
"""

import pytest
import pandas as pd
import numpy as np
from datetime import datetime, timedelta
from pathlib import Path
import tempfile
import shutil
from typing import Dict, Any


@pytest.fixture
def sample_energy_data() -> pd.DataFrame:
    """
    Create a sample energy dataset for testing.
    
    Returns:
        DataFrame with typical energy bid data
    """
    timestamps = pd.date_range(
        start='2024-01-01 00:00:00',
        end='2024-01-01 23:00:00',
        freq='1H',
        tz='UTC'
    )
    
    np.random.seed(42)
    
    data = {
        'Timestamp': timestamps,
        'Price': np.random.uniform(30, 150, len(timestamps)),
        'Volume': np.random.uniform(100, 1000, len(timestamps)),
        'Sell_Buy': ['BUY' if i % 2 == 0 else 'SELL' for i in range(len(timestamps))]
    }
    
    return pd.DataFrame(data)


@pytest.fixture
def sample_energy_data_with_issues() -> pd.DataFrame:
    """
    Create a sample dataset with data quality issues for testing validators.
    
    Returns:
        DataFrame with missing values, outliers, and inconsistencies
    """
    timestamps = pd.date_range(
        start='2024-01-01 00:00:00',
        end='2024-01-01 23:00:00',
        freq='1H',
        tz='UTC'
    )
    
    np.random.seed(42)
    
    data = {
        'Timestamp': timestamps,
        'Price': np.random.uniform(30, 150, len(timestamps)),
        'Volume': np.random.uniform(100, 1000, len(timestamps)),
        'Sell_Buy': ['BUY' if i % 2 == 0 else 'SELL' for i in range(len(timestamps))]
    }
    
    df = pd.DataFrame(data)
    
    # Add some issues
    df.loc[0, 'Price'] = np.nan  # Missing price
    df.loc[1, 'Volume'] = np.nan  # Missing volume
    df.loc[5, 'Price'] = -10  # Negative price (invalid)
    df.loc[10, 'Price'] = 1000  # Extreme outlier
    df.loc[15, 'Sell_Buy'] = 'INVALID'  # Invalid category
    
    return df


@pytest.fixture
def temp_csv_file(sample_energy_data, tmp_path) -> Path:
    """
    Create a temporary CSV file with sample data.
    
    Args:
        sample_energy_data: Sample DataFrame fixture
        tmp_path: Pytest tmp_path fixture
        
    Returns:
        Path to temporary CSV file
    """
    csv_path = tmp_path / "test_energy_data.csv"
    sample_energy_data.to_csv(csv_path, index=False)
    return csv_path


@pytest.fixture
def temp_parquet_file(sample_energy_data, tmp_path) -> Path:
    """
    Create a temporary Parquet file with sample data.
    
    Args:
        sample_energy_data: Sample DataFrame fixture
        tmp_path: Pytest tmp_path fixture
        
    Returns:
        Path to temporary Parquet file
    """
    parquet_path = tmp_path / "test_energy_data.parquet"
    sample_energy_data.to_parquet(parquet_path, index=False)
    return parquet_path


@pytest.fixture
def mock_airflow_context() -> Dict[str, Any]:
    """
    Create a mock Airflow context for testing DAG tasks.
    
    Returns:
        Dictionary mimicking Airflow task context
    """
    class MockDagRun:
        def __init__(self):
            self.conf = {
                'source_type': 'csv',
                'source_path': '/opt/airflow/dags/energy_data.csv',
                'max_missing_percent': 10.0,
                'price_min_threshold': -500.0,
                'price_max_threshold': 500.0,
                'volume_min_threshold': 0.0,
                'volume_max_threshold': 1000000.0,
                'outlier_zscore_threshold': 3.0
            }
    
    class MockTaskInstance:
        def __init__(self):
            self.task_id = 'test_task'
            self.dag_id = 'energy_data_pipeline'
            self.execution_date = datetime(2024, 1, 1)
        
        def xcom_push(self, key, value):
            pass
        
        def xcom_pull(self, task_ids, key=None):
            return None
    
    return {
        'dag_run': MockDagRun(),
        'ti': MockTaskInstance(),
        'execution_date': datetime(2024, 1, 1),
        'task_instance': MockTaskInstance()
    }


@pytest.fixture
def mock_pipeline_config() -> Dict[str, Any]:
    """
    Create a mock pipeline configuration.
    
    Returns:
        Dictionary with pipeline configuration
    """
    return {
        'source_type': 'csv',
        'source_path': '/opt/airflow/dags/energy_data.csv',
        'output_dir': '/opt/airflow/output',
        'processed_data_dir': '/opt/airflow/processed_data',
        'max_missing_percent': 10.0,
        'price_max_threshold': 500.0,
        'date_filter_start': None,
        'date_filter_end': None
    }


@pytest.fixture
def temp_output_dir(tmp_path) -> Path:
    """
    Create a temporary output directory for test artifacts.
    
    Args:
        tmp_path: Pytest tmp_path fixture
        
    Returns:
        Path to temporary output directory
    """
    output_dir = tmp_path / "output"
    output_dir.mkdir(exist_ok=True)
    return output_dir


@pytest.fixture
def temp_processed_dir(tmp_path) -> Path:
    """
    Create a temporary processed data directory.
    
    Args:
        tmp_path: Pytest tmp_path fixture
        
    Returns:
        Path to temporary processed data directory
    """
    processed_dir = tmp_path / "processed_data"
    processed_dir.mkdir(exist_ok=True)
    return processed_dir


@pytest.fixture
def mock_api_response() -> Dict[str, Any]:
    """
    Mock API response for testing API data loader.
    
    Returns:
        Dictionary mimicking API JSON response
    """
    return {
        'data': [
            {
                'timestamp': '2024-01-01T00:00:00Z',
                'price': 45.5,
                'volume': 250.0,
                'sell_buy': 'BUY'
            },
            {
                'timestamp': '2024-01-01T01:00:00Z',
                'price': 48.2,
                'volume': 300.0,
                'sell_buy': 'SELL'
            }
        ],
        'metadata': {
            'total_records': 2,
            'market': 'day-ahead'
        }
    }


@pytest.fixture(autouse=True)
def reset_environment():
    """
    Reset environment variables before each test.
    
    Yields:
        None (cleanup after test)
    """
    import os
    original_env = os.environ.copy()
    
    yield
    
    # Restore original environment
    os.environ.clear()
    os.environ.update(original_env)


@pytest.fixture
def sample_buy_orders() -> pd.DataFrame:
    """
    Create sample buy orders for market clearing tests.
    
    Returns:
        DataFrame with buy orders
    """
    return pd.DataFrame({
        'Timestamp': pd.date_range('2024-01-01', periods=5, freq='1H', tz='UTC'),
        'Price': [100, 95, 90, 85, 80],
        'Volume': [100, 150, 200, 250, 300],
        'Sell_Buy': ['BUY'] * 5
    })


@pytest.fixture
def sample_sell_orders() -> pd.DataFrame:
    """
    Create sample sell orders for market clearing tests.
    
    Returns:
        DataFrame with sell orders
    """
    return pd.DataFrame({
        'Timestamp': pd.date_range('2024-01-01', periods=5, freq='1H', tz='UTC'),
        'Price': [70, 75, 80, 85, 90],
        'Volume': [300, 250, 200, 150, 100],
        'Sell_Buy': ['SELL'] * 5
    })


@pytest.fixture
def large_energy_dataset() -> pd.DataFrame:
    """
    Create a larger dataset for performance testing.
    
    Returns:
        DataFrame with 10,000 records
    """
    np.random.seed(42)
    n_records = 10000
    
    timestamps = pd.date_range(
        start='2024-01-01',
        periods=n_records,
        freq='5min',
        tz='UTC'
    )
    
    return pd.DataFrame({
        'Timestamp': timestamps,
        'Price': np.random.uniform(20, 200, n_records),
        'Volume': np.random.uniform(50, 2000, n_records),
        'Sell_Buy': np.random.choice(['BUY', 'SELL'], n_records)
    })
