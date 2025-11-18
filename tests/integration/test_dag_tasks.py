"""
Integration tests for DAG tasks
Tests end-to-end task execution with mocked Airflow context
"""

import pytest
import pandas as pd
from pathlib import Path
from unittest.mock import Mock, patch, MagicMock
from datetime import datetime
import json
import sys

# Add dags directory to path for importing DAG
sys.path.insert(0, str(Path(__file__).parent.parent.parent / 'dags'))


class TestValidateDataQualityTask:
    """Integration tests for validate_data_quality task"""
    
    @patch('utils.data_loaders.CSVDataLoader.load')
    @patch('utils.config.PipelineRuntimeConfig.from_airflow_context')
    def test_validate_quality_success(self, mock_config, mock_load, 
                                     sample_energy_data, mock_airflow_context, tmp_path):
        """Test successful data quality validation"""
        from dags.energy_data_pipeline_starter import validate_data_quality
        from utils.config import PipelineRuntimeConfig, DataSourceType
        
        # Setup mocks with actual PipelineRuntimeConfig instance
        mock_config.return_value = PipelineRuntimeConfig(
            source_type=DataSourceType.CSV,
            source_path='/test/data.csv',
            output_dir=str(tmp_path / 'output'),
            max_missing_percent=10.0,
            price_min_threshold=-500.0,
            price_max_threshold=500.0,
            volume_min_threshold=0.0,
            volume_max_threshold=1000000.0,
            outlier_zscore_threshold=3.0
        )
        mock_load.return_value = sample_energy_data
        
        # Create output directory
        (tmp_path / 'output').mkdir(exist_ok=True)
        
        # Execute task
        result = validate_data_quality(**mock_airflow_context)
        
        # Assertions
        assert result is not None
        assert result['validation_passed'] is True
        
        # Check report files were created
        report_path = tmp_path / 'output' / 'data_quality_report.json'
        summary_path = tmp_path / 'output' / 'data_quality_summary.txt'
        
        assert report_path.exists()
        assert summary_path.exists()
    
    @patch('utils.data_loaders.CSVDataLoader.load')
    @patch('utils.config.PipelineRuntimeConfig.from_airflow_context')
    def test_validate_quality_with_issues(self, mock_config, mock_load,
                                         sample_energy_data_with_issues, 
                                         mock_airflow_context, tmp_path):
        """Test data quality validation with data issues"""
        from dags.energy_data_pipeline_starter import validate_data_quality
        from utils.config import PipelineRuntimeConfig, DataSourceType
        
        # Setup mocks with actual PipelineRuntimeConfig instance
        mock_config.return_value = PipelineRuntimeConfig(
            source_type=DataSourceType.CSV,
            source_path='/test/data.csv',
            output_dir=str(tmp_path / 'output'),
            max_missing_percent=5.0,  # Strict threshold
            price_min_threshold=-500.0,
            price_max_threshold=500.0,
            volume_min_threshold=0.0,
            volume_max_threshold=1000000.0,
            outlier_zscore_threshold=3.0
        )
        mock_load.return_value = sample_energy_data_with_issues
        
        # Create output directory
        (tmp_path / 'output').mkdir(exist_ok=True)
        
        # Execute task - should raise exception due to validation failure
        with pytest.raises(Exception):
            validate_data_quality(**mock_airflow_context)


class TestCleanAndStandardizeDataTask:
    """Integration tests for clean_and_standardize_data task"""
    
    @patch('pandas.read_csv')
    @patch('utils.config.PipelineRuntimeConfig.from_airflow_context')
    def test_clean_data_success(self, mock_config, mock_read_csv,
                               sample_energy_data, mock_airflow_context, tmp_path):
        """Test successful data cleaning"""
        from dags.energy_data_pipeline_starter import clean_and_standardize_data
        from utils.config import PipelineRuntimeConfig
        
        # Setup mocks
        mock_config.return_value = PipelineRuntimeConfig(
            source_path='/test/data.csv',
            output_dir=str(tmp_path / 'output'),
            processed_data_dir=str(tmp_path / 'processed')
        )
        
        # Add some issues to data for cleaning
        df = sample_energy_data.copy()
        df['Sell_Buy'] = df['Sell_Buy'].str.lower()  # Mixed case
        mock_read_csv.return_value = df
        
        # Mock xcom_pull to return a validated data path
        validated_path = str(tmp_path / 'validated_data.csv')
        df.to_csv(validated_path, index=False)
        mock_airflow_context['ti'].xcom_pull = Mock(return_value=validated_path)
        
        # Create directories
        (tmp_path / 'output').mkdir(exist_ok=True)
        (tmp_path / 'processed').mkdir(exist_ok=True)
        
        # Execute task
        result = clean_and_standardize_data(**mock_airflow_context)
        
        # Assertions
        assert result is not None
        assert 'clean' in result.lower()
    
    @patch('pandas.read_csv')
    @patch('utils.config.PipelineRuntimeConfig.from_airflow_context')
    def test_clean_data_removes_missing_values(self, mock_config, mock_read_csv,
                                               mock_airflow_context, tmp_path):
        """Test that cleaning removes rows with missing critical values"""
        from dags.energy_data_pipeline_starter import clean_and_standardize_data
        from utils.config import PipelineRuntimeConfig
        
        # Create data with missing values
        df = pd.DataFrame({
            'Timestamp': pd.date_range('2024-01-01', periods=5, freq='1h', tz='UTC'),
            'Price': [100.0, None, 200.0, 300.0, None],
            'Volume': [50.0, 60.0, None, 80.0, 90.0],
            'Sell_Buy': ['BUY', 'SELL', 'BUY', 'SELL', 'BUY']
        })
        
        mock_config.return_value = PipelineRuntimeConfig(
            source_path='/test/data.csv',
            output_dir=str(tmp_path / 'output'),
            processed_data_dir=str(tmp_path / 'processed')
        )
        
        # Mock xcom_pull to return a validated data path
        validated_path = str(tmp_path / 'validated_data.csv')
        df.to_csv(validated_path, index=False)
        mock_airflow_context['ti'].xcom_pull = Mock(return_value=validated_path)
        mock_read_csv.return_value = df
        
        # Create directories
        (tmp_path / 'output').mkdir(exist_ok=True)
        (tmp_path / 'processed').mkdir(exist_ok=True)
        
        # Execute task
        result = clean_and_standardize_data(**mock_airflow_context)
        
        # Should have removed rows with missing values
        assert 'clean' in result.lower()


class TestPartitionAndStoreDataTask:
    """Integration tests for partition_and_store_data task"""
    
    @patch('dags.tasks.pd.DataFrame.to_parquet')
    @patch('pandas.read_csv')
    @patch('utils.config.PipelineRuntimeConfig.from_airflow_context')
    @patch('utils.db_storage.get_postgres_engine')
    def test_partition_data_by_day(self, mock_engine, mock_config, mock_read_csv, mock_to_parquet,
                                  sample_energy_data, mock_airflow_context, tmp_path):
        """Test data partitioning by day"""
        from dags.energy_data_pipeline_starter import partition_and_store_data
        from utils.config import PipelineRuntimeConfig
        
        # Setup mocks
        mock_config.return_value = PipelineRuntimeConfig(
            processed_data_dir=str(tmp_path / 'processed'),
            output_dir=str(tmp_path / 'output')
        )
        
        # Ensure timestamps span multiple days
        df = sample_energy_data.copy()
        df['Timestamp'] = pd.date_range('2024-01-01', periods=len(df), freq='1h', tz='UTC')
        
        # Mock xcom_pull to return proper data
        def xcom_side_effect(key, task_ids=None):
            if key == 'cleaned_data_path':
                cleaned_path = str(tmp_path / 'cleaned_data.csv')
                df.to_csv(cleaned_path, index=False)
                return cleaned_path
            elif key == 'cleaning_metadata':
                return {
                    'initial_records': 1000,
                    'final_records': 24,
                    'cleaning_steps': ['test cleaning']
                }
            return None
        
        mock_airflow_context['ti'].xcom_pull = Mock(side_effect=xcom_side_effect)
        mock_read_csv.return_value = df
        
        # Mock database engine to avoid connection issues
        mock_engine.side_effect = Exception("No DB connection")
        
        # Mock to_parquet to prevent actual file writing
        mock_to_parquet.return_value = None
        
        # Create directories
        (tmp_path / 'processed').mkdir(exist_ok=True)
        (tmp_path / 'output').mkdir(exist_ok=True)
        
        # Execute task
        result = partition_and_store_data(**mock_airflow_context)
        
        # Assertions
        assert result is not None
        assert 'partition' in result.lower()


class TestCalculateHourlyAggregationsTask:
    """Integration tests for calculate_hourly_aggregations task"""
    
    @patch('pandas.read_parquet')
    @patch('utils.config.PipelineRuntimeConfig.from_airflow_context')
    @patch('utils.db_storage.get_postgres_engine')
    def test_hourly_aggregations(self, mock_engine, mock_config, mock_read_parquet,
                                sample_energy_data, mock_airflow_context, tmp_path):
        """Test hourly aggregations calculation"""
        from dags.energy_data_pipeline_starter import calculate_hourly_aggregations
        from utils.config import PipelineRuntimeConfig
        
        # Setup mocks
        mock_config.return_value = PipelineRuntimeConfig(
            processed_data_dir=str(tmp_path / 'processed'),
            output_dir=str(tmp_path / 'output')
        )
        
        # Create sample partitioned data
        mock_read_parquet.return_value = sample_energy_data
        
        # Mock xcom_pull to return partition dates
        partition_dates = ['2024-01-01']
        mock_airflow_context['ti'].xcom_pull = Mock(return_value=partition_dates)
        
        # Mock database engine to avoid connection issues
        mock_engine.side_effect = Exception("No DB connection")
        
        # Create directories
        (tmp_path / 'processed').mkdir(exist_ok=True)
        (tmp_path / 'output').mkdir(exist_ok=True)
        
        # Create a dummy partition file
        partition_dir = tmp_path / 'processed' / '2024-01-01'
        partition_dir.mkdir(parents=True, exist_ok=True)
        sample_energy_data.to_parquet(partition_dir / 'data.parquet')
        
        # Execute task
        result = calculate_hourly_aggregations(**mock_airflow_context)
        
        # Assertions
        assert result is not None


class TestSimulateMarketClearingTask:
    """Integration tests for simulate_market_clearing task"""
    
    @patch('pandas.read_csv')
    @patch('utils.config.PipelineRuntimeConfig.from_airflow_context')
    @patch('utils.db_storage.get_postgres_engine')
    @patch('pandas.read_parquet')
    def test_market_clearing(self, mock_read_parquet, mock_engine, mock_config, mock_read_csv,
                            sample_buy_orders, sample_sell_orders, 
                            mock_airflow_context, tmp_path):
        """Test market clearing simulation"""
        from dags.energy_data_pipeline_starter import simulate_market_clearing
        from utils.config import PipelineRuntimeConfig
        
        # Combine buy and sell orders
        df = pd.concat([sample_buy_orders, sample_sell_orders], ignore_index=True)
        
        # Setup mocks
        mock_config.return_value = PipelineRuntimeConfig(
            output_dir=str(tmp_path / 'output'),
            processed_data_dir=str(tmp_path / 'processed')
        )
        
        # Mock xcom_pull to return partition dates
        partition_dates = ['2024-01-01']
        mock_airflow_context['ti'].xcom_pull = Mock(return_value=partition_dates)
        mock_read_csv.return_value = df
        mock_read_parquet.return_value = df
        
        # Mock database engine to avoid connection issues
        mock_engine.side_effect = Exception("No DB connection")
        
        # Create directories and dummy partition
        (tmp_path / 'output').mkdir(exist_ok=True)
        (tmp_path / 'processed').mkdir(exist_ok=True)
        partition_dir = tmp_path / 'processed' / '2024-01-01'
        partition_dir.mkdir(parents=True, exist_ok=True)
        df.to_parquet(partition_dir / 'data.parquet')
        
        # Execute task
        result = simulate_market_clearing(**mock_airflow_context)
        
        # Assertions
        assert result is not None


class TestRenewableImpactAnalysisTask:
    """Integration tests for renewable_impact_analysis task"""
    
    @patch('pandas.read_csv')
    @patch('utils.config.PipelineRuntimeConfig.from_airflow_context')
    @patch('utils.db_storage.get_postgres_engine')
    @patch('pandas.read_parquet')
    def test_renewable_impact_scenarios(self, mock_read_parquet, mock_engine, mock_config, mock_read_csv,
                                       sample_energy_data, mock_airflow_context, tmp_path):
        """Test renewable impact analysis with multiple scenarios"""
        from dags.energy_data_pipeline_starter import renewable_impact_analysis
        from utils.config import PipelineRuntimeConfig
        
        # Setup mocks
        mock_config.return_value = PipelineRuntimeConfig(
            output_dir=str(tmp_path / 'output'),
            processed_data_dir=str(tmp_path / 'processed')
        )
        
        # Mock xcom_pull to return partition dates
        partition_dates = ['2024-01-01']
        mock_airflow_context['ti'].xcom_pull = Mock(return_value=partition_dates)
        mock_read_csv.return_value = sample_energy_data
        mock_read_parquet.return_value = sample_energy_data
        
        # Mock database engine to avoid connection issues
        mock_engine.side_effect = Exception("No DB connection")
        
        # Create directories and dummy partition
        (tmp_path / 'output').mkdir(exist_ok=True)
        (tmp_path / 'processed').mkdir(exist_ok=True)
        partition_dir = tmp_path / 'processed' / '2024-01-01'
        partition_dir.mkdir(parents=True, exist_ok=True)
        sample_energy_data.to_parquet(partition_dir / 'data.parquet')
        
        # Execute task
        result = renewable_impact_analysis(**mock_airflow_context)
        
        # Assertions
        assert result is not None


class TestGenerateFinalSummaryTask:
    """Integration tests for generate_final_summary task"""
    
    @patch('utils.config.PipelineRuntimeConfig.from_airflow_context')
    @patch('pandas.read_parquet')
    def test_final_summary_generation(self, mock_read_parquet, mock_config, mock_airflow_context, tmp_path):
        """Test final summary generation"""
        from dags.energy_data_pipeline_starter import generate_final_summary
        from utils.config import PipelineRuntimeConfig
        
        # Setup mocks
        mock_config.return_value = PipelineRuntimeConfig(
            output_dir=str(tmp_path / 'output')
        )
        
        # Create dummy data for parquet files
        hourly_df = pd.DataFrame({
            'hour': pd.date_range('2024-01-01', periods=24, freq='1h', tz='UTC'),
            'date': ['2024-01-01'] * 24,
            'buy_count': [10] * 24,
            'sell_count': [10] * 24,
            'buy_avg_price': [100.0] * 24,
            'sell_avg_price': [95.0] * 24,
            'buy_total_volume': [1000.0] * 24,
            'sell_total_volume': [1000.0] * 24,
            'buy_vwap': [100.0] * 24,
            'sell_vwap': [95.0] * 24,
            'buy_min_price': [90.0] * 24,
            'buy_max_price': [110.0] * 24,
            'sell_min_price': [85.0] * 24,
            'sell_max_price': [105.0] * 24,
            'market_spread': [5.0] * 24
        })
        
        equilibrium_df = pd.DataFrame({
            'hour': pd.date_range('2024-01-01', periods=24, freq='1h', tz='UTC'),
            'equilibrium_price': [97.5] * 24,
            'equilibrium_volume': [500.0] * 24
        })
        
        scenarios_df = pd.DataFrame({
            'hour': pd.date_range('2024-01-01', periods=24, freq='1h', tz='UTC'),
            'equilibrium_price_high_renewables': [95.0] * 24,
            'equilibrium_price_low_renewables': [100.0] * 24,
            'high_renewable_impact': [-2.5] * 24,
            'low_renewable_impact': [2.5] * 24
        })
        
        # Mock read_parquet to return appropriate data
        def side_effect_parquet(path):
            if 'hourly' in str(path):
                return hourly_df
            elif 'equilibrium' in str(path):
                return equilibrium_df
            elif 'scenarios' in str(path) or 'renewable' in str(path):
                return scenarios_df
            return hourly_df
        
        mock_read_parquet.side_effect = side_effect_parquet
        
        # Mock xcom_pull to return paths
        def xcom_side_effect(key, task_ids=None):
            if key == 'hourly_aggregations_path':
                return str(tmp_path / 'output' / 'hourly_aggregations.parquet')
            elif key == 'equilibrium_results_path':
                return str(tmp_path / 'output' / 'market_equilibrium.parquet')
            elif key == 'renewable_scenarios_path':
                return str(tmp_path / 'output' / 'renewable_scenarios.parquet')
            return None
        
        mock_airflow_context['ti'].xcom_pull = Mock(side_effect=xcom_side_effect)
        
        # Create directories
        (tmp_path / 'output').mkdir(exist_ok=True)
        
        # Create actual parquet files
        hourly_df.to_parquet(tmp_path / 'output' / 'hourly_aggregations.parquet')
        equilibrium_df.to_parquet(tmp_path / 'output' / 'market_equilibrium.parquet')
        scenarios_df.to_parquet(tmp_path / 'output' / 'renewable_scenarios.parquet')
        
        # Execute task
        result = generate_final_summary(**mock_airflow_context)
        
        # Assertions
        assert result is not None
        
        # Verify the final summary CSV was created with correct columns
        final_summary_path = tmp_path / 'output' / 'final_summary.csv'
        assert final_summary_path.exists()
        
        # Read the final summary and verify columns
        final_df = pd.read_csv(final_summary_path)
        expected_columns = [
            'hour', 'buy_count', 'sell_count', 'buy_avg_price', 'sell_avg_price',
            'buy_total_volume', 'sell_total_volume', 'buy_vwap', 'sell_vwap',
            'market_spread', 'equilibrium_price', 'equilibrium_price_high_renewables',
            'equilibrium_price_low_renewables'
        ]
        assert list(final_df.columns) == expected_columns


class TestSetupMonitoringTask:
    """Integration tests for setup_monitoring task"""
    
    @patch('utils.config.PipelineRuntimeConfig.from_airflow_context')
    @patch('pandas.read_csv')
    def test_monitoring_setup(self, mock_read_csv, mock_config, mock_airflow_context, tmp_path):
        """Test monitoring setup"""
        from dags.energy_data_pipeline_starter import setup_monitoring
        from utils.config import PipelineRuntimeConfig
        
        # Setup mocks
        mock_config.return_value = PipelineRuntimeConfig(
            output_dir=str(tmp_path / 'output')
        )
        
        # Create dummy summary DataFrame with only required columns
        summary_df = pd.DataFrame({
            'hour': pd.date_range('2024-01-01', periods=24, freq='1h', tz='UTC'),
            'buy_count': [10] * 24,
            'sell_count': [10] * 24,
            'buy_avg_price': [100.0] * 24,
            'sell_avg_price': [95.0] * 24,
            'buy_total_volume': [1000.0] * 24,
            'sell_total_volume': [1000.0] * 24,
            'buy_vwap': [100.0] * 24,
            'sell_vwap': [95.0] * 24,
            'market_spread': [5.0] * 24,
            'equilibrium_price': [100.0] * 24,
            'equilibrium_price_high_renewables': [95.0] * 24,
            'equilibrium_price_low_renewables': [105.0] * 24
        })
        
        mock_read_csv.return_value = summary_df
        
        # Create directories
        (tmp_path / 'output').mkdir(exist_ok=True)
        
        # Create dummy data files for xcom pulls
        cleaning_metadata = {
            'final_records': 1000,
            'records_removed': 50
        }
        
        partitioning_summary = {
            'total_partitions': 3
        }
        
        summary_statistics = {
            'total_hours_analyzed': 72,
            'date_range': {'start': '2024-01-01', 'end': '2024-01-03'},
            'overall_statistics': {
                'avg_equilibrium_price': 100.0,
                'avg_market_spread': 5.0,
                'total_buy_volume': 100000.0,
                'total_sell_volume': 100000.0
            },
            'renewable_impact': {
                'avg_price_decrease_high_renewables': -5.0,
                'avg_price_increase_low_renewables': 5.0
            }
        }
        
        # Mock xcom_pull to return metadata
        def xcom_side_effect(key, task_ids=None):
            if key == 'cleaning_metadata':
                return cleaning_metadata
            elif key == 'partitioning_summary':
                return partitioning_summary
            elif key == 'summary_statistics':
                return summary_statistics
            elif key == 'final_summary_path':
                path = str(tmp_path / 'output' / 'final_summary.csv')
                summary_df.to_csv(path, index=False)
                return path
            return None
        
        mock_airflow_context['ti'].xcom_pull = Mock(side_effect=xcom_side_effect)
        
        # Execute task
        result = setup_monitoring(**mock_airflow_context)
        
        # Assertions
        assert result is not None


class TestDAGStructure:
    """Tests for DAG structure and task dependencies"""
    
    def test_dag_exists(self):
        """Test that the DAG is properly defined"""
        from dags.energy_data_pipeline_starter import dag
        
        assert dag is not None
        assert dag.dag_id == 'energy_data_pipeline'
    
    def test_dag_tasks_exist(self):
        """Test that all expected tasks exist"""
        from dags.energy_data_pipeline_starter import dag
        
        expected_tasks = [
            'create_directories',
            'validate_data_quality',
            'clean_and_standardize_data',
            'partition_and_store_data',
            'calculate_hourly_aggregations',
            'simulate_market_clearing',
            'renewable_impact_analysis',
            'generate_final_summary',
            'setup_monitoring'
        ]
        
        task_ids = [task.task_id for task in dag.tasks]
        
        for expected_task in expected_tasks:
            assert expected_task in task_ids
    
    def test_dag_task_dependencies(self):
        """Test that task dependencies are correctly defined"""
        from dags.energy_data_pipeline_starter import dag
        
        # Get tasks
        tasks = {task.task_id: task for task in dag.tasks}
        
        # Check specific dependencies
        validate_task = tasks['validate_data_quality']
        clean_task = tasks['clean_and_standardize_data']
        
        # validate should be upstream of clean
        assert validate_task in clean_task.upstream_list
    
    def test_dag_default_args(self):
        """Test DAG default arguments"""
        from dags.energy_data_pipeline_starter import dag
        
        assert dag.default_args['owner'] == 'carlos-saez'
        assert dag.default_args['retries'] == 1
    
    def test_dag_params(self):
        """Test DAG parameters are defined"""
        from dags.energy_data_pipeline_starter import dag
        
        assert 'source_type' in dag.params
        assert 'source_path' in dag.params
        assert 'max_missing_percent' in dag.params
