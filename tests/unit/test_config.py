"""
Unit tests for pipeline configuration
Tests PipelineRuntimeConfig with different sources
"""

import pytest
import os
from unittest.mock import Mock, patch

from utils.config import (
    DataSourceType,
    PipelineRuntimeConfig,
    EXAMPLE_CONFIGS
)
from utils.data_loaders import (
    APIDataLoader,
    DatabaseLoader,
    S3DataLoader,
    ParquetDataLoader
)


class TestDataSourceType:
    """Test DataSourceType enum"""
    
    def test_enum_values(self):
        """Test enum has expected values"""
        assert DataSourceType.CSV == "csv"
        assert DataSourceType.PARQUET == "parquet"
        assert DataSourceType.API == "api"
        assert DataSourceType.DATABASE == "database"
        assert DataSourceType.S3 == "s3"


class TestPipelineRuntimeConfig:
    """Test suite for PipelineRuntimeConfig"""
    
    def test_default_initialization(self):
        """Test config initialization with defaults"""
        config = PipelineRuntimeConfig()
        
        assert config.source_type == DataSourceType.CSV
        assert config.source_path == "/opt/airflow/dags/energy_data.csv"
        assert config.output_dir == "/opt/airflow/output"
        assert config.max_missing_percent == 10.0
        assert config.price_max_threshold == 500.0
    
    def test_custom_initialization(self):
        """Test config initialization with custom values"""
        config = PipelineRuntimeConfig(
            source_type=DataSourceType.PARQUET,
            source_path="/data/energy.parquet",
            max_missing_percent=15.0,
            price_max_threshold=600.0
        )
        
        assert config.source_type == DataSourceType.PARQUET
        assert config.source_path == "/data/energy.parquet"
        assert config.max_missing_percent == 15.0
        assert config.price_max_threshold == 600.0
        
        # Verify that attempting to use the Parquet loader raises NotImplementedError
        loader = ParquetDataLoader(source_path=config.source_path)
        with pytest.raises(NotImplementedError, match="not implemented for this task"):
            loader.load()
        with pytest.raises(NotImplementedError, match="not implemented for this task"):
            loader.validate_source()
    
    def test_api_configuration(self):
        """Test configuration for API source"""
        config = PipelineRuntimeConfig(
            source_type=DataSourceType.API,
        )
        
        # Verify that attempting to use the API loader raises NotImplementedError
        loader = APIDataLoader(
            api_endpoint=None,
            api_key=None,
            params=None,
        )
        with pytest.raises(NotImplementedError, match="not implemented for this task"):
            loader.load()
        with pytest.raises(NotImplementedError, match="not implemented for this task"):
            loader.validate_source()
    
    def test_database_configuration(self):
        """Test configuration for database source"""
        config = PipelineRuntimeConfig(
            source_type=DataSourceType.DATABASE,
        )
        
        # Verify that attempting to use the Database loader raises NotImplementedError
        loader = DatabaseLoader(
            connection_id=None,
            query=None,
        )
        with pytest.raises(NotImplementedError, match="not implemented for this task"):
            loader.load()
        with pytest.raises(NotImplementedError, match="not implemented for this task"):
            loader.validate_source()
    
    def test_s3_configuration(self):
        """Test configuration for S3 source"""
        config = PipelineRuntimeConfig(
            source_type=DataSourceType.S3,
        )

        # Verify that attempting to use the S3 loader raises NotImplementedError
        loader = S3DataLoader(
            bucket=None,
            key=None,
        )
        with pytest.raises(NotImplementedError, match="not implemented for this task"):
            loader.load()
        with pytest.raises(NotImplementedError, match="not implemented for this task"):
            loader.validate_source()
    
    def test_validation_invalid_missing_percent(self):
        """Test validation rejects invalid missing percent"""
        with pytest.raises(Exception):  # Pydantic ValidationError
            PipelineRuntimeConfig(max_missing_percent=150.0)  # > 100
    
    def test_validation_invalid_price_threshold(self):
        """Test validation rejects invalid price threshold"""
        with pytest.raises(Exception):  # Pydantic ValidationError
            PipelineRuntimeConfig(price_max_threshold=-100.0)  # Must be > 0
    

class TestPipelineRuntimeConfigFromAirflowContext:
    """Test config creation from Airflow context"""
    
    @patch('airflow.models.Variable.get')
    def test_from_context_with_dag_run_conf(self, mock_variable_get):
        """Test config from DAG run configuration (highest priority)"""
        mock_variable_get.return_value = 'default_value'
        
        # Mock DAG run with conf
        class MockDagRun:
            conf = {
                'source_type': 'parquet',
                'source_path': '/custom/path.parquet',
                'max_missing_percent': 15.0,
                'price_max_threshold': 600.0
            }
        
        context = {
            'dag_run': MockDagRun()
        }
        
        config = PipelineRuntimeConfig.from_airflow_context(context)
        
        assert config.source_type == DataSourceType.PARQUET
        assert config.source_path == '/custom/path.parquet'
        assert config.max_missing_percent == 15.0
        assert config.price_max_threshold == 600.0
    
    @patch('airflow.models.Variable.get')
    def test_from_context_with_defaults(self, mock_variable_get):
        """Test config falls back to defaults"""
        # Return default values for Variables
        def variable_side_effect(key, default_var=None):
            # Return the default_var if provided, otherwise None
            return default_var
        
        mock_variable_get.side_effect = variable_side_effect
        
        context = {
            'dag_run': None
        }
        
        # Clear environment variables
        for key in list(os.environ.keys()):
            if key.startswith('ENERGY_'):
                del os.environ[key]
        
        config = PipelineRuntimeConfig.from_airflow_context(context)
        
        # Should use default values
        assert config.source_type == DataSourceType.CSV
        assert config.source_path == '/opt/airflow/dags/energy_data.csv'
    
    @patch('airflow.models.Variable.get')
    def test_from_context_priority_order(self, mock_variable_get):
        """Test that DAG run conf takes priority over Variables"""
        # Return defaults for Variables
        def variable_side_effect(key, default_var=None):
            return default_var
        
        mock_variable_get.side_effect = variable_side_effect
        
        class MockDagRun:
            conf = {
                'source_type': 'parquet',  # Should override Variable
                'source_path': '/dag/path.parquet'
            }
        
        context = {
            'dag_run': MockDagRun()
        }
        
        config = PipelineRuntimeConfig.from_airflow_context(context)
        
        # DAG run conf should take priority
        assert config.source_type == DataSourceType.PARQUET
        assert config.source_path == '/dag/path.parquet'


class TestPipelineRuntimeConfigFromEnv:
    """Test config creation from environment variables"""
    
    def test_from_env_defaults(self):
        """Test from_env with no environment variables set"""
        # Clear relevant environment variables
        for key in list(os.environ.keys()):
            if key.startswith('ENERGY_'):
                del os.environ[key]
        
        config = PipelineRuntimeConfig.from_env()
        
        assert config.source_type == DataSourceType.CSV
        assert config.source_path == '/opt/airflow/dags/energy_data.csv'
    
    def test_from_env_with_variables(self):
        """Test from_env with environment variables set"""
        os.environ['ENERGY_SOURCE_TYPE'] = 'parquet'
        os.environ['ENERGY_SOURCE_PATH'] = '/env/path.parquet'
        os.environ['ENERGY_OUTPUT_DIR'] = '/env/output'
        os.environ['ENERGY_PROCESSED_DIR'] = '/env/processed'
        
        config = PipelineRuntimeConfig.from_env()
        
        assert config.source_type == DataSourceType.PARQUET
        assert config.source_path == '/env/path.parquet'
        assert config.output_dir == '/env/output'
        assert config.processed_data_dir == '/env/processed'
        
        # Cleanup
        for key in ['ENERGY_SOURCE_TYPE', 'ENERGY_SOURCE_PATH', 
                    'ENERGY_OUTPUT_DIR', 'ENERGY_PROCESSED_DIR']:
            del os.environ[key]


class TestExampleConfigs:
    """Test example configuration templates"""
    
    def test_example_configs_exist(self):
        """Test that example configs are defined"""
        assert 'csv_default' in EXAMPLE_CONFIGS
        assert 'csv_alternative' in EXAMPLE_CONFIGS
        assert 'api_source' in EXAMPLE_CONFIGS
        assert 'database_source' in EXAMPLE_CONFIGS
        assert 's3_source' in EXAMPLE_CONFIGS
    
    def test_csv_default_config(self):
        """Test CSV default example config"""
        config_dict = EXAMPLE_CONFIGS['csv_default']
        
        assert config_dict['source_type'] == 'csv'
        assert 'source_path' in config_dict
    
    def test_api_source_config(self):
        """Test API source example config"""
        config_dict = EXAMPLE_CONFIGS['api_source']
        
        assert config_dict['source_type'] == 'api'
        assert 'api_endpoint' in config_dict
        assert 'api_params' in config_dict
    
    def test_database_source_config(self):
        """Test database source example config"""
        config_dict = EXAMPLE_CONFIGS['database_source']
        
        assert config_dict['source_type'] == 'database'
        assert 'db_connection_id' in config_dict
        assert 'db_query' in config_dict
    
    def test_s3_source_config(self):
        """Test S3 source example config"""
        config_dict = EXAMPLE_CONFIGS['s3_source']
        
        assert config_dict['source_type'] == 's3'
        assert 's3_bucket' in config_dict
        assert 's3_key' in config_dict
