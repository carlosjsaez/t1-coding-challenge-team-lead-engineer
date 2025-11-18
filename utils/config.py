"""
Pipeline Configuration with Multiple Input Sources
Demonstrates how to make Airflow DAGs configurable for different data sources
"""

import os
from enum import Enum
from typing import Optional, Dict, Any
from pydantic import BaseModel, Field, field_validator


class DataSourceType(str, Enum):
    """Supported data source types"""
    CSV = "csv"
    PARQUET = "parquet"
    API = "api"
    DATABASE = "database"
    S3 = "s3"


class PipelineRuntimeConfig(BaseModel):
    """
    Runtime configuration for the pipeline.
    Can be set via Airflow Variables, DAG params, or environment variables.
    """
    
    # Data source configuration
    source_type: DataSourceType = Field(
        default=DataSourceType.CSV,
        description="Type of data source"
    )
    source_path: str = Field(
        default="/opt/airflow/dags/energy_data.csv",
        description="Path to data source (file path, URL, connection string)"
    )
    # Output configuration
    output_dir: str = Field(
        default="/opt/airflow/output",
        description="Directory for output files"
    )
    processed_data_dir: str = Field(
        default="/opt/airflow/processed_data",
        description="Directory for processed/partitioned data"
    )
    
    # Validation thresholds (overridable)
    max_missing_percent: float = Field(
        default=10.0,
        ge=0,
        le=100,
        description="Maximum allowed percentage of missing values"
    )
    price_min_threshold: float = Field(
        default=-500.0,
        lt=0,
        description="Minimum price threshold (€/MWh)"
    )
    price_max_threshold: float = Field(
        default=500.0,
        gt=0,
        description="Maximum price threshold (€/MWh)"
    )
    volume_min_threshold: float = Field(
        default=0.0,
        ge=0,
        description="Minimum volume threshold (MWh)"
    )
    volume_max_threshold: float = Field(
        default=1000000.0,
        gt=0,
        description="Maximum volume threshold (MWh)"
    )
    outlier_zscore_threshold: float = Field(
        default=3.0,
        gt=0,
        description="Z-score threshold for outlier detection"
    )
    max_gap_hours: float = Field(
        default=2.0,
        gt=0,
        description="Maximum allowed gap between timestamps in hours"
    )
    
    # Renewable scenario configuration
    scenario_high_renewable_mwh: float = Field(
        default=2000.0,
        description="Volume shift (MWh) for high renewable scenario"
    )
    scenario_low_renewable_mwh: float = Field(
        default=-2000.0,
        description="Volume shift (MWh) for low renewable scenario"
    )
    
    @classmethod
    def from_airflow_context(cls, context: Dict[str, Any]) -> 'PipelineRuntimeConfig':
        """
        Create configuration from Airflow context.
        
        Priority:
        1. DAG run configuration (dag_run.conf from params)
        2. Default values (from Pydantic model defaults)
        
        Args:
            context: Airflow task context dictionary
            
        Returns:
            Runtime configuration instance
        """
        # Get DAG run configuration (from UI or API trigger with params)
        dag_run = context.get('dag_run')
        dag_conf = dag_run.conf if dag_run else {}
        
        # Build config - only override defaults if provided in dag_conf
        config_data = {}
        
        # Only include values that are explicitly provided
        if 'source_type' in dag_conf:
            config_data['source_type'] = dag_conf['source_type']
        
        if 'source_path' in dag_conf:
            config_data['source_path'] = dag_conf['source_path']
        
        # Output directories
        if 'output_dir' in dag_conf:
            config_data['output_dir'] = dag_conf['output_dir']
        if 'processed_data_dir' in dag_conf:
            config_data['processed_data_dir'] = dag_conf['processed_data_dir']
        
        # Validation thresholds
        if 'max_missing_percent' in dag_conf:
            config_data['max_missing_percent'] = round(float(dag_conf['max_missing_percent']), 2)
        if 'price_min_threshold' in dag_conf:
            config_data['price_min_threshold'] = round(float(dag_conf['price_min_threshold']), 2)
        if 'price_max_threshold' in dag_conf:
            config_data['price_max_threshold'] = round(float(dag_conf['price_max_threshold']), 2)
        if 'volume_min_threshold' in dag_conf:
            config_data['volume_min_threshold'] = round(float(dag_conf['volume_min_threshold']), 2)
        if 'volume_max_threshold' in dag_conf:
            config_data['volume_max_threshold'] = round(float(dag_conf['volume_max_threshold']), 2)
        if 'outlier_zscore_threshold' in dag_conf:
            config_data['outlier_zscore_threshold'] = round(float(dag_conf['outlier_zscore_threshold']), 2)
        if 'max_gap_hours' in dag_conf:
            config_data['max_gap_hours'] = round(float(dag_conf['max_gap_hours']), 2)
        
        # Renewable scenario parameters
        if 'scenario_high_renewable_mwh' in dag_conf:
            config_data['scenario_high_renewable_mwh'] = round(float(dag_conf['scenario_high_renewable_mwh']), 2)
        if 'scenario_low_renewable_mwh' in dag_conf:
            config_data['scenario_low_renewable_mwh'] = round(float(dag_conf['scenario_low_renewable_mwh']), 2)
        
        # Return instance with provided values + defaults from Pydantic model
        return cls(**config_data)
    
    @classmethod
    def from_env(cls) -> 'PipelineRuntimeConfig':
        """
        Create configuration from environment variables only.
        Useful for testing outside of Airflow.
        """
        return cls(
            source_type=os.getenv('ENERGY_SOURCE_TYPE', 'csv'),
            source_path=os.getenv('ENERGY_SOURCE_PATH', '/opt/airflow/dags/energy_data.csv'),
            output_dir=os.getenv('ENERGY_OUTPUT_DIR', '/opt/airflow/output'),
            processed_data_dir=os.getenv('ENERGY_PROCESSED_DIR', '/opt/airflow/processed_data')
        )


# Example configurations for different scenarios
EXAMPLE_CONFIGS = {
    "csv_default": {
        "source_type": "csv",
        "source_path": "/opt/airflow/dags/energy_data.csv"
    },
    
    "csv_alternative": {
        "source_type": "csv",
        "source_path": "/opt/airflow/dags/energy_data_2024.csv",
        "date_filter_start": "2024-01-01",
        "date_filter_end": "2024-01-31"
    },
    
    "api_source": {
        "source_type": "api",
        "api_endpoint": "https://api.energy-market.com/v1/bids",
        "api_key": "${ENERGY_API_KEY}",  # From Airflow Variable or secret
        "api_params": {
            "market": "day-ahead",
            "region": "EU",
            "start_date": "2024-01-01",
            "end_date": "2024-01-03"
        }
    },
    
    "database_source": {
        "source_type": "database",
        "db_connection_id": "energy_postgres",  # Airflow connection
        "db_query": """
            SELECT timestamp, price, volume, sell_buy 
            FROM energy_bids 
            WHERE timestamp >= '2024-01-01' 
            AND timestamp < '2024-01-04'
        """
    },
    
    "s3_source": {
        "source_type": "s3",
        "s3_bucket": "energy-data-lake",
        "s3_key": "raw/energy_bids/2024/01/energy_data.parquet"
    }
}
