"""
Data Loader Classes - Abstract Base Class Pattern
Handles loading data from different sources with consistent interface

Type hints are included for mypy static type checking.
Run: mypy utils/data_loaders.py
"""

from abc import ABC, abstractmethod
import pandas as pd
import logging
from pathlib import Path
from typing import Optional, Dict, Any, Type

logger = logging.getLogger(__name__)


class DataLoader(ABC):
    """
    Abstract base class for data loaders.
    Implements Template Method pattern for consistent data loading workflow.
    """
    
    def __init__(self, source_path: str):
        """
        Initialize data loader with source path.
        
        Args:
            source_path: Path to data source (file, URL, connection string, etc.)
        """
        self.source_path = source_path
        self.df: Optional[pd.DataFrame] = None
        self.metadata: dict = {}
    
    @abstractmethod
    def load(self) -> pd.DataFrame:
        """
        Load data from source. Must be implemented by subclasses.
        
        Returns:
            pandas DataFrame with loaded data
        """
        pass
    
    @abstractmethod
    def validate_source(self) -> bool:
        """
        Validate that the data source exists and is accessible.
        
        Returns:
            True if source is valid, False otherwise
        """
        pass
    
    def get_metadata(self) -> Dict[str, Any]:
        """
        Get metadata about the loaded data.
        
        Returns:
            Dictionary containing metadata (rows, columns, source, etc.)
        """
        if self.df is None:
            return {}
        
        return {
            'source_path': self.source_path,
            'rows': len(self.df),
            'columns': list(self.df.columns),
            'memory_usage_mb': round(self.df.memory_usage(deep=True).sum() / 1024**2, 2),
            'dtypes': self.df.dtypes.astype(str).to_dict()
        }


class CSVDataLoader(DataLoader):
    """
    Loader for CSV files with customizable parsing options.
    """
    
    def __init__(self, source_path: str, **read_csv_kwargs: Any) -> None:
        """
        Initialize CSV loader.
        
        Args:
            source_path: Path to CSV file
            **read_csv_kwargs: Additional arguments passed to pd.read_csv()
        """
        super().__init__(source_path)
        self.read_csv_kwargs = read_csv_kwargs         
        
    def validate_source(self) -> bool:
        """
        Check if CSV file exists and is readable.
        
        Returns:
            True if file exists and has .csv extension
        """
        path = Path(self.source_path)
        if not path.exists():
            logger.error(f"CSV file not found: {self.source_path}")
            return False
        
        if not path.suffix.lower() == '.csv':
            logger.warning(f"File extension is not .csv: {self.source_path}")
            return False
        
        return True
    
    def load(self) -> pd.DataFrame:
        """
        Load data from CSV file.
        
        Returns:
            DataFrame with loaded CSV data
            
        Raises:
            FileNotFoundError: If source file doesn't exist
            pd.errors.ParserError: If CSV parsing fails
        """
        if not self.validate_source():
            raise FileNotFoundError(f"Cannot load CSV from: {self.source_path}")
        
        logger.info(f"Loading CSV file: {self.source_path}")
        
        try:
            self.df = pd.read_csv(self.source_path, **self.read_csv_kwargs)
            logger.info(f"Successfully loaded {len(self.df)} records from CSV")
            return self.df
        
        except Exception as e:
            logger.error(f"Failed to load CSV: {str(e)}")
            raise



class ParquetDataLoader(DataLoader):
    """
    Loader for Parquet files with partition support.
    """
    
    def __init__(self, source_path: str, **read_parquet_kwargs: Any) -> None:
        """
        Initialize Parquet loader.
        
        Args:
            source_path: Path to Parquet file or directory
            **read_parquet_kwargs: Additional arguments passed to pd.read_parquet()
        """
        super().__init__(source_path)
        self.read_parquet_kwargs = read_parquet_kwargs
    
    def validate_source(self) -> bool:
        """Not implemented for this task."""
        raise NotImplementedError("Loader not implemented for this task.")
    
    def load(self) -> pd.DataFrame:
        """Not implemented for this task."""
        raise NotImplementedError("Loader not implemented for this task.")




class DataFrameLoader(DataLoader):
    """
    Loader for existing pandas DataFrames.
    Useful for testing or when data is already in memory.
    """
    
    def __init__(self, dataframe: pd.DataFrame, source_name: str = "in_memory") -> None:
        """
        Initialize with existing DataFrame.
        
        Args:
            dataframe: Existing pandas DataFrame
            source_name: Descriptive name for the data source
        """
        super().__init__(source_name)
        self.dataframe = dataframe
    
    def validate_source(self) -> bool:
        """Not implemented for this task."""
        raise NotImplementedError("Loader not implemented for this task.")
    
    def load(self) -> pd.DataFrame:
        """Not implemented for this task."""
        raise NotImplementedError("Loader not implemented for this task.")



class APIDataLoader(DataLoader):
    """
    Loader for data from REST APIs.
    """
    
    def __init__(
        self, 
        api_endpoint: str, 
        api_key: Optional[str] = None,
        params: Optional[Dict[str, Any]] = None,
        headers: Optional[Dict[str, str]] = None
    ) -> None:
        """
        Initialize API loader.
        
        Args:
            api_endpoint: REST API endpoint URL
            api_key: Optional API key for authentication
            params: Query parameters for the API request
            headers: Additional HTTP headers
        """
        super().__init__(api_endpoint)
        self.api_key = api_key
        self.params = params or {}
        self.headers = headers or {}
    
    def validate_source(self) -> bool:
        """Not implemented for this task."""
        raise NotImplementedError("Loader not implemented for this task.")
    
    def load(self) -> pd.DataFrame:
        """Not implemented for this task."""
        raise NotImplementedError("Loader not implemented for this task.")



class DatabaseLoader(DataLoader):
    """
    Loader for data from databases using Airflow connections.
    """
    
    def __init__(
        self, 
        connection_id: str,
        query: str,
        chunk_size: Optional[int] = None
    ) -> None:
        """
        Initialize database loader.
        
        Args:
            connection_id: Airflow connection ID
            query: SQL query to execute
            chunk_size: Optional chunk size for large queries
        """
        super().__init__(connection_id)
        self.query = query
        self.chunk_size = chunk_size
    
    def validate_source(self) -> bool:
        """Not implemented for this task."""
        raise NotImplementedError("Loader not implemented for this task.")
    
    def load(self) -> pd.DataFrame:
        """Not implemented for this task."""
        raise NotImplementedError("Loader not implemented for this task.")



class S3DataLoader(DataLoader):
    """
    Loader for data from AWS S3.
    """
    
    def __init__(
        self,
        bucket: str,
        key: str,
        aws_conn_id: str = 'aws_default',
        file_format: str = 'auto'
    ) -> None:
        """
        Initialize S3 loader.
        
        Args:
            bucket: S3 bucket name
            key: S3 object key/path
            aws_conn_id: Airflow AWS connection ID
            file_format: File format ('csv', 'parquet', 'auto')
        """
        super().__init__(f"s3://{bucket}/{key}")
        self.bucket = bucket
        self.key = key
        self.aws_conn_id = aws_conn_id
        self.file_format = file_format
    
    def validate_source(self) -> bool:
        """Not implemented for this task."""
        raise NotImplementedError("Loader not implemented for this task.")
    
    def load(self) -> pd.DataFrame:
        """Not implemented for this task."""
        raise NotImplementedError("Loader not implemented for this task.")


# Factory function for easy loader creation
def create_loader(source_path: str, loader_type: str, **kwargs: Any) -> DataLoader:
    """
    Factory function to create appropriate data loader based on source type.
    
    Args:
        source_path: Path to data source
        loader_type: Type of loader ('csv', 'parquet', 'api', 'database', 's3')
        **kwargs: Additional arguments for specific loaders
        
    Returns:
        Appropriate DataLoader instance
        
    Raises:
        ValueError: If loader_type is unsupported
    """
    
    loader_map: Dict[str, Type[DataLoader]] = {
        'csv': CSVDataLoader,
        'parquet': ParquetDataLoader,
        'api': APIDataLoader,
        'database': DatabaseLoader,
        's3': S3DataLoader,
    }
    
    if loader_type not in loader_map:
        raise ValueError(f"Unsupported loader type: {loader_type}. Choose from {list(loader_map.keys())}")
    
    logger.info(f"Creating {loader_type.upper()} loader for: {source_path}")
    
    return loader_map[loader_type](source_path, **kwargs)
