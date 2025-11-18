"""
Unit tests for data loader classes
Tests CSV, Parquet, API, Database, and S3 loaders with mocks
"""

import pytest
import pandas as pd
from pathlib import Path
from unittest.mock import Mock, patch, MagicMock, mock_open
import json

from utils.data_loaders import (
    DataLoader,
    CSVDataLoader,
    ParquetDataLoader,
    DataFrameLoader,
    APIDataLoader,
    DatabaseLoader,
    S3DataLoader,
    create_loader
)


class TestCSVDataLoader:
    """Test suite for CSVDataLoader"""
    
    def test_csv_loader_initialization(self):
        """Test CSV loader initialization"""
        loader = CSVDataLoader('/path/to/file.csv')
        assert loader.source_path == '/path/to/file.csv'
        assert loader.df is None
        assert loader.read_csv_kwargs == {}
    
    def test_csv_loader_with_kwargs(self):
        """Test CSV loader with custom read_csv arguments"""
        loader = CSVDataLoader('/path/to/file.csv', sep=';', encoding='latin-1')
        assert loader.read_csv_kwargs == {'sep': ';', 'encoding': 'latin-1'}
    
    def test_csv_loader_validate_source_success(self, temp_csv_file):
        """Test CSV source validation with valid file"""
        loader = CSVDataLoader(str(temp_csv_file))
        assert loader.validate_source() is True
    
    def test_csv_loader_validate_source_file_not_found(self):
        """Test CSV source validation with missing file"""
        loader = CSVDataLoader('/nonexistent/file.csv')
        assert loader.validate_source() is False
    
    def test_csv_loader_validate_source_wrong_extension(self, tmp_path):
        """Test CSV source validation with wrong file extension"""
        txt_file = tmp_path / "data.txt"
        txt_file.write_text("some,data\n1,2")
        
        loader = CSVDataLoader(str(txt_file))
        assert loader.validate_source() is False
    
    def test_csv_loader_load_success(self, temp_csv_file):
        """Test successful CSV loading"""
        loader = CSVDataLoader(str(temp_csv_file))
        df = loader.load()
        
        assert df is not None
        assert isinstance(df, pd.DataFrame)
        assert len(df) > 0
        assert 'Timestamp' in df.columns
        assert 'Price' in df.columns
        assert 'Volume' in df.columns
    
    def test_csv_loader_load_invalid_file(self):
        """Test CSV loading with invalid file"""
        loader = CSVDataLoader('/nonexistent/file.csv')
        
        with pytest.raises(FileNotFoundError):
            loader.load()
    
    def test_csv_loader_metadata(self, temp_csv_file):
        """Test metadata extraction from loaded CSV"""
        loader = CSVDataLoader(str(temp_csv_file))
        loader.load()
        
        metadata = loader.get_metadata()
        assert metadata['source_path'] == str(temp_csv_file)
        assert metadata['rows'] > 0
        assert 'columns' in metadata
        assert 'memory_usage_mb' in metadata
        assert 'dtypes' in metadata

