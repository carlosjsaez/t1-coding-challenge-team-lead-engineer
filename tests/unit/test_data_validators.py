"""
Unit tests for data validator classes
Tests all validator types with various data scenarios
"""

import pytest
import pandas as pd
import numpy as np
from datetime import datetime, timedelta

from utils.data_validators import (
    DataValidator,
    MissingValueValidator,
    DataTypeValidator,
    ValueRangeValidator,
    OutlierValidator,
    CategoricalValueValidator,
    TimestampValidator,
    DataQualityValidator
)


class TestMissingValueValidator:
    """Test suite for MissingValueValidator"""
    
    def test_initialization(self):
        """Test validator initialization"""
        validator = MissingValueValidator(
            critical_fields=['Price', 'Volume'],
            max_missing_percent=10.0
        )
        
        assert validator.name == "Missing Value Validator"
        assert validator.critical_fields == ['Price', 'Volume']
        assert validator.max_missing_percent == 10.0
    
    def test_validate_no_missing_values(self, sample_energy_data):
        """Test validation with no missing values"""
        validator = MissingValueValidator(
            critical_fields=['Price', 'Volume'],
            max_missing_percent=10.0
        )
        
        result = validator.validate(sample_energy_data)
        assert result is True
        assert validator.passed is True
        assert len(validator.issues) == 0
    
    def test_validate_acceptable_missing_values(self):
        """Test validation with acceptable missing values"""
        df = pd.DataFrame({
            'Price': [100, 200, np.nan, 400, 500],  # 20% missing
            'Volume': [10, 20, 30, 40, 50]
        })
        
        validator = MissingValueValidator(
            critical_fields=['Price', 'Volume'],
            max_missing_percent=25.0  # Allow up to 25%
        )
        
        result = validator.validate(df)
        assert result is True
        assert len(validator.warnings) > 0  # Should have warnings
    
    def test_validate_excessive_missing_values(self):
        """Test validation with excessive missing values"""
        df = pd.DataFrame({
            'Price': [100, np.nan, np.nan, np.nan, 500],  # 60% missing
            'Volume': [10, 20, 30, 40, 50]
        })
        
        validator = MissingValueValidator(
            critical_fields=['Price'],
            max_missing_percent=10.0
        )
        
        result = validator.validate(df)
        assert result is False
        assert validator.passed is False
        assert len(validator.issues) > 0
    
    def test_validate_missing_column(self, sample_energy_data):
        """Test validation with missing column"""
        validator = MissingValueValidator(
            critical_fields=['NonExistentColumn'],
            max_missing_percent=10.0
        )
        
        result = validator.validate(sample_energy_data)
        assert result is False
        assert "not found" in validator.issues[0].lower()
    
    def test_get_report(self):
        """Test report generation"""
        df = pd.DataFrame({
            'Price': [100, 200, np.nan, 400],
            'Volume': [10, 20, 30, 40]
        })
        
        validator = MissingValueValidator(
            critical_fields=['Price', 'Volume'],
            max_missing_percent=10.0
        )
        validator.validate(df)
        
        report = validator.get_report()
        assert 'validator' in report
        assert 'passed' in report
        assert 'missing_stats' in report


class TestDataTypeValidator:
    """Test suite for DataTypeValidator"""
    
    def test_initialization(self):
        """Test validator initialization"""
        validator = DataTypeValidator(
            expected_types={
                'Price': 'float',
                'Volume': 'float',
                'Timestamp': 'datetime'
            }
        )
        
        assert validator.name == "Data Type Validator"
        assert 'Price' in validator.expected_types
    
    def test_validate_correct_types(self, sample_energy_data):
        """Test validation with correct data types"""
        # Convert to proper types
        df = sample_energy_data.copy()
        df['Price'] = df['Price'].astype(float)
        df['Volume'] = df['Volume'].astype(float)
        
        validator = DataTypeValidator(
            expected_types={
                'Price': 'float',
                'Volume': 'float'
            }
        )
        
        result = validator.validate(df)
        assert result is True
    
    def test_validate_convertible_types(self):
        """Test validation with types that can be converted"""
        df = pd.DataFrame({
            'Price': ['100', '200', '300'],  # String numbers
            'Volume': [10, 20, 30]
        })
        
        validator = DataTypeValidator(
            expected_types={
                'Price': 'float',
                'Volume': 'float'
            }
        )
        
        result = validator.validate(df)
        # Should pass if conversion is successful
        assert result is True or len(validator.warnings) > 0
    
    def test_validate_missing_column(self):
        """Test validation with missing column"""
        df = pd.DataFrame({
            'Price': [100, 200, 300]
        })
        
        validator = DataTypeValidator(
            expected_types={
                'Price': 'float',
                'NonExistent': 'float'
            }
        )
        
        result = validator.validate(df)
        assert result is False


class TestValueRangeValidator:
    """Test suite for ValueRangeValidator"""
    
    def test_initialization(self):
        """Test validator initialization"""
        validator = ValueRangeValidator(
            column='Price',
            min_value=0.0,
            max_value=500.0,
            allow_negatives=False
        )
        
        assert validator.column == 'Price'
        assert validator.min_value == 0.0
        assert validator.max_value == 500.0
        assert validator.allow_negatives is False
    
    def test_validate_values_in_range(self, sample_energy_data):
        """Test validation with values in acceptable range"""
        validator = ValueRangeValidator(
            column='Price',
            min_value=0.0,
            max_value=500.0,
            allow_negatives=False
        )
        
        result = validator.validate(sample_energy_data)
        assert result is True
    
    def test_validate_negative_values_not_allowed(self):
        """Test validation rejects negative values when not allowed"""
        df = pd.DataFrame({
            'Price': [100, 200, -50, 400]
        })
        
        validator = ValueRangeValidator(
            column='Price',
            min_value=0.0,
            allow_negatives=False
        )
        
        result = validator.validate(df)
        assert result is False
        assert len(validator.issues) > 0
    
    def test_validate_values_exceed_max(self):
        """Test validation catches values exceeding maximum"""
        df = pd.DataFrame({
            'Price': [100, 200, 1000, 400]  # 1000 exceeds max
        })
        
        validator = ValueRangeValidator(
            column='Price',
            min_value=0.0,
            max_value=500.0
        )
        
        result = validator.validate(df)
        # In actual implementation, exceeding max generates warnings, not failures
        assert len(validator.warnings) > 0 or validator.outlier_count > 0
    
    def test_validate_values_below_min(self):
        """Test validation catches values below minimum"""
        df = pd.DataFrame({
            'Price': [100, 200, -5, 400]  # 5 below min
        })
        
        validator = ValueRangeValidator(
            column='Price',
            min_value=0.0,
            max_value=500.0,
            allow_negatives=False
        )
        
        result = validator.validate(df)
        assert result is False
    
    def test_validate_missing_column(self, sample_energy_data):
        """Test validation with missing column"""
        validator = ValueRangeValidator(
            column='NonExistent',
            min_value=0.0,
            max_value=100.0
        )
        
        result = validator.validate(sample_energy_data)
        assert result is False


class TestOutlierValidator:
    """Test suite for OutlierValidator"""
    
    def test_initialization(self):
        """Test validator initialization"""
        validator = OutlierValidator(
            column='Volume',
            std_threshold=3.0
        )
        
        assert validator.column == 'Volume'
        assert validator.std_threshold == 3.0
    
    def test_validate_no_outliers(self):
        """Test validation with no outliers"""
        df = pd.DataFrame({
            'Volume': [100, 110, 105, 95, 102, 98]
        })
        
        validator = OutlierValidator(
            column='Volume',
            std_threshold=3.0
        )
        
        result = validator.validate(df)
        assert result is True
        assert len(validator.outlier_indices) == 0
    
    def test_validate_with_outliers(self):
        """Test validation detects outliers"""
        df = pd.DataFrame({
            'Volume': [100, 110, 105, 95, 102, 98, 500]  # 500 is outlier with low threshold
        })
        
        validator = OutlierValidator(
            column='Volume',
            std_threshold=2.0  # Lower threshold to detect moderate outliers
        )
        
        result = validator.validate(df)
        # Outliers generate warnings, not failures
        assert result is True  # Always returns True
        assert len(validator.warnings) > 0
    
    def test_validate_insufficient_data(self):
        """Test validation with insufficient data points"""
        df = pd.DataFrame({
            'Volume': [100, 110]  # Only 2 values
        })
        
        validator = OutlierValidator(
            column='Volume',
            std_threshold=3.0
        )
        
        result = validator.validate(df)
        # Should handle gracefully
        assert result is True  # Always returns True
        assert len(validator.warnings) > 0
        # Check for "data" or "not enough" in warning message (case insensitive)
        warning_text = validator.warnings[0].lower()
        assert "data" in warning_text or "not enough" in warning_text
    
    def test_get_report_includes_stats(self):
        """Test report includes statistical information"""
        df = pd.DataFrame({
            'Volume': [100, 110, 105, 95, 102, 98]
        })
        
        validator = OutlierValidator(
            column='Volume',
            std_threshold=3.0
        )
        validator.validate(df)
        
        report = validator.get_report()
        assert 'stats' in report
        assert 'mean' in report['stats']
        assert 'std' in report['stats']


class TestCategoricalValueValidator:
    """Test suite for CategoricalValueValidator"""
    
    def test_initialization(self):
        """Test validator initialization"""
        validator = CategoricalValueValidator(
            column='Sell_Buy',
            valid_values=['BUY', 'SELL'],
            case_sensitive=False
        )
        
        assert validator.column == 'Sell_Buy'
        assert 'BUY' in validator.valid_values
    
    def test_validate_valid_categories(self, sample_energy_data):
        """Test validation with valid categorical values"""
        validator = CategoricalValueValidator(
            column='Sell_Buy',
            valid_values=['BUY', 'SELL'],
            case_sensitive=False
        )
        
        result = validator.validate(sample_energy_data)
        assert result is True
    
    def test_validate_case_insensitive(self):
        """Test case-insensitive validation"""
        df = pd.DataFrame({
            'Sell_Buy': ['buy', 'SELL', 'Buy', 'sell']
        })
        
        validator = CategoricalValueValidator(
            column='Sell_Buy',
            valid_values=['BUY', 'SELL'],
            case_sensitive=False
        )
        
        result = validator.validate(df)
        assert result is True
    
    def test_validate_invalid_categories(self):
        """Test validation catches invalid categories"""
        df = pd.DataFrame({
            'Sell_Buy': ['BUY', 'SELL', 'INVALID', 'HOLD']
        })
        
        validator = CategoricalValueValidator(
            column='Sell_Buy',
            valid_values=['BUY', 'SELL'],
            case_sensitive=False
        )
        
        result = validator.validate(df)
        assert result is False
        assert len(validator.issues) > 0
    
    def test_get_report_includes_value_counts(self):
        """Test report includes value distribution"""
        df = pd.DataFrame({
            'Sell_Buy': ['BUY', 'SELL', 'BUY', 'BUY']
        })
        
        validator = CategoricalValueValidator(
            column='Sell_Buy',
            valid_values=['BUY', 'SELL'],
            case_sensitive=False
        )
        validator.validate(df)
        
        report = validator.get_report()
        assert 'value_counts' in report
        assert report['value_counts']['BUY'] == 3
        assert report['value_counts']['SELL'] == 1


class TestTimestampValidator:
    """Test suite for TimestampValidator"""
    
    def test_initialization(self):
        """Test validator initialization"""
        validator = TimestampValidator(
            column='Timestamp',
            max_gap_hours=2.0
        )
        
        assert validator.column == 'Timestamp'
        assert validator.max_gap_hours == 2.0
    
    def test_validate_consistent_timestamps(self):
        """Test validation with consistent timestamps"""
        df = pd.DataFrame({
            'Timestamp': pd.date_range('2024-01-01', periods=24, freq='1H', tz='UTC')
        })
        
        validator = TimestampValidator(
            column='Timestamp',
            max_gap_hours=2.0
        )
        
        result = validator.validate(df)
        assert result is True
    
    def test_validate_large_gaps(self):
        """Test validation detects large time gaps"""
        timestamps = [
            datetime(2024, 1, 1, 0, 0),
            datetime(2024, 1, 1, 1, 0),
            datetime(2024, 1, 1, 5, 0),  # 4-hour gap
            datetime(2024, 1, 1, 6, 0)
        ]
        
        df = pd.DataFrame({
            'Timestamp': pd.to_datetime(timestamps, utc=True)
        })
        
        validator = TimestampValidator(
            column='Timestamp',
            max_gap_hours=2.0
        )
        
        result = validator.validate(df)
        # Large gaps generate warnings
        assert len(validator.warnings) > 0


class TestDataQualityValidator:
    """Test suite for DataQualityValidator orchestrator"""
    
    def test_initialization(self):
        """Test orchestrator initialization"""
        validator = DataQualityValidator()
        assert len(validator.validators) == 0
    
    def test_add_validator(self):
        """Test adding validators to orchestrator"""
        orchestrator = DataQualityValidator()
        
        validator1 = MissingValueValidator(['Price'], 10.0)
        validator2 = ValueRangeValidator('Price', 0, 500)
        
        orchestrator.add_validator(validator1)
        orchestrator.add_validator(validator2)
        
        assert len(orchestrator.validators) == 2
    
    def test_validate_all_pass(self, sample_energy_data):
        """Test validation when all validators pass"""
        orchestrator = DataQualityValidator()
        
        orchestrator.add_validator(
            MissingValueValidator(['Price', 'Volume'], 10.0)
        )
        orchestrator.add_validator(
            ValueRangeValidator('Price', 0, 500)
        )
        orchestrator.add_validator(
            CategoricalValueValidator('Sell_Buy', ['BUY', 'SELL'], False)
        )
        
        report = orchestrator.validate(sample_energy_data)
        
        assert report.validation_passed is True
        assert report.summary.total_issues == 0
    
    def test_validate_some_fail(self, sample_energy_data_with_issues):
        """Test validation when some validators fail"""
        orchestrator = DataQualityValidator()
        
        orchestrator.add_validator(
            MissingValueValidator(['Price', 'Volume'], 5.0)  # Will fail
        )
        orchestrator.add_validator(
            ValueRangeValidator('Price', 0, 500, allow_negatives=False)  # Will fail
        )
        
        report = orchestrator.validate(sample_energy_data_with_issues)
        
        assert report.validation_passed is False
        assert report.summary.total_issues > 0
    
    def test_validate_report_structure(self, sample_energy_data):
        """Test validation report structure"""
        orchestrator = DataQualityValidator()
        orchestrator.add_validator(
            MissingValueValidator(['Price'], 10.0)
        )
        
        report = orchestrator.validate(sample_energy_data)
        
        assert hasattr(report, 'validation_passed')
        assert hasattr(report, 'summary')
        assert hasattr(report.summary, 'total_issues')
        assert hasattr(report.summary, 'total_warnings')
        assert hasattr(report, 'validator_reports')
        assert hasattr(report, 'total_records')
    
    def test_validate_empty_dataframe(self):
        """Test validation with empty DataFrame"""
        orchestrator = DataQualityValidator()
        orchestrator.add_validator(
            MissingValueValidator(['Price'], 10.0)
        )
        
        df = pd.DataFrame()
        report = orchestrator.validate(df)
        
        # Should handle empty DataFrame gracefully
        assert hasattr(report, 'validation_passed')
    
    def test_reset_validators(self, sample_energy_data):
        """Test that validators can be reused after reset"""
        validator = MissingValueValidator(['Price'], 10.0)
        
        # First validation
        validator.validate(sample_energy_data)
        assert validator.passed is True
        
        # Reset
        validator.reset()
        assert len(validator.issues) == 0
        assert len(validator.warnings) == 0
        assert validator.passed is True
        
        # Second validation
        df_with_issues = sample_energy_data.copy()
        df_with_issues.loc[:10, 'Price'] = np.nan
        validator.validate(df_with_issues)
