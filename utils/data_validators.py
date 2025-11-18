"""
Data Validation Classes - Abstract Base Class Pattern
Implements various validators for data quality checks
"""

from abc import ABC, abstractmethod
import pandas as pd
import numpy as np
import logging
from datetime import datetime, timedelta
from typing import Dict, List, Any, Optional

from utils.models import (
    DataQualityReport,
    ValidatorReport,
    QualitySummary
)

logger = logging.getLogger(__name__)


class DataValidator(ABC):
    """
    Abstract base class for data validators.
    Each validator checks a specific aspect of data quality.
    """
    
    def __init__(self, name: str):
        """
        Initialize validator.
        
        Args:
            name: Descriptive name for this validator
        """
        self.name = name
        self.issues: List[str] = []
        self.warnings: List[str] = []
        self.passed = True
    
    @abstractmethod
    def validate(self, df: pd.DataFrame) -> bool:
        """
        Run validation checks on the DataFrame.
        
        Args:
            df: DataFrame to validate
            
        Returns:
            True if validation passed, False otherwise
        """
        pass
    
    def get_report(self) -> Dict[str, Any]:
        """
        Get validation report.
        
        Returns:
            Dictionary with validation results
        """
        return {
            'validator': self.name,
            'passed': self.passed,
            'issues': self.issues,
            'warnings': self.warnings
        }
    
    def reset(self):
        """Reset validator state for reuse."""
        self.issues = []
        self.warnings = []
        self.passed = True


class MissingValueValidator(DataValidator):
    """
    Validates missing values in critical fields.
    """
    
    def __init__(self, critical_fields: List[str], max_missing_percent: float = 10.0):
        """
        Initialize missing value validator.
        
        Args:
            critical_fields: List of column names that shouldn't have many missing values
            max_missing_percent: Maximum allowed percentage of missing values
        """
        super().__init__("Missing Value Validator")
        self.critical_fields = critical_fields
        self.max_missing_percent = max_missing_percent
        self.missing_stats = {}
    
    def validate(self, df: pd.DataFrame) -> bool:
        """
        Check for missing values in critical fields.
        
        Args:
            df: DataFrame to validate
            
        Returns:
            True if missing values are within acceptable limits
        """
        logger.info(f"Running {self.name}...")
        
        for field in self.critical_fields:
            if field not in df.columns:
                self.issues.append(f"Critical field '{field}' not found in dataset")
                self.passed = False
                continue
            
            missing_count = df[field].isnull().sum()
            missing_percent = (missing_count / len(df)) * 100
            
            self.missing_stats[field] = {
                'count': int(missing_count),
                'percentage': round(missing_percent, 2)
            }
            
            if missing_percent > self.max_missing_percent:
                self.issues.append(
                    f"CRITICAL: '{field}' has {missing_percent:.2f}% missing values "
                    f"(threshold: {self.max_missing_percent}%)"
                )
                self.passed = False
            elif missing_percent > 0:
                self.warnings.append(
                    f"'{field}' has {missing_count} missing values ({missing_percent:.2f}%)"
                )
        
        return self.passed
    
    def get_report(self) -> Dict[str, Any]:
        """Get detailed report with missing value statistics."""
        report = super().get_report()
        report['missing_stats'] = self.missing_stats
        return report


class DataTypeValidator(DataValidator):
    """
    Validates data types and performs type conversions.
    """
    
    def __init__(self, expected_types: Dict[str, str]):
        """
        Initialize data type validator.
        
        Args:
            expected_types: Dictionary mapping column names to expected types
                           e.g., {'Timestamp': 'datetime', 'Price': 'float', 'Volume': 'float'}
        """
        super().__init__("Data Type Validator")
        self.expected_types = expected_types
    
    def validate(self, df: pd.DataFrame) -> bool:
        """
        Validate and attempt to convert data types.
        
        Args:
            df: DataFrame to validate
            
        Returns:
            True if all types are valid or successfully converted
        """
        logger.info(f"Running {self.name}...")
        
        for column, expected_type in self.expected_types.items():
            if column not in df.columns:
                self.issues.append(f"Column '{column}' not found in dataset")
                self.passed = False
                continue
            
            try:
                if expected_type == 'datetime':
                    pd.to_datetime(df[column])
                    logger.debug(f"'{column}' can be parsed as datetime")
                
                elif expected_type == 'float':
                    pd.to_numeric(df[column], errors='coerce')
                    logger.debug(f"'{column}' can be parsed as numeric")
                
                elif expected_type == 'int':
                    pd.to_numeric(df[column], errors='coerce').astype(int)
                    logger.debug(f"'{column}' can be parsed as integer")
                    
            except Exception as e:
                self.issues.append(f"Cannot convert '{column}' to {expected_type}: {str(e)}")
                self.passed = False
        
        return self.passed


class ValueRangeValidator(DataValidator):
    """
    Validates that numeric values are within expected ranges.
    """
    
    def __init__(self, column: str, min_value: Optional[float] = None, 
                 max_value: Optional[float] = None, allow_negatives: bool = True):
        """
        Initialize value range validator.
        
        Args:
            column: Column name to validate
            min_value: Minimum acceptable value (None = no minimum)
            max_value: Maximum acceptable value (None = no maximum)
            allow_negatives: Whether to allow negative values (default: True)
        """
        super().__init__(f"Value Range Validator ({column})")
        self.column = column
        self.min_value = min_value
        self.max_value = max_value
        self.allow_negatives = allow_negatives
        self.outlier_count = 0
    
    def validate(self, df: pd.DataFrame) -> bool:
        """
        Check if values are within expected range.
        
        Args:
            df: DataFrame to validate
            
        Returns:
            True (extreme values are warnings, not failures, unless we dont accept negatives)
        """
        logger.info(f"Running {self.name}...")
        
        if self.column not in df.columns:
            self.issues.append(f"Column '{self.column}' not found")
            self.passed = False
            return False
        
        valid_values = df[self.column].dropna()
        
        if len(valid_values) == 0:
            self.warnings.append(f"No valid values found in '{self.column}'")
            return self.passed
        
        # Check for negative values if not allowed
        if not self.allow_negatives:
            negative_count = (valid_values < 0).sum()
            if negative_count > 0:
                self.issues.append(
                    f"Found {negative_count} negative values in '{self.column}' (negatives not allowed)"
                )
                self.passed = False
        
        # Check minimum
        if self.min_value is not None:
            below_min = (valid_values < self.min_value).sum()
            if below_min > 0:
                self.warnings.append(
                    f"Found {below_min} values below minimum ({self.min_value}) in '{self.column}'"
                )
                self.outlier_count += below_min
        
        # Check maximum
        if self.max_value is not None:
            above_max = (valid_values > self.max_value).sum()
            if above_max > 0:
                self.warnings.append(
                    f"Found {above_max} values above maximum ({self.max_value}) in '{self.column}'"
                )
                self.outlier_count += above_max
        
        return self.passed


class OutlierValidator(DataValidator):
    """
    Detects statistical outliers using standard deviation method.
    """
    
    def __init__(self, column: str, std_threshold: float = 3.0):
        """
        Initialize outlier validator.
        
        Args:
            column: Column name to check for outliers
            std_threshold: Number of standard deviations to consider as outlier
        """
        super().__init__(f"Outlier Validator ({column})")
        self.column = column
        self.std_threshold = std_threshold
        self.outlier_indices = []
        self.stats = {}
    
    def validate(self, df: pd.DataFrame) -> bool:
        """
        Detect outliers using z-score method.
        
        Args:
            df: DataFrame to validate
            
        Returns:
            True (outliers are warnings, not failures)
        """
        logger.info(f"Running {self.name}...")
        
        if self.column not in df.columns:
            self.issues.append(f"Column '{self.column}' not found")
            self.passed = False
            return False
        
        valid_values = df[self.column].dropna()
        
        if len(valid_values) < 3:
            self.warnings.append(f"Not enough data to detect outliers in '{self.column}'")
            return True
        
        mean = valid_values.mean()
        std = valid_values.std()
        
        self.stats = {
            'mean': float(mean),
            'std': float(std),
            'min': float(valid_values.min()),
            'max': float(valid_values.max())
        }
        
        # Calculate z-scores
        z_scores = np.abs((valid_values - mean) / std)
        outliers = z_scores > self.std_threshold
        outlier_count = outliers.sum()
        
        if outlier_count > 0:
            self.outlier_indices = valid_values[outliers].index.tolist()
            outlier_percent = (outlier_count / len(valid_values)) * 100
            self.warnings.append(
                f"Found {outlier_count} outliers ({outlier_percent:.2f}%) in '{self.column}' "
                f"(>{self.std_threshold} std dev)"
            )
        
        return True  # Outliers are warnings, not failures
    
    def get_report(self) -> Dict[str, Any]:
        """Get detailed report with outlier statistics."""
        report = super().get_report()
        report['stats'] = self.stats
        report['outlier_count'] = len(self.outlier_indices)
        return report


class CategoricalValueValidator(DataValidator):
    """
    Validates that categorical columns contain only expected values.
    """
    
    def __init__(self, column: str, valid_values: List[str], case_sensitive: bool = False):
        """
        Initialize categorical validator.
        
        Args:
            column: Column name to validate
            valid_values: List of acceptable values
            case_sensitive: Whether to enforce case sensitivity
        """
        super().__init__(f"Categorical Validator ({column})")
        self.column = column
        self.valid_values = valid_values if case_sensitive else [v.upper() for v in valid_values]
        self.case_sensitive = case_sensitive
        self.value_counts = {}
    
    def validate(self, df: pd.DataFrame) -> bool:
        """
        Check if all values are in the valid set.
        
        Args:
            df: DataFrame to validate
            
        Returns:
            True if all values are valid
        """
        logger.info(f"Running {self.name}...")
        
        if self.column not in df.columns:
            self.issues.append(f"Column '{self.column}' not found")
            self.passed = False
            return False
        
        actual_values = df[self.column].dropna()
        
        if not self.case_sensitive:
            actual_values = actual_values.str.upper()
        
        unique_values = actual_values.unique()
        invalid_values = set(unique_values) - set(self.valid_values)
        
        # Store value counts for report
        self.value_counts = df[self.column].value_counts().to_dict()
        
        if invalid_values:
            self.issues.append(
                f"Found invalid values in '{self.column}': {invalid_values}"
            )
            self.passed = False
        
        return self.passed
    
    def get_report(self) -> Dict[str, Any]:
        """Get detailed report with value distribution."""
        report = super().get_report()
        report['value_counts'] = self.value_counts
        return report


class TimestampValidator(DataValidator):
    """
    Validates timestamp consistency and detects temporal gaps.
    """
    
    def __init__(self, column: str, max_gap_hours: float = 2.0):
        """
        Initialize timestamp validator.
        
        Args:
            column: Timestamp column name
            max_gap_hours: Maximum acceptable gap between timestamps (in hours)
        """
        super().__init__(f"Timestamp Validator ({column})")
        self.column = column
        self.max_gap_hours = max_gap_hours
        self.date_range = {}
        self.gap_info = {}
    
    def validate(self, df: pd.DataFrame) -> bool:
        """
        Validate timestamp consistency.
        
        Args:
            df: DataFrame to validate
            
        Returns:
            True if timestamps are valid
        """
        logger.info(f"Running {self.name}...")
        
        if self.column not in df.columns:
            self.issues.append(f"Column '{self.column}' not found")
            self.passed = False
            return False
        
        try:
            timestamps = pd.to_datetime(df[self.column])
        except Exception as e:
            self.issues.append(f"Cannot parse timestamps: {str(e)}")
            self.passed = False
            return False
        
        # Date range
        self.date_range = {
            'start': timestamps.min().isoformat(),
            'end': timestamps.max().isoformat(),
            'days_covered': (timestamps.max() - timestamps.min()).days
        }
        
        # Check for timezone inconsistencies
        timestamps_str = df[self.column].astype(str)
        tz_patterns = timestamps_str.str.extract(r'(\+\d{2}:\d{2}|Z)')[0]
        unique_tz = tz_patterns.dropna().unique()
        
        if len(unique_tz) > 1:
            self.warnings.append(f"Multiple timezones detected: {list(unique_tz)}")
        
        # Check for large gaps
        sorted_timestamps = timestamps.sort_values()
        time_diffs = sorted_timestamps.diff()
        max_gap = time_diffs.max()
        
        if pd.notna(max_gap) and max_gap > timedelta(hours=self.max_gap_hours):
            self.warnings.append(
                f"Large timestamp gap detected: {max_gap} (threshold: {self.max_gap_hours} hours)"
            )
            self.gap_info = {
                'max_gap_hours': max_gap.total_seconds() / 3600,
                'gap_location': sorted_timestamps[time_diffs == max_gap].index[0]
            }
        
        return self.passed
    
    def get_report(self) -> Dict[str, Any]:
        """Get detailed report with timestamp analysis."""
        report = super().get_report()
        report['date_range'] = self.date_range
        if self.gap_info:
            report['gap_info'] = self.gap_info
        return report


class DataQualityValidator:
    """
    Orchestrates multiple validators and generates comprehensive quality report.
    """
    
    def __init__(self):
        """Initialize the quality validator."""
        self.validators: List[DataValidator] = []
        self.df: Optional[pd.DataFrame] = None
    
    def add_validator(self, validator: DataValidator):
        """
        Add a validator to the validation pipeline.
        
        Args:
            validator: DataValidator instance to add
        """
        self.validators.append(validator)
        logger.info(f"Added validator: {validator.name}")
    
    def validate(self, df: pd.DataFrame) -> DataQualityReport:
        """
        Run all validators and generate comprehensive quality report.
        
        Args:
            df: DataFrame to validate
            
        Returns:
            DataQualityReport with complete validation results
        """
        self.df = df
        
        logger.info(f"Starting data quality validation with {len(self.validators)} validators...")
        
        validator_reports = []
        total_issues = 0
        total_warnings = 0
        failed_validators = []
        validation_passed = True
        
        # Run all validators
        for validator in self.validators:
            validator.reset()
            passed = validator.validate(df)
            report_dict = validator.get_report()
            
            # Create ValidatorReport model
            validator_report = ValidatorReport(
                validator_name=report_dict['validator'],
                passed=report_dict['passed'],
                issues=report_dict['issues'],
                warnings=report_dict['warnings'],
                metadata={k: v for k, v in report_dict.items() 
                         if k not in ['validator', 'passed', 'issues', 'warnings']}
            )
            
            validator_reports.append(validator_report)
            total_issues += len(report_dict['issues'])
            total_warnings += len(report_dict['warnings'])
            
            if not passed:
                validation_passed = False
                failed_validators.append(validator.name)
        
        # Create QualitySummary model
        summary = QualitySummary(
            total_issues=total_issues,
            total_warnings=total_warnings,
            failed_validators=failed_validators
        )
        
        # Create DataQualityReport model
        quality_report = DataQualityReport(
            total_records=len(df),
            total_columns=len(df.columns),
            columns=list(df.columns),
            validation_passed=validation_passed,
            validators_run=len(self.validators),
            validator_reports=validator_reports,
            summary=summary
        )
        
        logger.info(f"Validation complete. Passed: {quality_report.validation_passed}")
        logger.info(f"Issues: {quality_report.summary.total_issues}, "
                   f"Warnings: {quality_report.summary.total_warnings}")
        
        return quality_report
