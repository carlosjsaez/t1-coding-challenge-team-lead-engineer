"""
Pydantic Models for Energy Data Pipeline
Type-safe data structures with validation
"""

from pydantic import BaseModel, Field, field_validator, ConfigDict
from typing import Optional, List, Dict, Any, Literal
from datetime import datetime
from enum import Enum
import json


class OrderType(str, Enum):
    """Enumeration for order types"""
    BUY = "buy"
    SELL = "sell"


class EnergyBidRecord(BaseModel):
    """
    Individual energy bid record with validation.
    
    This is used for row-level validation and type safety.
    For bulk operations, we still use DataFrames for performance.
    """
    model_config = ConfigDict(str_strip_whitespace=True)
    
    timestamp: datetime
    price: float = Field(gt=0, description="Price in €/MWh, must be positive")
    volume: float = Field(gt=0, description="Volume in MWh, must be positive")
    order_type: OrderType = Field(alias="sell_buy", description="Buy or Sell order")
    
    @field_validator('price')
    @classmethod
    def validate_price_range(cls, v: float) -> float:
        """Validate price is within reasonable range"""
        if v > 1000:
            raise ValueError(f"Price {v} €/MWh exceeds maximum threshold of €1000/MWh")
        return v
    
    @field_validator('volume')
    @classmethod
    def validate_volume_range(cls, v: float) -> float:
        """Validate volume is reasonable"""
        if v > 50000:
            raise ValueError(f"Volume {v} MWh exceeds maximum threshold of 50,000 MWh")
        return v


class LoaderConfig(BaseModel):
    """Configuration for data loaders"""
    source_path: str
    loader_type: Literal['csv', 'parquet', 'auto'] = 'auto'
    encoding: str = 'utf-8'
    parse_dates: Optional[List[str]] = None
    dtype: Optional[Dict[str, str]] = None
    
    model_config = ConfigDict(frozen=True)  # Immutable configuration


class ValidatorConfig(BaseModel):
    """Base configuration for validators"""
    enabled: bool = True
    fail_on_error: bool = True
    log_level: Literal['DEBUG', 'INFO', 'WARNING', 'ERROR'] = 'INFO'
    
    model_config = ConfigDict(frozen=True)


class MissingValueConfig(ValidatorConfig):
    """Configuration for missing value validation"""
    critical_fields: List[str]
    max_missing_percent: float = Field(default=10.0, ge=0, le=100)
    
    @field_validator('critical_fields')
    @classmethod
    def validate_fields_not_empty(cls, v: List[str]) -> List[str]:
        if not v:
            raise ValueError("critical_fields cannot be empty")
        return v


class ValueRangeConfig(ValidatorConfig):
    """Configuration for value range validation"""
    column: str
    min_value: Optional[float] = None
    max_value: Optional[float] = None
    allow_negatives: bool = False


class OutlierConfig(ValidatorConfig):
    """Configuration for outlier detection"""
    column: str
    std_threshold: float = Field(default=3.0, gt=0)
    method: Literal['zscore', 'iqr'] = 'zscore'


class ValidationIssue(BaseModel):
    """Represents a single validation issue"""
    severity: Literal['CRITICAL', 'WARNING', 'INFO']
    validator: str
    message: str
    affected_rows: Optional[int] = None
    timestamp: datetime = Field(default_factory=datetime.now)


class ValidationWarning(BaseModel):
    """Represents a validation warning"""
    validator: str
    message: str
    details: Optional[Dict[str, Any]] = None


class ValidatorReport(BaseModel):
    """Report from a single validator"""
    validator_name: str
    passed: bool
    issues: List[str] = Field(default_factory=list)
    warnings: List[str] = Field(default_factory=list)
    metadata: Dict[str, Any] = Field(default_factory=dict)
    execution_time_ms: Optional[float] = None


class DataQualityReport(BaseModel):
    """
    Comprehensive data quality report.
    Type-safe alternative to dictionary return values.
    """
    validation_timestamp: datetime = Field(default_factory=datetime.now)
    total_records: int = Field(ge=0)
    total_columns: int = Field(ge=0)
    columns: List[str]
    validation_passed: bool
    validators_run: int = Field(ge=0)
    validator_reports: List[ValidatorReport]
    summary: 'QualitySummary'
    
    model_config = ConfigDict(
        json_encoders={datetime: lambda v: v.isoformat()},
        validate_assignment=True
    )
    
    def get_critical_issues(self) -> List[str]:
        """Get all critical issues across validators"""
        issues = []
        for report in self.validator_reports:
            if not report.passed:
                issues.extend(report.issues)
        return issues
    
    def get_all_warnings(self) -> List[str]:
        """Get all warnings across validators"""
        warnings = []
        for report in self.validator_reports:
            warnings.extend(report.warnings)
        return warnings
    
    def to_dict(self) -> Dict[str, Any]:
        """Convert to dictionary for JSON serialization"""
        return self.model_dump(mode='json')


class QualitySummary(BaseModel):
    """Summary statistics for quality report"""
    total_issues: int = Field(ge=0)
    total_warnings: int = Field(ge=0)
    failed_validators: List[str] = Field(default_factory=list)
    data_loss_percent: Optional[float] = Field(default=None, ge=0, le=100)


class LoaderMetadata(BaseModel):
    """Metadata from data loader"""
    source_path: str
    rows: int = Field(ge=0)
    columns: List[str]
    memory_usage_mb: float = Field(ge=0)
    dtypes: Dict[str, str]
    load_timestamp: datetime = Field(default_factory=datetime.now)


class CleaningStats(BaseModel):
    """Statistics from data cleaning process"""
    original_records: int = Field(ge=0)
    cleaned_records: int = Field(ge=0)
    records_dropped: int = Field(ge=0)
    missing_values_imputed: int = Field(ge=0)
    outliers_handled: int = Field(ge=0)
    cleaning_timestamp: datetime = Field(default_factory=datetime.now)
    
    @property
    def data_retention_rate(self) -> float:
        """Calculate percentage of data retained"""
        if self.original_records == 0:
            return 0.0
        return (self.cleaned_records / self.original_records) * 100


class PartitionInfo(BaseModel):
    """Information about a data partition"""
    partition_key: str  # e.g., "2024-01-01"
    file_path: str
    record_count: int = Field(ge=0)
    file_size_mb: float = Field(ge=0)
    created_at: datetime = Field(default_factory=datetime.now)


class AggregationMetrics(BaseModel):
    """Hourly aggregation metrics"""
    hour: datetime
    buy_count: int = Field(ge=0)
    sell_count: int = Field(ge=0)
    buy_avg_price: Optional[float] = Field(default=None, ge=0)
    sell_avg_price: Optional[float] = Field(default=None, ge=0)
    buy_total_volume: float = Field(ge=0)
    sell_total_volume: float = Field(ge=0)
    buy_vwap: Optional[float] = Field(default=None, ge=0)
    sell_vwap: Optional[float] = Field(default=None, ge=0)
    market_spread: Optional[float] = None
    
    model_config = ConfigDict(
        json_encoders={datetime: lambda v: v.isoformat()}
    )


class MarketEquilibrium(BaseModel):
    """Market clearing equilibrium results"""
    hour: datetime
    equilibrium_price: Optional[float] = Field(default=None, ge=0)
    equilibrium_volume: float = Field(ge=0)
    total_buy_volume: float = Field(ge=0)
    total_sell_volume: float = Field(ge=0)
    market_cleared: bool
    
    model_config = ConfigDict(
        json_encoders={datetime: lambda v: v.isoformat()}
    )


class RenewableScenario(BaseModel):
    """Renewable energy scenario configuration"""
    scenario_name: Literal['baseline', 'high_renewables', 'low_renewables']
    volume_shift_mwh: float  # Can be positive or negative
    description: str
    
    @field_validator('volume_shift_mwh')
    @classmethod
    def validate_reasonable_shift(cls, v: float) -> float:
        """Ensure shift is reasonable"""
        if abs(v) > 10000:
            raise ValueError(f"Volume shift {v} MWh exceeds reasonable threshold")
        return v


class RenewableImpactResult(BaseModel):
    """Results from renewable impact simulation"""
    scenario: RenewableScenario
    equilibrium_price: Optional[float] = Field(default=None, ge=0)
    price_change_percent: Optional[float] = None
    volume_cleared: float = Field(ge=0)


class PipelineMonitoringMetrics(BaseModel):
    """Metrics for pipeline monitoring (Task 8)"""
    pipeline_run_id: str
    start_time: datetime
    end_time: Optional[datetime] = None
    status: Literal['running', 'success', 'failed', 'warning']
    
    # Data quality metrics
    validation_passed: bool
    total_issues: int = Field(ge=0)
    total_warnings: int = Field(ge=0)
    
    # Processing metrics
    records_processed: int = Field(ge=0)
    data_loss_percent: float = Field(ge=0, le=100)
    partitions_created: int = Field(ge=0)
    
    # Alerts
    alerts: List[ValidationIssue] = Field(default_factory=list)
    
    @property
    def duration_seconds(self) -> Optional[float]:
        """Calculate pipeline duration"""
        if self.end_time:
            return (self.end_time - self.start_time).total_seconds()
        return None
    
    def should_alert(self) -> bool:
        """Determine if operations team should be alerted"""
        return (
            self.status == 'failed' or
            len([a for a in self.alerts if a.severity == 'CRITICAL']) > 0 or
            self.data_loss_percent > 20
        )


# ============================================================================
# Structured Logging Models for Loki/Grafana
# ============================================================================

class PipelineMonitoringSummaryEvent(BaseModel):
    """
    Structured log event for pipeline monitoring summary.
    Emitted once per pipeline run with overall health metrics.
    """
    event: Literal['pipeline_monitoring_summary'] = 'pipeline_monitoring_summary'
    pipeline_status: Literal['PASSED', 'FAILED']
    timestamp: str  # ISO format for JSON compatibility
    total_records_processed: int = Field(ge=0)
    records_cleaned: int = Field(ge=0)
    partitions_created: int = Field(ge=0)
    hours_analyzed: int = Field(ge=0)
    total_checks: int = Field(ge=0)
    passed_checks: int = Field(ge=0)
    warning_checks: int = Field(ge=0)
    failed_checks: int = Field(ge=0)
    total_errors: int = Field(ge=0)
    total_warnings: int = Field(ge=0)
    
    model_config = ConfigDict(frozen=True)
    
    def to_json_log(self) -> str:
        """Convert to JSON string for logging"""
        return self.model_dump_json()


class PipelineQualityCheckEvent(BaseModel):
    """
    Structured log event for individual quality checks.
    Emitted for each quality check performed.
    """
    event: Literal['pipeline_quality_check'] = 'pipeline_quality_check'
    check_name: str
    status: Literal['PASSED', 'FAILED', 'WARNING']
    timestamp: str  # ISO format
    # Additional fields depend on check type - use extras
    extra: Dict[str, Any] = Field(default_factory=dict)
    
    model_config = ConfigDict(frozen=True, extra='allow')
    
    def to_json_log(self) -> str:
        """Convert to JSON string for logging"""
        # Flatten extra fields into top level for easier querying
        data = self.model_dump()
        extra = data.pop('extra', {})
        data.update(extra)
        return json.dumps(data)


class PipelineMonitoringErrorEvent(BaseModel):
    """
    Structured log event for critical errors.
    Emitted for each critical error detected.
    """
    event: Literal['pipeline_monitoring_error'] = 'pipeline_monitoring_error'
    message: str
    timestamp: str  # ISO format
    pipeline_status: Literal['PASSED', 'FAILED']
    severity: Literal['CRITICAL'] = 'CRITICAL'
    
    model_config = ConfigDict(frozen=True)
    
    def to_json_log(self) -> str:
        """Convert to JSON string for logging"""
        return self.model_dump_json()


class PipelineMonitoringWarningEvent(BaseModel):
    """
    Structured log event for warnings.
    Emitted for each warning detected.
    """
    event: Literal['pipeline_monitoring_warning'] = 'pipeline_monitoring_warning'
    message: str
    timestamp: str  # ISO format
    severity: Literal['WARNING'] = 'WARNING'
    
    model_config = ConfigDict(frozen=True)
    
    def to_json_log(self) -> str:
        """Convert to JSON string for logging"""
        return self.model_dump_json()


class PipelineStatisticsEvent(BaseModel):
    """
    Structured log event for pipeline statistics.
    Emitted with summary statistics for trending.
    """
    event: Literal['pipeline_statistics'] = 'pipeline_statistics'
    timestamp: str  # ISO format
    total_hours_analyzed: int = Field(ge=0)
    avg_equilibrium_price: float = Field(ge=0)
    avg_market_spread: float
    total_buy_volume: float = Field(ge=0)
    total_sell_volume: float = Field(ge=0)
    avg_high_renewable_impact: float
    avg_low_renewable_impact: float
    
    model_config = ConfigDict(frozen=True)
    
    def to_json_log(self) -> str:
        """Convert to JSON string for logging"""
        return self.model_dump_json()


class PipelineConfig(BaseModel):
    """Overall pipeline configuration"""
    raw_data_path: str
    processed_data_dir: str
    output_dir: str
    
    # Validation settings
    max_missing_percent: float = Field(default=10.0, ge=0, le=100)
    price_max_threshold: float = Field(default=500.0, gt=0)
    volume_max_threshold: float = Field(default=50000.0, gt=0)
    
    # Processing settings
    outlier_std_threshold: float = Field(default=3.0, gt=0)
    max_timestamp_gap_hours: float = Field(default=2.0, gt=0)
    
    # Renewable scenarios
    high_renewable_shift_mwh: float = 2000.0
    low_renewable_shift_mwh: float = -2000.0
    
    model_config = ConfigDict(frozen=True)
    
    @classmethod
    def from_env(cls) -> 'PipelineConfig':
        """Create configuration from environment variables or defaults"""
        return cls(
            raw_data_path='/opt/airflow/dags/energy_data.csv',
            processed_data_dir='/opt/airflow/processed_data',
            output_dir='/opt/airflow/output'
        )


# Example usage demonstrating type safety
def example_usage():
    """Demonstrate Pydantic model usage"""
    
    # Type-safe configuration
    config = PipelineConfig.from_env()
    
    # Type-safe quality report
    report = DataQualityReport(
        total_records=2977,
        total_columns=4,
        columns=['Timestamp', 'Price', 'Volume', 'Sell_Buy'],
        validation_passed=True,
        validators_run=6,
        validator_reports=[],
        summary=QualitySummary(
            total_issues=0,
            total_warnings=3,
            failed_validators=[]
        )
    )
    
    # Type-safe validation - this would fail at runtime with clear error
    try:
        bad_record = EnergyBidRecord(
            timestamp=datetime.now(),
            price=-10.0,  # ❌ Will fail validation (must be positive)
            volume=100.0,
            sell_buy="buy"
        )
    except ValueError as e:
        print(f"Validation error: {e}")
    
    # Access with IDE autocomplete and type checking
    if report.validation_passed:
        print(f"Validated {report.total_records} records")
        for validator in report.validator_reports:
            print(f"  - {validator.validator_name}: {'✓' if validator.passed else '✗'}")
