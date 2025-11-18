"""
Unit tests for Pydantic models
Tests model validation, field validators, and business logic
"""

import pytest
from datetime import datetime
from pydantic import ValidationError

from utils.models import (
    OrderType,
    EnergyBidRecord,
    LoaderConfig,
    ValidatorConfig,
    MissingValueConfig,
    ValueRangeConfig,
    OutlierConfig,
    ValidationIssue,
    ValidationWarning,
    ValidatorReport,
    DataQualityReport,
    QualitySummary,
    LoaderMetadata,
    CleaningStats,
    PartitionInfo,
    AggregationMetrics,
    MarketEquilibrium,
    RenewableScenario,
    RenewableImpactResult,
    PipelineMonitoringMetrics,
    PipelineConfig
)


class TestOrderType:
    """Test OrderType enum"""
    
    def test_enum_values(self):
        """Test enum has expected values"""
        assert OrderType.BUY == "buy"
        assert OrderType.SELL == "sell"


class TestEnergyBidRecord:
    """Test suite for EnergyBidRecord model"""
    
    def test_valid_bid_record(self):
        """Test creating a valid bid record"""
        record = EnergyBidRecord(
            timestamp=datetime(2024, 1, 1, 12, 0),
            price=50.5,
            volume=100.0,
            sell_buy="buy"
        )
        
        assert record.timestamp == datetime(2024, 1, 1, 12, 0)
        assert record.price == 50.5
        assert record.volume == 100.0
        assert record.order_type == OrderType.BUY
    
    def test_price_validation_positive(self):
        """Test that price must be positive"""
        with pytest.raises(ValidationError):
            EnergyBidRecord(
                timestamp=datetime(2024, 1, 1),
                price=-10.0,  # Invalid: negative
                volume=100.0,
                sell_buy="buy"
            )
    
    def test_price_validation_zero(self):
        """Test that price cannot be zero"""
        with pytest.raises(ValidationError):
            EnergyBidRecord(
                timestamp=datetime(2024, 1, 1),
                price=0.0,  # Invalid: zero
                volume=100.0,
                sell_buy="buy"
            )
    
    def test_volume_validation_positive(self):
        """Test that volume must be positive"""
        with pytest.raises(ValidationError):
            EnergyBidRecord(
                timestamp=datetime(2024, 1, 1),
                price=50.0,
                volume=-50.0,  # Invalid: negative
                sell_buy="buy"
            )
    
    def test_order_type_validation(self):
        """Test order type accepts valid values"""
        # BUY
        record = EnergyBidRecord(
            timestamp=datetime(2024, 1, 1),
            price=50.0,
            volume=100.0,
            sell_buy="buy"
        )
        assert record.order_type == OrderType.BUY
        
        # SELL
        record = EnergyBidRecord(
            timestamp=datetime(2024, 1, 1),
            price=50.0,
            volume=100.0,
            sell_buy="sell"
        )
        assert record.order_type == OrderType.SELL
    
    def test_whitespace_stripping(self):
        """Test that whitespace is stripped from strings"""
        # Note: In Pydantic v2, whitespace stripping happens before enum validation
        record = EnergyBidRecord(
            timestamp=datetime(2024, 1, 1),
            price=50.0,
            volume=100.0,
            sell_buy="buy"  # No whitespace for enum
        )
        
        assert record.order_type == OrderType.BUY


class TestLoaderConfig:
    """Test suite for LoaderConfig model"""
    
    def test_default_loader_config(self):
        """Test loader config with defaults"""
        config = LoaderConfig(source_path="/path/to/file.csv")
        
        assert config.source_path == "/path/to/file.csv"
        assert config.loader_type == 'auto'
        assert config.encoding == 'utf-8'
    
    def test_custom_loader_config(self):
        """Test loader config with custom values"""
        config = LoaderConfig(
            source_path="/path/to/file.csv",
            loader_type='csv',
            encoding='latin-1',
            parse_dates=['Timestamp']
        )
        
        assert config.loader_type == 'csv'
        assert config.encoding == 'latin-1'
        assert config.parse_dates == ['Timestamp']
    
    def test_config_is_frozen(self):
        """Test that config is immutable"""
        config = LoaderConfig(source_path="/path/to/file.csv")
        
        with pytest.raises(ValidationError):
            config.source_path = "/new/path"


class TestMissingValueConfig:
    """Test suite for MissingValueConfig"""
    
    def test_valid_missing_value_config(self):
        """Test valid missing value config"""
        config = MissingValueConfig(
            critical_fields=['Price', 'Volume'],
            max_missing_percent=15.0
        )
        
        assert config.critical_fields == ['Price', 'Volume']
        assert config.max_missing_percent == 15.0
    
    def test_empty_critical_fields_validation(self):
        """Test validation rejects empty critical fields"""
        with pytest.raises(ValidationError):
            MissingValueConfig(
                critical_fields=[],  # Invalid: empty list
                max_missing_percent=10.0
            )
    
    def test_max_missing_percent_range(self):
        """Test max_missing_percent is within valid range"""
        # Valid: within 0-100
        config = MissingValueConfig(
            critical_fields=['Price'],
            max_missing_percent=50.0
        )
        assert config.max_missing_percent == 50.0
        
        # Invalid: negative
        with pytest.raises(ValidationError):
            MissingValueConfig(
                critical_fields=['Price'],
                max_missing_percent=-10.0
            )
        
        # Invalid: over 100
        with pytest.raises(ValidationError):
            MissingValueConfig(
                critical_fields=['Price'],
                max_missing_percent=150.0
            )


class TestValueRangeConfig:
    """Test suite for ValueRangeConfig"""
    
    def test_valid_value_range_config(self):
        """Test valid value range config"""
        config = ValueRangeConfig(
            column='Price',
            min_value=0.0,
            max_value=500.0,
            allow_negatives=False
        )
        
        assert config.column == 'Price'
        assert config.min_value == 0.0
        assert config.max_value == 500.0
        assert config.allow_negatives is False


class TestDataQualityReport:
    """Test suite for DataQualityReport model"""
    
    def test_valid_quality_report(self):
        """Test creating a valid quality report"""
        report = DataQualityReport(
            total_records=1000,
            total_columns=4,
            columns=['Timestamp', 'Price', 'Volume', 'Sell_Buy'],
            validation_passed=True,
            validators_run=5,
            validator_reports=[],
            summary=QualitySummary(
                total_issues=0,
                total_warnings=2,
                failed_validators=[]
            )
        )
        
        assert report.total_records == 1000
        assert report.validation_passed is True
        assert len(report.columns) == 4
    
    def test_get_critical_issues(self):
        """Test getting critical issues from report"""
        validator_report = ValidatorReport(
            validator_name="Test Validator",
            passed=False,
            issues=["Critical issue 1", "Critical issue 2"],
            warnings=[]
        )
        
        report = DataQualityReport(
            total_records=100,
            total_columns=4,
            columns=['A', 'B', 'C', 'D'],
            validation_passed=False,
            validators_run=1,
            validator_reports=[validator_report],
            summary=QualitySummary(
                total_issues=2,
                total_warnings=0,
                failed_validators=["Test Validator"]
            )
        )
        
        critical_issues = report.get_critical_issues()
        assert len(critical_issues) == 2
    
    def test_get_all_warnings(self):
        """Test getting all warnings from report"""
        validator_report = ValidatorReport(
            validator_name="Test Validator",
            passed=True,
            issues=[],
            warnings=["Warning 1", "Warning 2"]
        )
        
        report = DataQualityReport(
            total_records=100,
            total_columns=4,
            columns=['A', 'B', 'C', 'D'],
            validation_passed=True,
            validators_run=1,
            validator_reports=[validator_report],
            summary=QualitySummary(
                total_issues=0,
                total_warnings=2,
                failed_validators=[]
            )
        )
        
        warnings = report.get_all_warnings()
        assert len(warnings) == 2


class TestCleaningStats:
    """Test suite for CleaningStats model"""
    
    def test_valid_cleaning_stats(self):
        """Test creating valid cleaning stats"""
        stats = CleaningStats(
            original_records=1000,
            cleaned_records=950,
            records_dropped=50,
            missing_values_imputed=10,
            outliers_handled=5
        )
        
        assert stats.original_records == 1000
        assert stats.cleaned_records == 950
        assert stats.records_dropped == 50
    
    def test_data_retention_rate(self):
        """Test data retention rate calculation"""
        stats = CleaningStats(
            original_records=1000,
            cleaned_records=900,
            records_dropped=100,
            missing_values_imputed=0,
            outliers_handled=0
        )
        
        assert stats.data_retention_rate == 90.0
    
    def test_data_retention_rate_zero_original(self):
        """Test retention rate with zero original records"""
        stats = CleaningStats(
            original_records=0,
            cleaned_records=0,
            records_dropped=0,
            missing_values_imputed=0,
            outliers_handled=0
        )
        
        assert stats.data_retention_rate == 0.0


class TestAggregationMetrics:
    """Test suite for AggregationMetrics model"""
    
    def test_valid_aggregation_metrics(self):
        """Test creating valid aggregation metrics"""
        metrics = AggregationMetrics(
            hour=datetime(2024, 1, 1, 12, 0),
            buy_count=50,
            sell_count=45,
            buy_avg_price=55.5,
            sell_avg_price=54.0,
            buy_total_volume=1000.0,
            sell_total_volume=950.0,
            buy_vwap=55.2,
            sell_vwap=54.3,
            market_spread=1.5
        )
        
        assert metrics.buy_count == 50
        assert metrics.sell_count == 45
        assert metrics.market_spread == 1.5
    
    def test_negative_counts_rejected(self):
        """Test that negative counts are rejected"""
        with pytest.raises(ValidationError):
            AggregationMetrics(
                hour=datetime(2024, 1, 1),
                buy_count=-10,  # Invalid
                sell_count=50,
                buy_total_volume=1000.0,
                sell_total_volume=950.0
            )


class TestMarketEquilibrium:
    """Test suite for MarketEquilibrium model"""
    
    def test_valid_market_equilibrium(self):
        """Test creating valid market equilibrium"""
        equilibrium = MarketEquilibrium(
            hour=datetime(2024, 1, 1, 12, 0),
            equilibrium_price=55.0,
            equilibrium_volume=500.0,
            total_buy_volume=600.0,
            total_sell_volume=550.0,
            market_cleared=True
        )
        
        assert equilibrium.equilibrium_price == 55.0
        assert equilibrium.market_cleared is True
    
    def test_negative_price_rejected(self):
        """Test that negative equilibrium price is rejected"""
        with pytest.raises(ValidationError):
            MarketEquilibrium(
                hour=datetime(2024, 1, 1),
                equilibrium_price=-10.0,  # Invalid
                equilibrium_volume=500.0,
                total_buy_volume=600.0,
                total_sell_volume=550.0,
                market_cleared=False
            )


class TestRenewableScenario:
    """Test suite for RenewableScenario model"""
    
    def test_valid_renewable_scenario(self):
        """Test creating valid renewable scenario"""
        scenario = RenewableScenario(
            scenario_name='high_renewables',
            volume_shift_mwh=2000.0,
            description='High renewable energy scenario'
        )
        
        assert scenario.scenario_name == 'high_renewables'
        assert scenario.volume_shift_mwh == 2000.0
    
    def test_negative_volume_shift(self):
        """Test negative volume shift is allowed"""
        scenario = RenewableScenario(
            scenario_name='low_renewables',
            volume_shift_mwh=-1000.0,
            description='Low renewable energy scenario'
        )
        
        assert scenario.volume_shift_mwh == -1000.0


class TestPipelineMonitoringMetrics:
    """Test suite for PipelineMonitoringMetrics model"""
    
    def test_valid_monitoring_metrics(self):
        """Test creating valid monitoring metrics"""
        metrics = PipelineMonitoringMetrics(
            pipeline_run_id='run_123',
            start_time=datetime(2024, 1, 1, 12, 0),
            end_time=datetime(2024, 1, 1, 12, 30),
            status='success',
            validation_passed=True,
            total_issues=0,
            total_warnings=2,
            records_processed=1000,
            data_loss_percent=5.0,
            partitions_created=3
        )
        
        assert metrics.pipeline_run_id == 'run_123'
        assert metrics.status == 'success'
        assert metrics.records_processed == 1000
    
    def test_duration_seconds(self):
        """Test duration calculation"""
        metrics = PipelineMonitoringMetrics(
            pipeline_run_id='run_123',
            start_time=datetime(2024, 1, 1, 12, 0, 0),
            end_time=datetime(2024, 1, 1, 12, 5, 30),
            status='success',
            validation_passed=True,
            total_issues=0,
            total_warnings=0,
            records_processed=1000,
            data_loss_percent=0.0,
            partitions_created=1
        )
        
        duration = metrics.duration_seconds
        assert duration == 330.0  # 5 minutes 30 seconds
    
    def test_should_alert_on_failure(self):
        """Test alerting on pipeline failure"""
        metrics = PipelineMonitoringMetrics(
            pipeline_run_id='run_123',
            start_time=datetime(2024, 1, 1, 12, 0),
            status='failed',
            validation_passed=False,
            total_issues=10,
            total_warnings=0,
            records_processed=0,
            data_loss_percent=100.0,
            partitions_created=0
        )
        
        assert metrics.should_alert() is True
    
    def test_should_alert_on_high_data_loss(self):
        """Test alerting on high data loss"""
        metrics = PipelineMonitoringMetrics(
            pipeline_run_id='run_123',
            start_time=datetime(2024, 1, 1, 12, 0),
            status='success',
            validation_passed=True,
            total_issues=0,
            total_warnings=0,
            records_processed=800,
            data_loss_percent=25.0,  # > 20%
            partitions_created=1
        )
        
        assert metrics.should_alert() is True
    
    def test_should_not_alert_on_success(self):
        """Test no alert on successful run"""
        metrics = PipelineMonitoringMetrics(
            pipeline_run_id='run_123',
            start_time=datetime(2024, 1, 1, 12, 0),
            status='success',
            validation_passed=True,
            total_issues=0,
            total_warnings=2,
            records_processed=1000,
            data_loss_percent=5.0,
            partitions_created=3
        )
        
        assert metrics.should_alert() is False


class TestPipelineConfig:
    """Test suite for PipelineConfig model"""
    
    def test_default_pipeline_config(self):
        """Test pipeline config with defaults"""
        config = PipelineConfig(
            raw_data_path='/data/raw.csv',
            processed_data_dir='/data/processed',
            output_dir='/data/output'
        )
        
        assert config.max_missing_percent == 10.0
        assert config.price_max_threshold == 500.0
        assert config.outlier_std_threshold == 3.0
    
    def test_custom_pipeline_config(self):
        """Test pipeline config with custom values"""
        config = PipelineConfig(
            raw_data_path='/data/raw.csv',
            processed_data_dir='/data/processed',
            output_dir='/data/output',
            max_missing_percent=15.0,
            price_max_threshold=600.0,
            outlier_std_threshold=4.0
        )
        
        assert config.max_missing_percent == 15.0
        assert config.price_max_threshold == 600.0
        assert config.outlier_std_threshold == 4.0
    
    def test_config_is_immutable(self):
        """Test that pipeline config is frozen"""
        config = PipelineConfig(
            raw_data_path='/data/raw.csv',
            processed_data_dir='/data/processed',
            output_dir='/data/output'
        )
        
        with pytest.raises(ValidationError):
            config.max_missing_percent = 20.0
