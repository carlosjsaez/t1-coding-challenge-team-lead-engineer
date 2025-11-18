# Testing Guide

Comprehensive test suite for the Terra One Energy Data Pipeline project using pytest framework with mocks.

## Test Structure

```
tests/
├── __init__.py
├── conftest.py                 # Shared fixtures and configuration
├── unit/                       # Unit tests for individual components
│   ├── __init__.py
│   ├── test_data_loaders.py   # Tests for data loader classes
│   ├── test_data_validators.py # Tests for validator classes
│   ├── test_config.py          # Tests for configuration module
│   └── test_models.py          # Tests for Pydantic models
├── integration/                # Integration tests for DAG tasks
│   ├── __init__.py
│   └── test_dag_tasks.py       # Tests for Airflow DAG tasks
└── fixtures/                   # Test data files (if needed)
```

## Running Tests

### Run All Tests
```bash
pytest
```

### Run Specific Test Categories
```bash
# Unit tests only
pytest tests/unit/

# Integration tests only
pytest tests/integration/

# Specific test file
pytest tests/unit/test_data_loaders.py

# Specific test class
pytest tests/unit/test_data_loaders.py::TestCSVDataLoader

# Specific test method
pytest tests/unit/test_data_loaders.py::TestCSVDataLoader::test_csv_loader_load_success
```

### Run Tests with Markers
```bash
# Run only unit tests
pytest -m unit

# Run only integration tests
pytest -m integration

# Skip slow tests
pytest -m "not slow"
```

### Run Tests with Coverage
```bash
# Generate coverage report
pytest --cov=utils --cov=dags --cov-report=html

# View coverage report
open htmlcov/index.html
```

### Verbose Output
```bash
# Show detailed test output
pytest -v

# Show extra verbose output with prints
pytest -vv -s
```

## Test Coverage

The test suite covers:

### Unit Tests

#### Data Loaders (`test_data_loaders.py`)
- ✅ CSVDataLoader: initialization, validation, loading, metadata
- ✅ ParquetDataLoader: initialization, validation, loading
- ✅ DataFrameLoader: initialization, validation, data copying
- ✅ APIDataLoader: initialization, authentication, API calls with mocks
- ✅ DatabaseLoader: initialization, connection validation (mocked)
- ✅ S3DataLoader: initialization, format detection
- ✅ Factory function: auto-detection, type-specific creation

#### Data Validators (`test_data_validators.py`)
- ✅ MissingValueValidator: threshold checking, critical fields
- ✅ DataTypeValidator: type checking, conversion
- ✅ ValueRangeValidator: min/max bounds, negative value handling
- ✅ OutlierValidator: statistical outlier detection
- ✅ CategoricalValueValidator: valid values, case sensitivity
- ✅ TimestampValidator: gap detection, consistency checks
- ✅ DataQualityValidator: orchestration, report generation

#### Configuration (`test_config.py`)
- ✅ DataSourceType enum
- ✅ PipelineRuntimeConfig: initialization, validation
- ✅ Config from Airflow context: priority order, variables
- ✅ Config from environment: environment variables
- ✅ Example configurations

#### Pydantic Models (`test_models.py`)
- ✅ EnergyBidRecord: validation, business rules
- ✅ LoaderConfig: immutability, defaults
- ✅ Validator configs: threshold validation
- ✅ DataQualityReport: report structure, utility methods
- ✅ CleaningStats: calculations, properties
- ✅ AggregationMetrics: validation
- ✅ MarketEquilibrium: validation
- ✅ RenewableScenario: scenario validation
- ✅ PipelineMonitoringMetrics: alerting logic, duration calculation
- ✅ PipelineConfig: immutability, defaults

### Integration Tests

#### DAG Tasks (`test_dag_tasks.py`)
- ✅ validate_data_quality: success and failure scenarios
- ✅ clean_and_standardize_data: cleaning logic, missing value handling
- ✅ partition_and_store_data: partitioning by day
- ✅ calculate_hourly_aggregations: aggregation calculations
- ✅ simulate_market_clearing: market clearing logic
- ✅ renewable_impact_analysis: scenario analysis
- ✅ generate_final_summary: summary generation
- ✅ setup_monitoring: monitoring metrics
- ✅ DAG structure: task existence, dependencies, parameters

## Fixtures

Common fixtures available in `conftest.py`:

### Data Fixtures
- `sample_energy_data`: Clean energy data for testing
- `sample_energy_data_with_issues`: Data with quality issues
- `sample_buy_orders`: Buy orders for market clearing
- `sample_sell_orders`: Sell orders for market clearing
- `large_energy_dataset`: 10,000 records for performance testing

### File Fixtures
- `temp_csv_file`: Temporary CSV file with sample data
- `temp_parquet_file`: Temporary Parquet file with sample data
- `temp_output_dir`: Temporary output directory
- `temp_processed_dir`: Temporary processed data directory

### Mock Fixtures
- `mock_airflow_context`: Mock Airflow task context
- `mock_pipeline_config`: Mock pipeline configuration
- `mock_api_response`: Mock API JSON response

### Auto Fixtures
- `reset_environment`: Automatically resets environment variables

## Mocking Strategies

### External Services
```python
@patch('requests.get')
def test_api_loading(mock_get):
    mock_response = Mock()
    mock_response.status_code = 200
    mock_response.json.return_value = {'data': [...]}
    mock_get.return_value = mock_response
    
    # Test code here
```

### Airflow Components
```python
@patch('airflow.models.Variable.get')
@patch('airflow.hooks.base.BaseHook.get_connection')
def test_with_airflow(mock_connection, mock_variable):
    mock_variable.return_value = 'test_value'
    mock_connection.return_value = Mock()
    
    # Test code here
```

### File System
```python
def test_file_operations(tmp_path):
    # tmp_path is a pytest fixture providing temporary directory
    test_file = tmp_path / "test.csv"
    test_file.write_text("data")
    
    # Test code here
```

## Best Practices

### Test Organization
- One test class per component class
- Descriptive test method names starting with `test_`
- Group related tests in the same class
- Use fixtures for shared setup

### Assertions
```python
# Good: Specific assertions
assert config.source_type == DataSourceType.CSV
assert len(df) == 100
assert 'Price' in df.columns

# Avoid: Generic assertions
assert result
assert data
```

### Test Independence
- Each test should be independent
- Use fixtures for setup/teardown
- Don't rely on test execution order
- Clean up resources (use tmp_path, not fixed paths)

### Mocking
- Mock external dependencies (APIs, databases, file system)
- Don't mock the code you're testing
- Use specific mocks, not broad patches
- Verify mock calls when appropriate

### Coverage Goals
- Aim for >80% code coverage
- Focus on critical paths and edge cases
- Test both success and failure scenarios
- Test validation and error handling

## Continuous Integration

Tests can be integrated into CI/CD pipelines:

```yaml
# Example GitHub Actions workflow
- name: Run tests
  run: |
    pip install -r requirements.txt
    pytest --cov=utils --cov=dags --cov-report=xml

- name: Upload coverage
  uses: codecov/codecov-action@v3
```

## Troubleshooting

### Import Errors
If you see import errors:
```bash
# Ensure utils is in Python path
export PYTHONPATH="${PYTHONPATH}:$(pwd)"
pytest
```

### Fixture Not Found
Ensure `conftest.py` is in the correct location and fixtures are properly defined.

### Airflow Dependencies
Some tests require Airflow mocking. Use `@pytest.mark.requires_airflow` to mark them.

### Slow Tests
Mark slow tests and skip them during development:
```python
@pytest.mark.slow
def test_large_dataset():
    pass

# Skip slow tests
pytest -m "not slow"
```

## Writing New Tests

### Template for Unit Tests
```python
class TestMyComponent:
    """Test suite for MyComponent"""
    
    def test_initialization(self):
        """Test component initialization"""
        component = MyComponent(param="value")
        assert component.param == "value"
    
    def test_main_functionality(self):
        """Test main component behavior"""
        component = MyComponent()
        result = component.process()
        assert result is not None
    
    def test_error_handling(self):
        """Test error handling"""
        component = MyComponent()
        with pytest.raises(ValueError):
            component.process(invalid_input)
```

### Template for Integration Tests
```python
@patch('external.dependency')
def test_task_integration(mock_dependency, fixture_data):
    """Test task with mocked dependencies"""
    mock_dependency.return_value = "mocked_value"
    
    result = task_function(**context)
    
    assert result['status'] == 'success'
    mock_dependency.assert_called_once()
```

## Additional Resources

- [Pytest Documentation](https://docs.pytest.org/)
- [pytest-mock Documentation](https://pytest-mock.readthedocs.io/)
- [Python unittest.mock](https://docs.python.org/3/library/unittest.mock.html)
- [Pydantic Testing](https://docs.pydantic.dev/latest/concepts/validation_errors/)
