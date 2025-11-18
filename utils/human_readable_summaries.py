"""
Human-Readable Summary Generation Utilities

This module provides functions to generate human-readable text summaries
from Pydantic models and dictionaries, making reports easier to review
without needing to parse JSON files.
"""

from typing import TextIO, Dict, Any, List
from utils.models import DataQualityReport


def write_data_quality_summary(
    report: DataQualityReport,
    output_file: TextIO,
    source_type: str = None,
    source_path: str = None
) -> None:
    """
    Generate a human-readable data quality validation summary.
    
    Args:
        report: DataQualityReport from validation
        output_file: File-like object to write to
        source_type: Optional source type for context
        source_path: Optional source path for context
    """
    f = output_file
    
    # Header
    f.write("=" * 70 + "\n")
    f.write("DATA QUALITY VALIDATION REPORT\n")
    f.write("=" * 70 + "\n\n")
    
    # Source information
    if source_type:
        f.write(f"Source Type: {source_type}\n")
    if source_path:
        f.write(f"Source Path: {source_path}\n")
    
    f.write(f"Validation Timestamp: {report.validation_timestamp.isoformat()}\n")
    f.write(f"Total Records: {report.total_records:,}\n")
    f.write(f"Total Columns: {report.total_columns}\n")
    f.write(f"Validators Run: {report.validators_run}\n")
    f.write(f"Status: {'✓ PASSED' if report.validation_passed else '✗ FAILED'}\n")
    f.write("\n")
    
    # Summary section
    f.write("SUMMARY\n")
    f.write("-" * 70 + "\n")
    f.write(f"Total Issues: {report.summary.total_issues}\n")
    f.write(f"Total Warnings: {report.summary.total_warnings}\n")
    
    if report.summary.failed_validators:
        f.write(f"Failed Validators: {', '.join(report.summary.failed_validators)}\n")
    f.write("\n")
    
    # Validator details
    f.write("VALIDATOR DETAILS\n")
    f.write("=" * 70 + "\n\n")
    
    for validator_report in report.validator_reports:
        status_icon = "✓" if validator_report.passed else "✗"
        f.write(f"{status_icon} {validator_report.validator_name}\n")
        f.write("-" * 70 + "\n")
        
        # Issues
        if validator_report.issues:
            f.write("  Issues:\n")
            for issue in validator_report.issues:
                f.write(f"    ❌ {issue}\n")
        
        # Warnings
        if validator_report.warnings:
            f.write("  Warnings:\n")
            for warning in validator_report.warnings:
                f.write(f"    ⚠️  {warning}\n")
        
        # Missing value statistics
        if 'missing_stats' in validator_report.metadata and validator_report.metadata['missing_stats']:
            f.write("  Missing Value Statistics:\n")
            for field, stats in validator_report.metadata['missing_stats'].items():
                f.write(f"    - {field}: {stats['count']} ({stats['percentage']}%)\n")
        
        # Outlier statistics
        if 'outlier_count' in validator_report.metadata and validator_report.metadata['outlier_count'] > 0:
            f.write(f"  Outliers Detected: {validator_report.metadata['outlier_count']}\n")
            if 'stats' in validator_report.metadata:
                stats = validator_report.metadata['stats']
                f.write(f"    Mean: {stats.get('mean', 'N/A'):.2f}\n")
                f.write(f"    Std Dev: {stats.get('std', 'N/A'):.2f}\n")
                f.write(f"    Min: {stats.get('min', 'N/A'):.2f}, Max: {stats.get('max', 'N/A'):.2f}\n")
        
        # Value distribution
        if 'value_counts' in validator_report.metadata and validator_report.metadata['value_counts']:
            f.write("  Value Distribution:\n")
            for value, count in list(validator_report.metadata['value_counts'].items())[:5]:
                f.write(f"    - {value}: {count}\n")
        
        # Date range information
        if 'date_range' in validator_report.metadata:
            dr = validator_report.metadata['date_range']
            f.write(f"  Date Range: {dr['start']} to {dr['end']} ({dr['days_covered']} days)\n")
        
        f.write("\n")


def write_monitoring_summary(
    monitoring_results: Dict[str, Any],
    output_file: TextIO,
    summary_statistics: Dict[str, Any] = None
) -> None:
    """
    Generate a human-readable pipeline monitoring summary.
    
    Args:
        monitoring_results: Dictionary containing monitoring check results
        output_file: File-like object to write to
        summary_statistics: Optional summary statistics to include
    """
    f = output_file
    
    # Header
    f.write("=" * 80 + "\n")
    f.write("PIPELINE MONITORING & HEALTH REPORT\n")
    f.write("=" * 80 + "\n\n")
    f.write(f"Pipeline Status: {monitoring_results['pipeline_status']}\n")
    f.write(f"Report Timestamp: {monitoring_results['timestamp']}\n\n")
    
    # Pipeline metadata
    f.write("PIPELINE METADATA\n")
    f.write("-" * 80 + "\n")
    for key, value in monitoring_results['pipeline_metadata'].items():
        if isinstance(value, float):
            f.write(f"{key.replace('_', ' ').title()}: {value:.2f}\n")
        else:
            f.write(f"{key.replace('_', ' ').title()}: {value:,}\n")
    f.write("\n")
    
    # Quality checks performed
    f.write("QUALITY CHECKS PERFORMED\n")
    f.write("-" * 80 + "\n")
    for check in monitoring_results['checks_performed']:
        status_icon = "✓" if check['status'] == 'PASSED' else ("⚠" if check['status'] == 'WARNING' else "✗")
        f.write(f"{status_icon} {check['check']}: {check['status']}\n")
        for key, value in check.items():
            if key not in ['check', 'status']:
                if isinstance(value, float):
                    f.write(f"  - {key}: {value:.2f}\n")
                elif isinstance(value, (int, bool)):
                    f.write(f"  - {key}: {value}\n")
                else:
                    f.write(f"  - {key}: {value}\n")
        f.write("\n")
    
    # Errors
    if monitoring_results['errors']:
        f.write("ERRORS\n")
        f.write("-" * 80 + "\n")
        for error in monitoring_results['errors']:
            f.write(f"✗ {error}\n")
        f.write("\n")
    
    # Warnings
    if monitoring_results['warnings']:
        f.write("WARNINGS\n")
        f.write("-" * 80 + "\n")
        for warning in monitoring_results['warnings']:
            f.write(f"⚠ {warning}\n")
        f.write("\n")
    
    # Summary statistics
    if summary_statistics:
        f.write("SUMMARY STATISTICS\n")
        f.write("-" * 80 + "\n")
        f.write(f"Total Hours Analyzed: {summary_statistics['total_hours_analyzed']}\n")
        f.write(f"Date Range: {summary_statistics['date_range']['start']} to {summary_statistics['date_range']['end']}\n")
        f.write(f"Average Equilibrium Price: {summary_statistics['overall_statistics']['avg_equilibrium_price']:.2f} €/MWh\n")
        f.write(f"Average Market Spread: {summary_statistics['overall_statistics']['avg_market_spread']:.2f} €/MWh\n")
        f.write(f"Renewable Impact (High): {summary_statistics['renewable_impact']['avg_price_decrease_high_renewables']:.2f} €/MWh\n")
        f.write(f"Renewable Impact (Low): {summary_statistics['renewable_impact']['avg_price_increase_low_renewables']:.2f} €/MWh\n")


def write_cleaning_summary(
    cleaning_metadata: Dict[str, Any],
    output_file: TextIO
) -> None:
    """
    Generate a human-readable data cleaning summary.
    
    Args:
        cleaning_metadata: Dictionary containing cleaning metadata
        output_file: File-like object to write to
    """
    f = output_file
    
    f.write("=" * 70 + "\n")
    f.write("DATA CLEANING SUMMARY\n")
    f.write("=" * 70 + "\n\n")
    
    f.write(f"Timestamp: {cleaning_metadata.get('timestamp', 'N/A')}\n")
    f.write(f"Initial Records: {cleaning_metadata.get('initial_records', 0):,}\n")
    f.write(f"Final Records: {cleaning_metadata.get('final_records', 0):,}\n")
    f.write(f"Records Removed: {cleaning_metadata.get('records_removed', 0):,}\n")
    
    initial = cleaning_metadata.get('initial_records', 0)
    final = cleaning_metadata.get('final_records', 0)
    retention_rate = (final / initial * 100) if initial > 0 else 0
    f.write(f"Data Retention Rate: {retention_rate:.2f}%\n\n")
    
    if 'cleaning_steps' in cleaning_metadata:
        f.write("CLEANING STEPS\n")
        f.write("-" * 70 + "\n")
        for i, step in enumerate(cleaning_metadata['cleaning_steps'], 1):
            f.write(f"{i}. {step}\n")
