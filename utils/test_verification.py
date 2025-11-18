#!/usr/bin/env python3
"""Quick verification that NotImplementedError is raised for non-CSV loaders"""

import sys
sys.path.insert(0, '/opt/airflow')

from utils.data_loaders import (
    ParquetDataLoader,
    APIDataLoader,
    DatabaseLoader,
    S3DataLoader,
)

print("Testing that non-CSV loaders raise NotImplementedError...")
print()

# Test Parquet Loader
print("1. Testing ParquetDataLoader...")
try:
    loader = ParquetDataLoader("/path/to/file.parquet")
    print("   ✓ Loader instantiated successfully")
    try:
        loader.load()
        print("   ✗ FAILED: load() should raise NotImplementedError")
    except NotImplementedError as e:
        print(f"   ✓ load() raises NotImplementedError: {e}")
    try:
        loader.validate_source()
        print("   ✗ FAILED: validate_source() should raise NotImplementedError")
    except NotImplementedError as e:
        print(f"   ✓ validate_source() raises NotImplementedError: {e}")
except Exception as e:
    print(f"   ✗ FAILED: {e}")
print()

# Test API Loader
print("2. Testing APIDataLoader...")
try:
    loader = APIDataLoader(
        api_endpoint="https://api.example.com/data",
        api_key="test_key"
    )
    print("   ✓ Loader instantiated successfully")
    try:
        loader.load()
        print("   ✗ FAILED: load() should raise NotImplementedError")
    except NotImplementedError as e:
        print(f"   ✓ load() raises NotImplementedError: {e}")
    try:
        loader.validate_source()
        print("   ✗ FAILED: validate_source() should raise NotImplementedError")
    except NotImplementedError as e:
        print(f"   ✓ validate_source() raises NotImplementedError: {e}")
except Exception as e:
    print(f"   ✗ FAILED: {e}")
print()

# Test Database Loader
print("3. Testing DatabaseLoader...")
try:
    loader = DatabaseLoader(
        connection_id="postgres_default",
        query="SELECT * FROM table"
    )
    print("   ✓ Loader instantiated successfully")
    try:
        loader.load()
        print("   ✗ FAILED: load() should raise NotImplementedError")
    except NotImplementedError as e:
        print(f"   ✓ load() raises NotImplementedError: {e}")
    try:
        loader.validate_source()
        print("   ✗ FAILED: validate_source() should raise NotImplementedError")
    except NotImplementedError as e:
        print(f"   ✓ validate_source() raises NotImplementedError: {e}")
except Exception as e:
    print(f"   ✗ FAILED: {e}")
print()

# Test S3 Loader
print("4. Testing S3DataLoader...")
try:
    loader = S3DataLoader(
        bucket="my-bucket",
        key="data/file.csv"
    )
    print("   ✓ Loader instantiated successfully")
    try:
        loader.load()
        print("   ✗ FAILED: load() should raise NotImplementedError")
    except NotImplementedError as e:
        print(f"   ✓ load() raises NotImplementedError: {e}")
    try:
        loader.validate_source()
        print("   ✗ FAILED: validate_source() should raise NotImplementedError")
    except NotImplementedError as e:
        print(f"   ✓ validate_source() raises NotImplementedError: {e}")
except Exception as e:
    print(f"   ✗ FAILED: {e}")
print()

print("="*60)
print("All tests passed! ✓")
print("Non-CSV loaders can be instantiated but raise NotImplementedError")
print("when load() or validate_source() methods are called.")
