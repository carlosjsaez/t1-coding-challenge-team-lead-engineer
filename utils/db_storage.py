"""
Database storage utilities for energy data pipeline.
Stores processed energy data in PostgreSQL for Grafana visualization.
"""

import logging
from typing import Optional
import pandas as pd
from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine

logger = logging.getLogger(__name__)


def get_postgres_engine(
    host: str = "postgres",
    port: int = 5432,
    database: str = "airflow",
    user: str = "airflow",
    password: str = "airflow"
) -> Engine:
    """
    Create SQLAlchemy engine for PostgreSQL connection.
    
    Args:
        host: PostgreSQL host
        port: PostgreSQL port
        database: Database name
        user: Username
        password: Password
        
    Returns:
        SQLAlchemy Engine instance
    """
    connection_string = f"postgresql://{user}:{password}@{host}:{port}/{database}"
    engine = create_engine(connection_string)
    return engine


def create_energy_tables(engine: Engine) -> None:
    """
    Create tables for storing energy data if they don't exist.
    
    Tables:
    - energy_data_raw: Raw cleaned data with timestamps
    - energy_data_hourly: Hourly aggregations
    - energy_market_equilibrium: Market clearing results
    - energy_renewable_scenarios: Renewable impact scenarios
    """
    
    # Raw energy data table
    create_raw_table = """
    CREATE TABLE IF NOT EXISTS energy_data_raw (
        id SERIAL PRIMARY KEY,
        timestamp TIMESTAMP WITH TIME ZONE NOT NULL,
        date DATE NOT NULL,
        price NUMERIC(10, 2) NOT NULL,
        volume NUMERIC(12, 2) NOT NULL,
        sell_buy VARCHAR(10) NOT NULL,
        partition_date DATE,
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        CONSTRAINT check_sell_buy CHECK (sell_buy IN ('BUY', 'SELL'))
    );
    
    CREATE INDEX IF NOT EXISTS idx_energy_raw_timestamp ON energy_data_raw(timestamp);
    CREATE INDEX IF NOT EXISTS idx_energy_raw_date ON energy_data_raw(date);
    CREATE INDEX IF NOT EXISTS idx_energy_raw_sell_buy ON energy_data_raw(sell_buy);
    """
    
    # Hourly aggregations table
    create_hourly_table = """
    CREATE TABLE IF NOT EXISTS energy_data_hourly (
        id SERIAL PRIMARY KEY,
        hour TIMESTAMP WITH TIME ZONE NOT NULL UNIQUE,
        date DATE NOT NULL,
        buy_count INTEGER,
        sell_count INTEGER,
        buy_avg_price NUMERIC(10, 2),
        sell_avg_price NUMERIC(10, 2),
        buy_total_volume NUMERIC(12, 2),
        sell_total_volume NUMERIC(12, 2),
        buy_vwap NUMERIC(10, 2),
        sell_vwap NUMERIC(10, 2),
        buy_min_price NUMERIC(10, 2),
        buy_max_price NUMERIC(10, 2),
        sell_min_price NUMERIC(10, 2),
        sell_max_price NUMERIC(10, 2),
        market_spread NUMERIC(10, 2),
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );
    
    CREATE INDEX IF NOT EXISTS idx_energy_hourly_hour ON energy_data_hourly(hour);
    CREATE INDEX IF NOT EXISTS idx_energy_hourly_date ON energy_data_hourly(date);
    """
    
    # Market equilibrium table
    create_equilibrium_table = """
    CREATE TABLE IF NOT EXISTS energy_market_equilibrium (
        id SERIAL PRIMARY KEY,
        hour TIMESTAMP WITH TIME ZONE NOT NULL UNIQUE,
        date DATE NOT NULL,
        equilibrium_price NUMERIC(10, 2),
        equilibrium_volume NUMERIC(12, 2),
        total_buy_orders INTEGER,
        total_sell_orders INTEGER,
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );
    
    CREATE INDEX IF NOT EXISTS idx_energy_equilibrium_hour ON energy_market_equilibrium(hour);
    CREATE INDEX IF NOT EXISTS idx_energy_equilibrium_date ON energy_market_equilibrium(date);
    """
    
    # Renewable scenarios table
    create_scenarios_table = """
    CREATE TABLE IF NOT EXISTS energy_renewable_scenarios (
        id SERIAL PRIMARY KEY,
        hour TIMESTAMP WITH TIME ZONE NOT NULL UNIQUE,
        date DATE NOT NULL,
        baseline_equilibrium_price NUMERIC(10, 2),
        high_renewable_equilibrium_price NUMERIC(10, 2),
        low_renewable_equilibrium_price NUMERIC(10, 2),
        high_renewable_impact NUMERIC(10, 2),
        low_renewable_impact NUMERIC(10, 2),
        high_renewable_volume_shift NUMERIC(12, 2),
        low_renewable_volume_shift NUMERIC(12, 2),
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );
    
    CREATE INDEX IF NOT EXISTS idx_energy_scenarios_hour ON energy_renewable_scenarios(hour);
    CREATE INDEX IF NOT EXISTS idx_energy_scenarios_date ON energy_renewable_scenarios(date);
    """
    
    # Execute table creation
    with engine.connect() as conn:
        conn.execute(text(create_raw_table))
        conn.execute(text(create_hourly_table))
        conn.execute(text(create_equilibrium_table))
        conn.execute(text(create_scenarios_table))
        conn.commit()
    
    logger.info("Energy data tables created successfully")


def store_raw_energy_data(
    df: pd.DataFrame,
    engine: Engine,
    partition_date: Optional[str] = None,
    if_exists: str = 'append'
) -> int:
    """
    Store raw energy data in PostgreSQL.
    
    Args:
        df: DataFrame with columns: Timestamp, Price, Volume, Sell_Buy
        engine: SQLAlchemy engine
        partition_date: Optional partition date for tracking
        if_exists: How to behave if table exists ('append', 'replace', 'fail')
        
    Returns:
        Number of rows inserted
    """
    df_copy = df.copy()
    
    # Ensure proper column names (lowercase for PostgreSQL)
    df_copy.columns = [col.lower() for col in df_copy.columns]
    
    # Add date column if not present
    if 'date' not in df_copy.columns:
        df_copy['date'] = pd.to_datetime(df_copy['timestamp']).dt.date
    
    # Add partition_date if provided
    if partition_date:
        df_copy['partition_date'] = partition_date
    
    # Write to database
    rows_inserted = df_copy.to_sql(
        'energy_data_raw',
        engine,
        if_exists=if_exists,
        index=False,
        method='multi',
        chunksize=1000
    )
    
    logger.info(f"Stored {len(df_copy)} raw energy records in PostgreSQL")
    return len(df_copy)


def store_hourly_aggregations(
    df: pd.DataFrame,
    engine: Engine,
    if_exists: str = 'append'
) -> int:
    """
    Store hourly aggregation data in PostgreSQL.
    
    Args:
        df: DataFrame with hourly aggregation columns
        engine: SQLAlchemy engine
        if_exists: How to behave if table exists
        
    Returns:
        Number of rows inserted
    """
    df_copy = df.copy()
    
    # Ensure proper column names
    df_copy.columns = [col.lower() for col in df_copy.columns]
    
    # Write to database
    rows_inserted = df_copy.to_sql(
        'energy_data_hourly',
        engine,
        if_exists=if_exists,
        index=False,
        method='multi',
        chunksize=1000
    )
    
    logger.info(f"Stored {len(df_copy)} hourly aggregation records in PostgreSQL")
    return len(df_copy)


def store_market_equilibrium(
    df: pd.DataFrame,
    engine: Engine,
    if_exists: str = 'append'
) -> int:
    """
    Store market equilibrium data in PostgreSQL.
    
    Args:
        df: DataFrame with equilibrium data
        engine: SQLAlchemy engine
        if_exists: How to behave if table exists
        
    Returns:
        Number of rows inserted
    """
    df_copy = df.copy()
    
    # Ensure proper column names
    df_copy.columns = [col.lower() for col in df_copy.columns]
    
    # Write to database
    rows_inserted = df_copy.to_sql(
        'energy_market_equilibrium',
        engine,
        if_exists=if_exists,
        index=False,
        method='multi',
        chunksize=1000
    )
    
    logger.info(f"Stored {len(df_copy)} market equilibrium records in PostgreSQL")
    return len(df_copy)


def store_renewable_scenarios(
    df: pd.DataFrame,
    engine: Engine,
    if_exists: str = 'append'
) -> int:
    """
    Store renewable scenario data in PostgreSQL.
    
    Args:
        df: DataFrame with renewable scenario data
        engine: SQLAlchemy engine
        if_exists: How to behave if table exists
        
    Returns:
        Number of rows inserted
    """
    df_copy = df.copy()
    
    # Ensure proper column names
    df_copy.columns = [col.lower() for col in df_copy.columns]
    
    # Write to database
    rows_inserted = df_copy.to_sql(
        'energy_renewable_scenarios',
        engine,
        if_exists=if_exists,
        index=False,
        method='multi',
        chunksize=1000
    )
    
    logger.info(f"Stored {len(df_copy)} renewable scenario records in PostgreSQL")
    return len(df_copy)


def clear_energy_data(engine: Engine, table_name: Optional[str] = None) -> None:
    """
    Clear energy data from tables.
    
    Args:
        engine: SQLAlchemy engine
        table_name: Specific table to clear, or None to clear all
    """
    tables = [
        'energy_data_raw',
        'energy_data_hourly',
        'energy_market_equilibrium',
        'energy_renewable_scenarios'
    ]
    
    if table_name:
        tables = [table_name] if table_name in tables else []
    
    with engine.connect() as conn:
        for table in tables:
            conn.execute(text(f"TRUNCATE TABLE {table} CASCADE"))
            logger.info(f"Cleared table: {table}")
        conn.commit()
