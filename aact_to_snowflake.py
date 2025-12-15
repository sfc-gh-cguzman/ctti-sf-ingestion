#!/usr/bin/env python3
"""
AACT (Clinical Trials) to Snowflake - Automated Daily Ingestion
================================================================

This script connects to the AACT PostgreSQL database and ingests data into Snowflake.
The AACT database is a free, publicly accessible PostgreSQL database maintained by CTTI
that contains all data from ClinicalTrials.gov, updated daily.

AACT Connection Info (Public Read-Only):
- Host: aact-db.ctti-clinicaltrials.org
- Port: 5432
- Database: aact
- Username: (check aact.ctti-clinicaltrials.org for current credentials)
- Password: (check aact.ctti-clinicaltrials.org for current credentials)
"""

import logging
import sys
from datetime import datetime
from typing import List, Dict, Any

import pandas as pd
import psycopg2
import snowflake.connector
from snowflake.connector.pandas_tools import write_pandas
import toml

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class AACTConfig:
    """Configuration for AACT database connection."""
    
    # Public AACT PostgreSQL connection (read-only)
    # Get current credentials from: https://aact.ctti-clinicaltrials.org/connect
    HOST = "aact-db.ctti-clinicaltrials.org"
    PORT = 5432
    DATABASE = "aact"
    
    # Core tables to ingest (most commonly used)
    CORE_TABLES = [
        'studies',              # Main study information
        'sponsors',             # Study sponsors
        'brief_summaries',      # Study summaries
        'detailed_descriptions',# Detailed study descriptions
        'eligibilities',        # Eligibility criteria
        'interventions',        # Study interventions
        'outcomes',             # Study outcomes
        'conditions',           # Medical conditions
        'facilities',           # Study locations
        'countries',            # Study countries
        'design_groups',        # Study design groups
        'keywords',             # Study keywords
        'id_information',       # Study identifiers
        'overall_officials',    # Study officials
        'responsible_parties',  # Responsible parties
        'study_references',     # Study references
    ]
    
    # Additional tables (uncomment if needed)
    ADDITIONAL_TABLES = [
        'baseline_measurements',
        'browse_conditions',
        'browse_interventions',
        'calculated_values',
        'central_contacts',
        'design_outcomes',
        'documents',
        'drop_withdrawals',
        'facility_contacts',
        'facility_investigators',
        'ipd_information_types',
        'links',
        'milestones',
        'outcome_analyses',
        'outcome_counts',
        'outcome_measurements',
        'participant_flows',
        'pending_results',
        'reported_events',
        'result_contacts',
        'result_groups',
        'search_results',
        'study_searches',
    ]


class AACTToSnowflake:
    """Handles ingestion of AACT data into Snowflake."""
    
    def __init__(self, config_path: str = "config.toml"):
        """Initialize with configuration."""
        self.config = self._load_config(config_path)
        self.aact_conn = None
        self.sf_conn = None
        self.chunk_size = 100000 #50000  # Default chunk size for streaming
        
    def _load_config(self, config_path: str) -> Dict[str, Any]:
        """Load configuration from TOML file."""
        try:
            with open(config_path, 'r') as f:
                config = toml.load(f)
            logger.info(f"Configuration loaded from {config_path}")
            return config
        except FileNotFoundError:
            logger.error(f"Config file not found: {config_path}")
            logger.info("Please create config.toml from config_template.toml")
            sys.exit(1)
    
    def connect_aact(self) -> psycopg2.extensions.connection:
        """Connect to AACT PostgreSQL database with optimized settings."""
        try:
            aact_config = self.config['aact']
            self.aact_conn = psycopg2.connect(
                host=aact_config.get('host', AACTConfig.HOST),
                port=aact_config.get('port', AACTConfig.PORT),
                database=aact_config.get('database', AACTConfig.DATABASE),
                user=aact_config['user'],
                password=aact_config['password'],
                # Connection optimizations
                keepalives=1,
                keepalives_idle=30,
                keepalives_interval=10,
                keepalives_count=5,
                connect_timeout=30
            )
            # Set session parameters for read-only operations
            cursor = self.aact_conn.cursor()
            cursor.execute("SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY")
            cursor.execute("SET work_mem = '256MB'")  # Optimize for large queries
            cursor.close()
            
            logger.info("✓ Connected to AACT PostgreSQL database (optimized)")
            return self.aact_conn
        except Exception as e:
            logger.error(f"Failed to connect to AACT database: {e}")
            raise
    
    def connect_snowflake(self) -> snowflake.connector.SnowflakeConnection:
        """Connect to Snowflake."""
        try:
            sf_config = self.config['snowflake']
            self.sf_conn = snowflake.connector.connect(
                account=sf_config['account'],
                user=sf_config['user'],
                password=sf_config['password'],
                warehouse=sf_config.get('warehouse', 'COMPUTE_WH'),
                database=sf_config.get('database', 'CLINICAL_TRIALS'),
                schema=sf_config.get('schema', 'AACT'),
                role=sf_config.get('role')
            )
            logger.info("✓ Connected to Snowflake")
            return self.sf_conn
        except Exception as e:
            logger.error(f"Failed to connect to Snowflake: {e}")
            raise
    
    def setup_snowflake_database(self):
        """Create database and schema if they don't exist."""
        sf_config = self.config['snowflake']
        database = sf_config.get('database', 'CLINICAL_TRIALS')
        schema = sf_config.get('schema', 'AACT')
        
        cursor = self.sf_conn.cursor()
        try:
            # Create database
            cursor.execute(f"CREATE DATABASE IF NOT EXISTS {database}")
            logger.info(f"✓ Database {database} ready")
            
            # Create schema
            cursor.execute(f"CREATE SCHEMA IF NOT EXISTS {database}.{schema}")
            logger.info(f"✓ Schema {database}.{schema} ready")
            
            # Use the database and schema
            cursor.execute(f"USE DATABASE {database}")
            cursor.execute(f"USE SCHEMA {schema}")
            
        finally:
            cursor.close()
    
    def get_table_row_count(self, table_name: str) -> int:
        """Get row count from AACT table."""
        cursor = self.aact_conn.cursor()
        try:
            cursor.execute(f"SELECT COUNT(*) FROM ctgov.{table_name}")
            count = cursor.fetchone()[0]
            return count
        finally:
            cursor.close()
    
    def extract_table_data(self, table_name: str, 
                          chunk_size: int = None) -> pd.DataFrame:
        """Extract data from AACT table using server-side cursor for memory efficiency."""
        if chunk_size is None:
            chunk_size = self.chunk_size
        
        logger.info(f"Extracting data from {table_name}...")
        
        # AACT tables are in the 'ctgov' schema
        query = f"SELECT * FROM ctgov.{table_name}"
        
        try:
            # Get row count first (reuses connection)
            row_count = self.get_table_row_count(table_name)
            logger.info(f"  Table {table_name} has {row_count:,} rows")
            
            # Use server-side cursor for efficient streaming
            # This prevents loading entire table into memory at once
            cursor_name = f"cursor_{table_name}_{id(self)}"
            
            # Read data in chunks using server-side cursor
            # pandas read_sql with chunksize automatically uses server-side cursor
            if row_count > chunk_size:
                chunks = []
                for i, chunk in enumerate(pd.read_sql(
                    query, 
                    self.aact_conn, 
                    chunksize=chunk_size
                ), 1):
                    chunks.append(chunk)
                    logger.info(f"  Loaded chunk {i}: {len(chunk):,} rows "
                              f"(total: {sum(len(c) for c in chunks):,})")
                df = pd.concat(chunks, ignore_index=True)
            else:
                df = pd.read_sql(query, self.aact_conn)
            
            logger.info(f"✓ Extracted {len(df):,} rows from {table_name}")
            return df
            
        except Exception as e:
            logger.error(f"Failed to extract {table_name}: {e}")
            raise
    
    def load_to_snowflake(self, df: pd.DataFrame, table_name: str, 
                         mode: str = 'replace'):
        """Load DataFrame to Snowflake table.
        
        Args:
            df: DataFrame to load
            table_name: Target table name
            mode: 'replace' (truncate and load) or 'append' (incremental)
        """
        if df.empty:
            logger.warning(f"Skipping {table_name} - no data to load")
            return
        
        logger.info(f"Loading {len(df):,} rows to Snowflake table {table_name}...")
        
        try:
            # Convert column names to uppercase for Snowflake convention
            df.columns = [col.upper() for col in df.columns]
            
            # Truncate table if replace mode
            if mode == 'replace':
                cursor = self.sf_conn.cursor()
                try:
                    cursor.execute(f"DROP TABLE IF EXISTS {table_name}")
                    logger.info(f"  Dropped existing table {table_name}")
                finally:
                    cursor.close()
            
            # Use write_pandas for efficient bulk loading
            success, nchunks, nrows, _ = write_pandas(
                conn=self.sf_conn,
                df=df,
                table_name=table_name.upper(),
                auto_create_table=True,
                overwrite=(mode == 'replace'),
                quote_identifiers=False
            )
            
            if success:
                logger.info(f"✓ Loaded {nrows:,} rows to {table_name} "
                          f"({nchunks} chunks)")
            else:
                logger.error(f"Failed to load {table_name}")
                
        except Exception as e:
            logger.error(f"Error loading {table_name} to Snowflake: {e}")
            raise
    
    def ingest_table(self, table_name: str, mode: str = 'replace', 
                    streaming: bool = False):
        """Extract from AACT and load to Snowflake.
        
        Args:
            table_name: Table to ingest
            mode: 'replace' or 'append'
            streaming: If True, use memory-efficient streaming (recommended for large tables)
        """
        start_time = datetime.now()
        logger.info(f"\n{'='*60}")
        logger.info(f"Processing table: {table_name} (streaming={streaming})")
        logger.info(f"{'='*60}")
        
        try:
            if streaming:
                # Stream data in chunks directly to Snowflake
                self.ingest_table_streaming(table_name, mode)
            else:
                # Traditional: load full table to memory then to Snowflake
                df = self.extract_table_data(table_name)
                self.load_to_snowflake(df, table_name, mode)
            
            duration = (datetime.now() - start_time).total_seconds()
            logger.info(f"✓ Completed {table_name} in {duration:.2f} seconds")
            
        except Exception as e:
            logger.error(f"Failed to process {table_name}: {e}")
            raise
    
    def ingest_table_streaming(self, table_name: str, mode: str = 'replace',
                               chunk_size: int = None):
        """Stream data from AACT to Snowflake in chunks (memory efficient).
        
        This method processes data in chunks without loading the entire table
        into memory, making it suitable for very large tables.
        """
        if chunk_size is None:
            chunk_size = self.chunk_size
        logger.info(f"Using streaming mode (chunk_size={chunk_size:,})")
        
        # Get row count
        row_count = self.get_table_row_count(table_name)
        logger.info(f"  Table {table_name} has {row_count:,} rows")
        
        query = f"SELECT * FROM ctgov.{table_name}"
        
        # Drop table if replace mode (do this once before streaming)
        if mode == 'replace':
            cursor = self.sf_conn.cursor()
            try:
                cursor.execute(f"DROP TABLE IF EXISTS {table_name.upper()}")
                logger.info(f"  Dropped existing table {table_name.upper()}")
            finally:
                cursor.close()
        
        # Stream chunks directly to Snowflake
        total_rows = 0
        for i, chunk in enumerate(pd.read_sql(
            query, 
            self.aact_conn, 
            chunksize=chunk_size
        ), 1):
            # Convert columns to uppercase
            chunk.columns = [col.upper() for col in chunk.columns]
            
            # Load chunk to Snowflake
            success, nchunks, nrows, _ = write_pandas(
                conn=self.sf_conn,
                df=chunk,
                table_name=table_name.upper(),
                auto_create_table=(i == 1),  # Create table on first chunk
                overwrite=False,  # Don't overwrite, we append each chunk
                quote_identifiers=False
            )
            
            total_rows += nrows
            logger.info(f"  Streamed chunk {i}: {nrows:,} rows "
                       f"(total: {total_rows:,}/{row_count:,})")
            
            # Clear chunk from memory
            del chunk
        
        logger.info(f"✓ Streamed {total_rows:,} rows to {table_name.upper()}")
    
    def ingest_all_tables(self, tables: List[str] = None, 
                         mode: str = 'replace',
                         streaming: bool = True,
                         streaming_threshold: int = 100000):
        """Ingest multiple tables from AACT to Snowflake.
        
        Args:
            tables: List of table names (defaults to CORE_TABLES)
            mode: 'replace' or 'append'
            streaming: Enable streaming mode for large tables
            streaming_threshold: Row count above which to use streaming
        """
        if tables is None:
            tables = AACTConfig.CORE_TABLES
        
        logger.info(f"\n{'='*60}")
        logger.info(f"Starting AACT to Snowflake Ingestion")
        logger.info(f"Tables to process: {len(tables)}")
        logger.info(f"Mode: {mode}")
        logger.info(f"Streaming: {streaming} (threshold: {streaming_threshold:,} rows)")
        logger.info(f"{'='*60}\n")
        
        start_time = datetime.now()
        success_count = 0
        failed_tables = []
        
        for table in tables:
            try:
                # Auto-detect if streaming should be used based on table size
                use_streaming = streaming
                if streaming:
                    row_count = self.get_table_row_count(table)
                    use_streaming = row_count > streaming_threshold
                    if not use_streaming:
                        logger.info(f"  {table}: {row_count:,} rows < {streaming_threshold:,}, "
                                  f"using standard mode")
                
                self.ingest_table(table, mode, streaming=use_streaming)
                success_count += 1
            except Exception as e:
                logger.error(f"Failed to ingest {table}: {e}")
                failed_tables.append(table)
                # Continue with next table
                continue
        
        duration = (datetime.now() - start_time).total_seconds()
        
        # Summary
        logger.info(f"\n{'='*60}")
        logger.info(f"Ingestion Complete!")
        logger.info(f"{'='*60}")
        logger.info(f"Total duration: {duration/60:.2f} minutes")
        logger.info(f"Successful: {success_count}/{len(tables)} tables")
        
        if failed_tables:
            logger.warning(f"Failed tables: {', '.join(failed_tables)}")
        
        logger.info(f"{'='*60}\n")
    
    def create_metadata_table(self):
        """Create a metadata table to track ingestion runs."""
        cursor = self.sf_conn.cursor()
        try:
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS AACT_INGESTION_LOG (
                    RUN_ID NUMBER AUTOINCREMENT,
                    RUN_TIMESTAMP TIMESTAMP_NTZ,
                    TABLE_NAME VARCHAR,
                    ROWS_INGESTED NUMBER,
                    STATUS VARCHAR,
                    ERROR_MESSAGE VARCHAR,
                    DURATION_SECONDS NUMBER,
                    PRIMARY KEY (RUN_ID)
                )
            """)
            logger.info("✓ Metadata table ready")
        finally:
            cursor.close()
    
    def close_connections(self):
        """Close all database connections."""
        if self.aact_conn:
            self.aact_conn.close()
            logger.info("Closed AACT connection")
        if self.sf_conn:
            self.sf_conn.close()
            logger.info("Closed Snowflake connection")


def main():
    """Main execution function."""
    import argparse
    
    parser = argparse.ArgumentParser(
        description='Ingest AACT (Clinical Trials) data into Snowflake',
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Performance Tips:
  • Streaming mode (default) uses minimal memory for large tables
  • Use --no-streaming for small tables or testing
  • Adjust --chunk-size based on network speed and table size
  • Use --streaming-threshold to control when streaming activates

Examples:
  # Standard ingestion with streaming (recommended)
  python aact_to_snowflake.py
  
  # Disable streaming for faster small table loads
  python aact_to_snowflake.py --no-streaming
  
  # Large tables with smaller chunks (slower network)
  python aact_to_snowflake.py --chunk-size 25000
  
  # Specific tables only
  python aact_to_snowflake.py --tables studies sponsors
        """
    )
    parser.add_argument(
        '--config',
        default='config.toml',
        help='Path to configuration file (default: config.toml)'
    )
    parser.add_argument(
        '--tables',
        nargs='+',
        help='Specific tables to ingest (default: all core tables)'
    )
    parser.add_argument(
        '--mode',
        choices=['replace', 'append'],
        default='replace',
        help='Load mode: replace (truncate) or append (incremental)'
    )
    parser.add_argument(
        '--include-additional',
        action='store_true',
        help='Include additional AACT tables (beyond core tables)'
    )
    parser.add_argument(
        '--streaming',
        dest='streaming',
        action='store_true',
        default=True,
        help='Enable streaming mode for memory efficiency (default: enabled)'
    )
    parser.add_argument(
        '--no-streaming',
        dest='streaming',
        action='store_false',
        help='Disable streaming mode (load full tables to memory)'
    )
    parser.add_argument(
        '--streaming-threshold',
        type=int,
        default=100000,
        metavar='ROWS',
        help='Row count threshold for using streaming (default: 100000)'
    )
    parser.add_argument(
        '--chunk-size',
        type=int,
        default=50000,
        metavar='ROWS',
        help='Chunk size for streaming mode (default: 50000)'
    )
    
    args = parser.parse_args()
    
    # Initialize ingestion
    ingestion = AACTToSnowflake(config_path=args.config)
    
    # Store chunk size for use in methods
    if hasattr(args, 'chunk_size'):
        ingestion.chunk_size = args.chunk_size
    
    try:
        # Connect to databases (single connection each, reused throughout)
        ingestion.connect_aact()
        ingestion.connect_snowflake()
        
        # Setup Snowflake database/schema
        ingestion.setup_snowflake_database()
        
        # Create metadata table
        ingestion.create_metadata_table()
        
        # Determine which tables to ingest
        if args.tables:
            tables = args.tables
        else:
            tables = AACTConfig.CORE_TABLES
            if args.include_additional:
                tables = tables + AACTConfig.ADDITIONAL_TABLES
        
        # Run ingestion with optimized settings
        ingestion.ingest_all_tables(
            tables, 
            mode=args.mode,
            streaming=args.streaming,
            streaming_threshold=args.streaming_threshold
        )
        
    except Exception as e:
        logger.error(f"Ingestion failed: {e}")
        sys.exit(1)
    finally:
        # Ensure connections are closed
        ingestion.close_connections()


if __name__ == "__main__":
    main()

