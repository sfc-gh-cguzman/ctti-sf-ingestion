# AACT to Snowflake Ingestion

A Python-based ETL pipeline that ingests clinical trial data from the AACT (Aggregate Analysis of ClinicalTrials.gov) PostgreSQL database into Snowflake for analytics and reporting.

## Overview

[AACT](https://aact.ctti-clinicaltrials.org/) is a free, publicly accessible PostgreSQL database maintained by CTTI (Clinical Trials Transformation Initiative) containing all data from ClinicalTrials.gov, updated daily. This tool automates the extraction and loading of AACT data into your Snowflake data warehouse.

### Key Features

- ✅ **Automated daily ingestion** from AACT PostgreSQL to Snowflake
- 🚀 **Memory-efficient streaming** for large tables (millions of rows)
- 📊 **16 core clinical trial tables** pre-configured
- 🔄 **Incremental or full-refresh** loading modes
- 📝 **Comprehensive logging** with detailed progress tracking
- ⚡ **Optimized performance** with configurable chunk sizes
- 🛡️ **Error handling** with per-table failure recovery

### Tables Included

**Core Tables:**
- `studies` - Main study information
- `sponsors` - Study sponsors
- `interventions` - Study interventions
- `conditions` - Medical conditions
- `eligibilities` - Eligibility criteria
- `facilities` - Study locations
- `outcomes` - Study outcomes
- `countries` - Study countries
- And more... (16 core tables total)

## Prerequisites

- Python 3.8+
- Access to AACT PostgreSQL database (free registration at [aact.ctti-clinicaltrials.org](https://aact.ctti-clinicaltrials.org/))
- Snowflake account with appropriate permissions
- Network connectivity to both databases

## Installation

### 1. Clone or Download the Repository

```bash
git clone <repository-url>
cd ctti-sf-ingestion
```

### 2. Create a Virtual Environment (Recommended)

```bash
# Create virtual environment
python3 -m venv venv

# Activate virtual environment
# On macOS/Linux:
source venv/bin/activate

# On Windows:
venv\Scripts\activate
```

### 3. Install Dependencies

```bash
pip install -r requirements.txt
```

Or install manually:

```bash
pip install snowflake-connector-python psycopg2-binary pandas toml pyarrow
```

## Configuration

### 1. Get AACT Credentials

Visit [https://aact.ctti-clinicaltrials.org/connect](https://aact.ctti-clinicaltrials.org/connect) to get your free read-only database credentials.

### 2. Create Configuration File

Copy the template and add your credentials:

```bash
cp config.toml config_template.toml  # Backup template
```

Edit `config.toml`:

```toml
[aact]
host = "aact-db.ctti-clinicaltrials.org"
port = 5432
database = "aact"
user = "your_aact_username"
password = "your_aact_password"

[snowflake]
account = "xy12345.us-east-1"  # Your Snowflake account
user = "your_username"
password = "your_password"
role = "SYSADMIN"
warehouse = "COMPUTE_WH"
database = "CLINICAL_TRIALS"
schema = "AACT"
```

## Usage

### Basic Commands

#### 1. Standard Ingestion (Recommended)

Ingest all core tables with default streaming settings:

```bash
python aact_to_snowflake.py
```

This will:
- Connect to AACT and Snowflake
- Create database/schema if needed
- Ingest 16 core tables using memory-efficient streaming
- Replace existing data (full refresh)

#### 2. Test with Specific Tables

Test the ingestion with a few small tables:

```bash
python aact_to_snowflake.py --tables studies sponsors conditions
```

#### 3. Disable Streaming (for Small Tables)

For faster loading of small tables:

```bash
python aact_to_snowflake.py --no-streaming
```

#### 4. Include Additional Tables

Ingest core + additional 21 tables:

```bash
python aact_to_snowflake.py --include-additional
```

### Advanced Commands

#### 5. Incremental Loading (Append Mode)

Append new data instead of replacing:

```bash
python aact_to_snowflake.py --mode append
```

#### 6. Custom Chunk Size

For slower networks or very large tables:

```bash
python aact_to_snowflake.py --chunk-size 25000
```

For faster networks:

```bash
python aact_to_snowflake.py --chunk-size 100000
```

#### 7. Adjust Streaming Threshold

Only use streaming for tables with >500K rows:

```bash
python aact_to_snowflake.py --streaming-threshold 500000
```

#### 8. Custom Configuration File

Use a different config file:

```bash
python aact_to_snowflake.py --config config_prod.toml
```

#### 9. Single Table Ingestion

Ingest just one specific table:

```bash
python aact_to_snowflake.py --tables studies
```

### Common Use Cases

#### Initial Setup & Testing

```bash
# Test connection with one small table
python aact_to_snowflake.py --tables studies --no-streaming

# Test with a few tables
python aact_to_snowflake.py --tables studies sponsors conditions
```

#### Production Daily Ingestion

```bash
# Full refresh of all core tables (recommended for daily runs)
python aact_to_snowflake.py
```

#### Large-Scale Ingestion

```bash
# All tables including additional ones
python aact_to_snowflake.py --include-additional --chunk-size 50000
```

#### Quick Re-sync Specific Tables

```bash
# Re-ingest specific tables that failed or need updating
python aact_to_snowflake.py --tables facilities interventions outcomes
```

### Monitoring & Logs

The script provides detailed logging output:

```
============================================================
Starting AACT to Snowflake Ingestion
Tables to process: 16
Mode: replace
Streaming: True (threshold: 100,000 rows)
============================================================

============================================================
Processing table: studies (streaming=True)
============================================================
  Table studies has 450,123 rows
  Streamed chunk 1: 50,000 rows (total: 50,000/450,123)
  Streamed chunk 2: 50,000 rows (total: 100,000/450,123)
  ...
✓ Streamed 450,123 rows to STUDIES
✓ Completed studies in 45.23 seconds
```

## Command-Line Options Reference

```bash
python aact_to_snowflake.py [OPTIONS]

Options:
  --config PATH            Configuration file path (default: config.toml)
  --tables TABLE [TABLE...]  Specific tables to ingest
  --mode {replace,append}  Load mode (default: replace)
  --include-additional     Include 21 additional tables beyond core 16
  --streaming              Enable streaming mode (default: enabled)
  --no-streaming           Disable streaming, load full tables to memory
  --streaming-threshold N  Row threshold for streaming (default: 100000)
  --chunk-size N           Rows per chunk in streaming mode (default: 50000)
  -h, --help              Show help message
```

## Scheduling Automated Runs

### Using Cron (Linux/macOS)

```bash
# Edit crontab
crontab -e

# Add daily run at 2 AM
0 2 * * * cd /path/to/ctti-sf-ingestion && /path/to/venv/bin/python aact_to_snowflake.py >> /var/log/aact_ingestion.log 2>&1
```

### Using Task Scheduler (Windows)

Create a batch file `run_ingestion.bat`:

```batch
@echo off
cd C:\path\to\ctti-sf-ingestion
C:\path\to\venv\Scripts\python.exe aact_to_snowflake.py
```

Schedule it using Windows Task Scheduler.

### Using Airflow

```python
from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta

default_args = {
    'owner': 'data-team',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

dag = DAG(
    'aact_to_snowflake',
    default_args=default_args,
    schedule_interval='0 2 * * *',  # Daily at 2 AM
    catchup=False
)

ingest_task = BashOperator(
    task_id='ingest_aact_data',
    bash_command='cd /path/to/ctti-sf-ingestion && source venv/bin/activate && python aact_to_snowflake.py',
    dag=dag
)
```

## Querying Data in Snowflake

Once data is loaded, query it in Snowflake:

```sql
-- Use the database and schema
USE DATABASE CLINICAL_TRIALS;
USE SCHEMA AACT;

-- Count studies
SELECT COUNT(*) FROM STUDIES;

-- Recent studies by condition
SELECT 
    s.NCT_ID,
    s.BRIEF_TITLE,
    s.START_DATE,
    s.OVERALL_STATUS,
    c.NAME as CONDITION
FROM STUDIES s
JOIN CONDITIONS c ON s.NCT_ID = c.NCT_ID
WHERE c.NAME LIKE '%Diabetes%'
ORDER BY s.START_DATE DESC
LIMIT 10;

-- Studies by sponsor type
SELECT 
    sp.AGENCY_CLASS,
    COUNT(*) as STUDY_COUNT
FROM SPONSORS sp
GROUP BY sp.AGENCY_CLASS
ORDER BY STUDY_COUNT DESC;

-- Active studies by country
SELECT 
    co.NAME as COUNTRY,
    COUNT(DISTINCT s.NCT_ID) as ACTIVE_STUDIES
FROM STUDIES s
JOIN COUNTRIES co ON s.NCT_ID = co.NCT_ID
WHERE s.OVERALL_STATUS = 'Recruiting'
GROUP BY co.NAME
ORDER BY ACTIVE_STUDIES DESC
LIMIT 20;
```

## Troubleshooting

### Connection Issues

**AACT Connection Failed:**
```bash
# Verify credentials are correct
# Check network access to aact-db.ctti-clinicaltrials.org:5432
# Get latest credentials from https://aact.ctti-clinicaltrials.org/connect
```

**Snowflake Connection Failed:**
```bash
# Verify account identifier format: account.region.cloud
# Check role permissions
# Ensure warehouse is running
```

### Memory Issues

If you encounter memory errors:

```bash
# Use streaming mode with smaller chunks
python aact_to_snowflake.py --streaming --chunk-size 25000

# Or reduce streaming threshold
python aact_to_snowflake.py --streaming-threshold 50000
```

### Slow Performance

```bash
# Increase chunk size for faster networks
python aact_to_snowflake.py --chunk-size 100000

# Use larger Snowflake warehouse (edit config.toml)
# warehouse = "LARGE_WH"
```

### Table-Specific Failures

If specific tables fail, re-run just those:

```bash
python aact_to_snowflake.py --tables failed_table1 failed_table2
```

## Performance Tips

1. **Use streaming mode** (default) for tables with >100K rows
2. **Adjust chunk size** based on network speed and table size
3. **Use a dedicated Snowflake warehouse** for ingestion
4. **Schedule during off-peak hours** to minimize impact
5. **Monitor Snowflake credits** usage during initial runs
6. **Start with core tables** before adding additional ones

## Data Freshness

- AACT is updated **daily** by CTTI
- Run this script **daily** to stay current with ClinicalTrials.gov
- Typical full refresh takes 15-45 minutes depending on configuration

## Security Notes

- **Never commit** `config.toml` with credentials to version control
- Add `config.toml` to `.gitignore`
- Use environment variables or secret managers for production
- AACT credentials are **read-only** and publicly available
- Protect your Snowflake credentials appropriately

## Project Structure

```
ctti-sf-ingestion/
├── aact_to_snowflake.py  # Main ETL script
├── config.toml           # Configuration (not in git)
├── requirements.txt      # Python dependencies
└── README.md            # This file
```

## Contributing

Contributions welcome! Areas for improvement:
- Add incremental loading by date
- Add data quality checks
- Implement change data capture (CDC)
- Add dbt models for transformations
- Create Snowflake views/reporting layer

## Resources

- [AACT Database](https://aact.ctti-clinicaltrials.org/)
- [AACT Data Dictionary](https://aact.ctti-clinicaltrials.org/data_dictionary)
- [ClinicalTrials.gov](https://clinicaltrials.gov/)
- [Snowflake Connector for Python](https://docs.snowflake.com/en/user-guide/python-connector.html)

## License

MIT License - Feel free to use and modify for your needs.

## Support

For issues or questions:
- Check the AACT website for database documentation
- Review Snowflake connector documentation
- Check logs for detailed error messages

---

**Happy Clinical Trials Data Analysis! 🏥📊**

