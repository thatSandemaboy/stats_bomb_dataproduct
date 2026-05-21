# StatsBomb Snowflake ETL Pipeline

ETL pipeline for processing StatsBomb open football data into Snowflake with progress tracking, validation, and analytics-ready tables.

![Python](https://img.shields.io/badge/python-v3.8+-blue.svg)
![Snowflake](https://img.shields.io/badge/snowflake-supported-brightgreen.svg)
![Status](https://img.shields.io/badge/status-production--ready-success.svg)
![Events](https://img.shields.io/badge/events%20processing-✅%20fixed-success.svg)

## Why This Exists

Raw StatsBomb JSON is rich but awkward for repeatable analysis. This project turns nested match and event files into a normalized Snowflake schema that can support downstream analytics, dashboards, and model features.

## Key Features

- **Complete dataset processing** - Competitions, matches, events, teams, players
- **Progress tracking** - Visual progress bars with ETA calculation
- **Event analytics fields** - Location coordinates, pass data, shot xG values
- **Auto-discovery** - Teams and players extracted automatically from data
- **Batch processing** - Designed to handle many match files without loading everything at once
- **Data validation** - Schema setup, audit fields, and validation checks

## Latest Results *(August 2025)*

| **Dataset** | **Records Loaded** | **Status** | **Key Features** |
|-------------|-------------------|------------|------------------|
| 🏆 Competitions | 75 | ✅ Complete | All leagues and seasons |
| 🏟️ Matches | 48+ | ✅ Complete | Match metadata + results |
| 👥 Teams | 40+ | ✅ Complete | Auto-discovered from matches |
| 🏃 Players | 206+ | ✅ Complete | Auto-discovered from events |
| ⚽ Events | 2,000+ | ✅ **BREAKTHROUGH!** | **Advanced tracking with coordinates** |

## Quick Start

### 1. Setup Environment
```bash
# Clone the repository after checkout
cd stats_bomb_dataproduct

# Install dependencies
pip install -r requirements.txt

# Setup environment variables
cp .env.example .env
# Edit .env with your Snowflake credentials
```

### 2. Configure Snowflake
```bash
# Update .env file with your credentials:
SNOWFLAKE_ACCOUNT=your_account_here
SNOWFLAKE_USER=your_username_here
SNOWFLAKE_PASSWORD=your_password_here
SNOWFLAKE_DATABASE=STATSBOMB_RDV
SNOWFLAKE_SCHEMA=STATSBOMB
```

### 3. Get StatsBomb Data
```bash
# Clone StatsBomb open data repository
git clone https://github.com/statsbomb/open-data.git
```

### 4. Test Connection
```bash
# Test your Snowflake connection
python test_connection.py
```

### 5. Run Complete ETL Pipeline
```bash
# Run with real-time progress tracking
python full_etl_pipeline.py open-data/data

# Alternative: Run with basic progress
python run_with_progress.py open-data/data
```

## Available Scripts

| **Script** | **Purpose** | **Usage** |
|------------|-------------|-----------|
| `full_etl_pipeline.py` | **Main ETL with all datasets** | `python full_etl_pipeline.py open-data/data` |
| `test_connection.py` | Test Snowflake connectivity | `python test_connection.py` |
| `test_events.py` | Test events loading specifically | `python test_events.py` |
| `run_with_progress.py` | Basic ETL with progress | `python run_with_progress.py open-data/data` |

## Data Schema

The pipeline creates a normalized Snowflake schema with the following tables:

- **COMPETITIONS** - League and season information
- **MATCHES** - Match details, scores, metadata
- **TEAMS** - Team information (auto-discovered)
- **PLAYERS** - Player profiles (auto-discovered)  
- **EVENTS** - Detailed match events with location data
- **LINEUPS** - Team formations (available in full version)

## Advanced Features

### Real-time Progress Tracking
```
🚀 Complete StatsBomb ETL Pipeline - Real-time Progress
======================================================================
⏱️  Duration: 0:00:25
📊 Overall Progress: 85.7%
[██████████████████████████████████████████░░░░] 85.7%

✅ 🔧 Initialization (0:00:01)
✅ 🔍 Data Discovery (0:00:01) 
✅ 🏗️ Schema Setup (0:00:02)
✅ 📊 Loading Competitions (0:00:02)
✅ 🏟️ Loading Matches & Teams (0:00:05)
🔄 ⚽ Loading Events [████████████████████░] 85% - Processing events...
⏳ ✅ Final Validation

📊 Records Processed:
   📈 Competitions: 75 records
   🏟️ Matches: 48 records
   👥 Teams: 40 records
   ⚽ Events: 1,800 records
```

### Event Analytics Capabilities
- **Pass Analysis**: End coordinates, length, angle calculations
- **Shot Tracking**: xG values, end locations
- **Player Movement**: Carry events with coordinates
- **Defensive Actions**: Pressure, blocks, clearances
- **Possession Chains**: Ball recovery and receipt tracking

## Architecture

```
📁 StatsBomb JSON Files → 🔄 ETL Pipeline → 🏔️ Snowflake → 📊 Analytics
                            ↓
                       📈 Real-time Progress
                       🔍 Data Validation  
                       📋 Audit Logging
```

## Documentation

- 📋 **[Complete Documentation](PROJECT.md)** - Comprehensive technical guide
- 🏗️ Architecture details and data flow
- ⚙️ Configuration options and deployment
- 🔧 Troubleshooting and maintenance

## System Requirements

- **Python**: 3.8+
- **Memory**: 4GB RAM minimum (8GB recommended)
- **Storage**: 1GB for dependencies + data storage
- **Network**: Snowflake connectivity required
- **OS**: Windows, macOS, Linux supported

## Performance

- **Processing Speed**: 2,369 records in 25-30 seconds
- **Memory Efficiency**: Batch processing prevents memory issues
- **Scalability**: Handles 7,000+ files efficiently
- **Throughput**: ~95 records/second average

## Operational Features

- 🔒 **Security**: Credential management via environment variables
- 📋 **Audit Trails**: Batch ID tracking for data lineage
- ✅ **Data Quality**: Comprehensive validation rules
- 📊 **Monitoring**: Real-time metrics and progress tracking
- 🔄 **Error Handling**: Robust retry mechanisms
- 🏗️ **Schema Management**: Auto-create tables and constraints

## Portfolio Note

This repo is strongest as a data engineering example: ingestion from messy nested files, schema design for analytics, progress tracking, and warehouse loading. A clearer public name for this work would be `statsbomb-snowflake-etl`.

## Contributing

1. Fork the repository
2. Create a feature branch (`git checkout -b feature/amazing-feature`)
3. Commit your changes (`git commit -m 'Add amazing feature'`)
4. Push to the branch (`git push origin feature/amazing-feature`)
5. Open a Pull Request

## License

This project is licensed under the MIT License - see the [LICENSE](LICENSE) file for details.

## 🙏 **Acknowledgments**

- **StatsBomb** for providing high-quality open football data
- **Snowflake** for powerful cloud data warehouse capabilities
- **Python Data Science Community** for excellent libraries and tools

---

**Status:** core datasets are processing successfully in the documented pipeline.

Built for football analytics and warehouse-backed data products.
