#!/usr/bin/env python3
"""
Enterprise StatsBomb Data Pipeline Core
Production-ready ETL pipeline for loading JSON data into Snowflake
"""

import os
import json
import uuid
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List, Any, Optional, Union
from dataclasses import dataclass, asdict
import logging
import structlog

import pandas as pd
import snowflake.connector
from snowflake.connector import DictCursor
from snowflake.connector.pandas_tools import write_pandas
import boto3
from botocore.exceptions import ClientError
import yaml
from tenacity import retry, stop_after_attempt, wait_exponential
from pydantic import BaseModel, ValidationError

# Configure structured logging
structlog.configure(
    processors=[
        structlog.stdlib.filter_by_level,
        structlog.stdlib.add_logger_name,
        structlog.stdlib.add_log_level,
        structlog.stdlib.PositionalArgumentsFormatter(),
        structlog.processors.TimeStamper(fmt="iso"),
        structlog.processors.StackInfoRenderer(),
        structlog.processors.format_exc_info,
        structlog.processors.JSONRenderer()
    ],
    context_class=dict,
    logger_factory=structlog.stdlib.LoggerFactory(),
    wrapper_class=structlog.stdlib.BoundLogger,
    cache_logger_on_first_use=True,
)

logger = structlog.get_logger()


@dataclass
class PipelineMetrics:
    """Pipeline execution metrics"""
    run_id: str
    start_time: datetime
    end_time: Optional[datetime] = None
    records_processed: int = 0
    records_loaded: int = 0
    records_failed: int = 0
    files_processed: int = 0
    error_message: Optional[str] = None
    status: str = "RUNNING"

    @property
    def duration_seconds(self) -> Optional[int]:
        if self.end_time:
            return int((self.end_time - self.start_time).total_seconds())
        return None


class SnowflakeConfig(BaseModel):
    """Snowflake connection configuration"""
    account: str
    user: str
    password: str
    warehouse: str
    database: str
    schema: str
    role: str


class PipelineConfig(BaseModel):
    """Pipeline configuration model"""
    snowflake: SnowflakeConfig
    staging: Dict[str, Any]
    processing: Dict[str, Any]
    monitoring: Dict[str, Any]
    data_quality: Dict[str, Any]
    schema: Dict[str, Any]


class DataQualityCheck:
    """Data quality validation checks"""
    
    @staticmethod
    def check_null_percentage(df: pd.DataFrame, column: str, max_percentage: float = 10) -> Dict[str, Any]:
        """Check if null percentage is within acceptable range"""
        null_count = df[column].isnull().sum()
        total_count = len(df)
        null_percentage = (null_count / total_count) * 100 if total_count > 0 else 0
        
        return {
            "check_type": "null_percentage",
            "column": column,
            "null_percentage": null_percentage,
            "max_allowed": max_percentage,
            "passed": null_percentage <= max_percentage,
            "message": f"Column {column} has {null_percentage:.2f}% null values"
        }
    
    @staticmethod
    def check_required_columns(df: pd.DataFrame, required_columns: List[str]) -> Dict[str, Any]:
        """Check if required columns exist in DataFrame"""
        missing_columns = [col for col in required_columns if col not in df.columns]
        
        return {
            "check_type": "required_columns",
            "required_columns": required_columns,
            "missing_columns": missing_columns,
            "passed": len(missing_columns) == 0,
            "message": f"Missing columns: {missing_columns}" if missing_columns else "All required columns present"
        }


class SnowflakeManager:
    """Manages Snowflake connections and operations"""
    
    def __init__(self, config: SnowflakeConfig):
        self.config = config
        self.connection = None
        
    def __enter__(self):
        self.connect()
        return self
        
    def __exit__(self, exc_type, exc_val, exc_tb):
        self.disconnect()
    
    @retry(stop=stop_after_attempt(3), wait=wait_exponential(multiplier=1, min=4, max=10))
    def connect(self) -> None:
        """Establish connection to Snowflake"""
        try:
            self.connection = snowflake.connector.connect(
                account=self.config.account,
                user=self.config.user,
                password=self.config.password,
                warehouse=self.config.warehouse,
                database=self.config.database,
                schema=self.config.schema,
                role=self.config.role
            )
            logger.info("Connected to Snowflake", 
                       account=self.config.account,
                       database=self.config.database,
                       schema=self.config.schema)
        except Exception as e:
            logger.error("Failed to connect to Snowflake", error=str(e))
            raise
    
    def disconnect(self) -> None:
        """Close Snowflake connection"""
        if self.connection:
            self.connection.close()
            logger.info("Disconnected from Snowflake")
    
    def execute_query(self, query: str, params: Optional[Dict] = None) -> List[Dict]:
        """Execute SQL query and return results"""
        cursor = self.connection.cursor(DictCursor)
        try:
            cursor.execute(query, params or {})
            return cursor.fetchall()
        finally:
            cursor.close()
    
    def load_dataframe(self, df: pd.DataFrame, table_name: str, if_exists: str = "append") -> bool:
        """Load pandas DataFrame to Snowflake table"""
        try:
            success, nchunks, nrows, _ = write_pandas(
                conn=self.connection,
                df=df,
                table_name=table_name,
                database=self.config.database,
                schema=self.config.schema,
                chunk_size=10000,
                compression='gzip',
                on_error='continue',
                overwrite=(if_exists == "replace")
            )
            
            logger.info("Data loaded to Snowflake",
                       table=table_name,
                       rows_loaded=nrows,
                       chunks=nchunks,
                       success=success)
            return success
            
        except Exception as e:
            logger.error("Failed to load data to Snowflake",
                        table=table_name,
                        error=str(e))
            raise
    
    def table_exists(self, table_name: str) -> bool:
        """Check if table exists"""
        query = """
        SELECT COUNT(*) as count 
        FROM information_schema.tables 
        WHERE table_schema = %s AND table_name = %s
        """
        result = self.execute_query(query, (self.config.schema, table_name.upper()))
        return result[0]['COUNT'] > 0
    
    def get_table_row_count(self, table_name: str) -> int:
        """Get row count for table"""
        query = f"SELECT COUNT(*) as count FROM {self.config.schema}.{table_name}"
        result = self.execute_query(query)
        return result[0]['COUNT']


class S3Manager:
    """Manages S3 operations for staging data"""
    
    def __init__(self, bucket: str, region: str = "us-west-2"):
        self.bucket = bucket
        self.s3_client = boto3.client('s3', region_name=region)
        
    def upload_file(self, local_file: Path, s3_key: str) -> bool:
        """Upload file to S3"""
        try:
            self.s3_client.upload_file(str(local_file), self.bucket, s3_key)
            logger.info("File uploaded to S3", 
                       bucket=self.bucket,
                       key=s3_key,
                       local_file=str(local_file))
            return True
        except ClientError as e:
            logger.error("Failed to upload file to S3",
                        bucket=self.bucket,
                        key=s3_key,
                        error=str(e))
            return False
    
    def upload_dataframe_as_csv(self, df: pd.DataFrame, s3_key: str) -> bool:
        """Upload DataFrame as CSV to S3"""
        with tempfile.NamedTemporaryFile(mode='w+', suffix='.csv', delete=False) as tmp_file:
            try:
                df.to_csv(tmp_file.name, index=False, encoding='utf-8')
                return self.upload_file(Path(tmp_file.name), s3_key)
            finally:
                os.unlink(tmp_file.name)


class StatsBombETLPipeline:
    """Main ETL pipeline for StatsBomb data"""
    
    def __init__(self, config_path: str):
        self.config = self._load_config(config_path)
        self.metrics = PipelineMetrics(
            run_id=str(uuid.uuid4()),
            start_time=datetime.now(timezone.utc)
        )
        
        # Initialize managers
        self.snowflake_manager = SnowflakeManager(self.config.snowflake)
        self.s3_manager = S3Manager(
            bucket=self.config.staging.get('s3', {}).get('bucket'),
            region=self.config.staging.get('s3', {}).get('region', 'us-west-2')
        ) if self.config.staging.get('provider') == 's3' else None
        
        # Data storage
        self.tables_data = {
            'competitions': [],
            'matches': [],
            'teams': [],
            'players': [],
            'events': [],
            'lineups': [],
            'managers': [],
            'positions': []
        }
        
        # Deduplication sets
        self.seen_ids = {
            'teams': set(),
            'players': set(),
            'managers': set(),
            'positions': set()
        }
        
        logger.info("Pipeline initialized", run_id=self.metrics.run_id)
    
    def _load_config(self, config_path: str) -> PipelineConfig:
        """Load and validate pipeline configuration"""
        with open(config_path, 'r') as f:
            config_dict = yaml.safe_load(f)
        
        # Environment variable substitution
        config_str = yaml.dump(config_dict)
        for env_var in os.environ:
            config_str = config_str.replace(f"${{{env_var}}}", os.environ[env_var])
        
        config_dict = yaml.safe_load(config_str)
        return PipelineConfig(**config_dict)
    
    def _add_audit_columns(self, df: pd.DataFrame, source_file: str) -> pd.DataFrame:
        """Add audit columns to DataFrame"""
        df['_loaded_at'] = datetime.now(timezone.utc)
        df['_source_file'] = source_file
        df['_batch_id'] = self.metrics.run_id
        return df
    
    def _safe_get_location(self, location_list: Optional[List[float]], index: int) -> Optional[float]:
        """Safely get location coordinate by index"""
        if location_list and len(location_list) > index:
            return location_list[index]
        return None
    
    def process_competitions(self, data_dir: Path) -> None:
        """Process competitions.json"""
        competitions_file = data_dir / "competitions.json"
        if not competitions_file.exists():
            logger.warning("Competitions file not found", file=str(competitions_file))
            return
            
        with open(competitions_file, 'r', encoding='utf-8') as f:
            data = json.load(f)
        
        for comp in data:
            self.tables_data['competitions'].append({
                'competition_id': comp['competition_id'],
                'season_id': comp['season_id'],
                'country_name': comp['country_name'],
                'competition_name': comp['competition_name'],
                'competition_gender': comp['competition_gender'],
                'competition_youth': comp['competition_youth'],
                'competition_international': comp['competition_international'],
                'season_name': comp['season_name'],
                'match_updated': comp.get('match_updated'),
                'match_updated_360': comp.get('match_updated_360'),
                'match_available_360': comp.get('match_available_360'),
                'match_available': comp.get('match_available')
            })
        
        self.metrics.files_processed += 1
        self.metrics.records_processed += len(data)
        logger.info("Processed competitions", count=len(data))
    
    def process_matches(self, data_dir: Path) -> None:
        """Process all match files"""
        matches_dir = data_dir / "matches"
        if not matches_dir.exists():
            logger.warning("Matches directory not found", dir=str(matches_dir))
            return
        
        match_files = list(matches_dir.rglob("*.json"))
        logger.info("Found match files", count=len(match_files))
        
        for match_file in match_files:
            self._process_match_file(match_file)
    
    def _process_match_file(self, match_file: Path) -> None:
        """Process individual match file"""
        try:
            with open(match_file, 'r', encoding='utf-8') as f:
                matches_data = json.load(f)
            
            for match in matches_data:
                # Process match data
                match_record = {
                    'match_id': match['match_id'],
                    'match_date': match['match_date'],
                    'kick_off': match['kick_off'],
                    'competition_id': match['competition']['competition_id'],
                    'season_id': match['season']['season_id'],
                    'home_team_id': match['home_team']['home_team_id'],
                    'away_team_id': match['away_team']['away_team_id'],
                    'home_score': match.get('home_score'),
                    'away_score': match.get('away_score'),
                    'match_status': match.get('match_status'),
                    'match_status_360': match.get('match_status_360'),
                    'last_updated': match.get('last_updated'),
                    'last_updated_360': match.get('last_updated_360'),
                    'match_week': match.get('match_week'),
                    'stadium_id': match.get('stadium', {}).get('id'),
                    'stadium_name': match.get('stadium', {}).get('name'),
                    'stadium_country': match.get('stadium', {}).get('country', {}).get('name'),
                    'referee_id': match.get('referee', {}).get('id'),
                    'referee_name': match.get('referee', {}).get('name'),
                    'referee_country': match.get('referee', {}).get('country', {}).get('name')
                }
                self.tables_data['matches'].append(match_record)
                
                # Process teams
                self._extract_team(match['home_team'])
                self._extract_team(match['away_team'])
            
            self.metrics.files_processed += 1
            self.metrics.records_processed += len(matches_data)
            
        except Exception as e:
            logger.error("Error processing match file", 
                        file=str(match_file), 
                        error=str(e))
            self.metrics.records_failed += 1
    
    def _extract_team(self, team_data: Dict[str, Any]) -> None:
        """Extract team and manager information"""
        team_id = team_data.get('home_team_id') or team_data.get('away_team_id')
        team_name = team_data.get('home_team_name') or team_data.get('away_team_name')
        
        if team_id not in self.seen_ids['teams']:
            self.seen_ids['teams'].add(team_id)
            self.tables_data['teams'].append({
                'team_id': team_id,
                'team_name': team_name,
                'team_gender': team_data.get('home_team_gender') or team_data.get('away_team_gender'),
                'team_group': team_data.get('home_team_group') or team_data.get('away_team_group'),
                'country_id': team_data.get('country', {}).get('id'),
                'country_name': team_data.get('country', {}).get('name')
            })
        
        # Extract managers
        for manager in team_data.get('managers', []):
            if manager['id'] not in self.seen_ids['managers']:
                self.seen_ids['managers'].add(manager['id'])
                self.tables_data['managers'].append({
                    'manager_id': manager['id'],
                    'manager_name': manager['name'],
                    'manager_nickname': manager.get('nickname'),
                    'manager_dob': manager.get('dob'),
                    'manager_country_id': manager.get('country', {}).get('id'),
                    'manager_country_name': manager.get('country', {}).get('name')
                })
    
    def run_data_quality_checks(self, df: pd.DataFrame, table_name: str) -> List[Dict[str, Any]]:
        """Run data quality checks on DataFrame"""
        checks = []
        
        # Required columns check
        required_columns = self.config.data_quality.get('required_columns', [])
        if required_columns:
            check_result = DataQualityCheck.check_required_columns(df, required_columns)
            check_result['table_name'] = table_name
            checks.append(check_result)
        
        # Null percentage checks for key columns
        key_columns = ['match_id', 'team_id', 'player_id', 'event_id']
        existing_key_columns = [col for col in key_columns if col in df.columns]
        
        for column in existing_key_columns:
            check_result = DataQualityCheck.check_null_percentage(
                df, column, self.config.data_quality.get('max_null_percentage', 10)
            )
            check_result['table_name'] = table_name
            checks.append(check_result)
        
        # Log results
        failed_checks = [check for check in checks if not check['passed']]
        if failed_checks:
            logger.warning("Data quality checks failed",
                          table=table_name,
                          failed_checks=len(failed_checks),
                          total_checks=len(checks))
        else:
            logger.info("Data quality checks passed",
                       table=table_name,
                       total_checks=len(checks))
        
        return checks
    
    def load_to_snowflake(self) -> None:
        """Load all processed data to Snowflake"""
        with self.snowflake_manager:
            for table_name, data in self.tables_data.items():
                if not data:
                    logger.info("No data to load", table=table_name)
                    continue
                
                try:
                    # Create DataFrame
                    df = pd.DataFrame(data)
                    df = self._add_audit_columns(df, f"batch_{self.metrics.run_id}")
                    
                    # Run data quality checks
                    if self.config.data_quality.get('enable_validation', False):
                        self.run_data_quality_checks(df, table_name)
                    
                    # Load to Snowflake
                    success = self.snowflake_manager.load_dataframe(
                        df, 
                        table_name.upper(),
                        if_exists="append"
                    )
                    
                    if success:
                        self.metrics.records_loaded += len(df)
                        logger.info("Successfully loaded table",
                                   table=table_name,
                                   records=len(df))
                    else:
                        self.metrics.records_failed += len(df)
                        logger.error("Failed to load table", table=table_name)
                        
                except Exception as e:
                    logger.error("Error loading table to Snowflake",
                                table=table_name,
                                error=str(e))
                    self.metrics.records_failed += len(data)
    
    def log_pipeline_metrics(self) -> None:
        """Log pipeline execution metrics to Snowflake"""
        try:
            with self.snowflake_manager:
                metrics_data = {
                    'run_id': self.metrics.run_id,
                    'pipeline_name': 'statsbomb_etl',
                    'run_status': self.metrics.status,
                    'start_time': self.metrics.start_time,
                    'end_time': self.metrics.end_time,
                    'duration_seconds': self.metrics.duration_seconds,
                    'records_processed': self.metrics.records_processed,
                    'records_loaded': self.metrics.records_loaded,
                    'records_failed': self.metrics.records_failed,
                    'error_message': self.metrics.error_message,
                    'config_snapshot': json.dumps(asdict(self.metrics))
                }
                
                df = pd.DataFrame([metrics_data])
                self.snowflake_manager.load_dataframe(df, 'PIPELINE_RUNS')
                
        except Exception as e:
            logger.error("Failed to log pipeline metrics", error=str(e))
    
    def run(self, data_dir: str) -> bool:
        """Execute the complete ETL pipeline"""
        data_path = Path(data_dir)
        
        try:
            logger.info("Starting ETL pipeline", 
                       run_id=self.metrics.run_id,
                       data_dir=data_dir)
            
            # Process data
            self.process_competitions(data_path)
            self.process_matches(data_path)
            
            # Load to Snowflake
            self.load_to_snowflake()
            
            # Update metrics
            self.metrics.end_time = datetime.now(timezone.utc)
            self.metrics.status = "SUCCESS"
            
            logger.info("ETL pipeline completed successfully",
                       run_id=self.metrics.run_id,
                       duration_seconds=self.metrics.duration_seconds,
                       records_processed=self.metrics.records_processed,
                       records_loaded=self.metrics.records_loaded)
            
            return True
            
        except Exception as e:
            self.metrics.end_time = datetime.now(timezone.utc)
            self.metrics.status = "FAILED"
            self.metrics.error_message = str(e)
            
            logger.error("ETL pipeline failed",
                        run_id=self.metrics.run_id,
                        error=str(e))
            
            return False
            
        finally:
            # Log metrics
            self.log_pipeline_metrics()


if __name__ == "__main__":
    import sys
    
    if len(sys.argv) != 3:
        print("Usage: python pipeline_core.py <config_file> <data_directory>")
        sys.exit(1)
    
    config_file = sys.argv[1]
    data_directory = sys.argv[2]
    
    pipeline = StatsBombETLPipeline(config_file)
    success = pipeline.run(data_directory)
    
    sys.exit(0 if success else 1)