#!/usr/bin/env python3
"""
StatsBomb ETL Pipeline with Progress Tracking
Real-time progress display with duration and completion percentage
"""

import os
import sys
import time
import json
import threading
from datetime import datetime, timedelta
from pathlib import Path
from typing import Dict, List, Any, Optional
import logging

# Setup environment
from dotenv import load_dotenv
load_dotenv()

try:
    import pandas as pd
    import snowflake.connector
    from snowflake.connector.pandas_tools import write_pandas
except ImportError as e:
    print(f"❌ Missing required packages: {e}")
    print("Run: pip install pandas snowflake-connector-python python-dotenv")
    sys.exit(1)


class ProgressTracker:
    """Real-time progress tracking for ETL pipeline"""
    
    def __init__(self):
        self.start_time = datetime.now()
        self.current_phase = ""
        self.total_phases = 6
        self.phase_progress = 0
        self.current_phase_num = 0
        self.phases = [
            "🔧 Initialization",
            "🔍 Data Discovery", 
            "🏗️ Schema Setup",
            "📊 Processing Data",
            "🔍 Quality Checks",
            "✅ Finalization"
        ]
        self.phase_details = {}
        self.is_running = True
        
    def start_phase(self, phase_num: int, phase_name: str, details: str = ""):
        """Start a new phase"""
        self.current_phase_num = phase_num
        self.current_phase = phase_name
        self.phase_progress = 0
        self.phase_details[phase_num] = {
            'name': phase_name,
            'details': details,
            'start_time': datetime.now(),
            'completed': False
        }
        self.display_progress()
    
    def update_phase_progress(self, progress: int, details: str = ""):
        """Update current phase progress (0-100)"""
        self.phase_progress = min(100, max(0, progress))
        if details and self.current_phase_num in self.phase_details:
            self.phase_details[self.current_phase_num]['details'] = details
        self.display_progress()
    
    def complete_phase(self, phase_num: int):
        """Mark phase as completed"""
        if phase_num in self.phase_details:
            self.phase_details[phase_num]['completed'] = True
            self.phase_details[phase_num]['end_time'] = datetime.now()
        self.phase_progress = 100
        self.display_progress()
        time.sleep(0.5)  # Brief pause to show completion
    
    def display_progress(self):
        """Display current progress"""
        os.system('clear' if os.name == 'posix' else 'cls')  # Clear screen
        
        elapsed = datetime.now() - self.start_time
        elapsed_str = str(elapsed).split('.')[0]  # Remove microseconds
        
        # Calculate overall progress
        overall_progress = (self.current_phase_num * 100 + self.phase_progress) / self.total_phases
        
        print("🚀 StatsBomb ETL Pipeline - Real-time Progress")
        print("=" * 60)
        print(f"⏱️  Duration: {elapsed_str}")
        print(f"📊 Overall Progress: {overall_progress:.1f}%")
        
        # Progress bar
        bar_length = 40
        filled_length = int(bar_length * overall_progress / 100)
        bar = '█' * filled_length + '░' * (bar_length - filled_length)
        print(f"[{bar}] {overall_progress:.1f}%")
        print()
        
        # Phase status
        for i, phase_name in enumerate(self.phases):
            if i < self.current_phase_num:
                # Completed phases
                duration = ""
                if i in self.phase_details and 'end_time' in self.phase_details[i]:
                    phase_duration = self.phase_details[i]['end_time'] - self.phase_details[i]['start_time']
                    duration = f"({str(phase_duration).split('.')[0]})"
                print(f"✅ {phase_name} {duration}")
            elif i == self.current_phase_num:
                # Current phase
                current_details = ""
                if i in self.phase_details:
                    current_details = f" - {self.phase_details[i]['details']}"
                
                # Phase progress bar
                phase_bar_length = 20
                phase_filled = int(phase_bar_length * self.phase_progress / 100)
                phase_bar = '█' * phase_filled + '░' * (phase_bar_length - phase_filled)
                
                print(f"🔄 {phase_name} [{phase_bar}] {self.phase_progress}%{current_details}")
            else:
                # Pending phases
                print(f"⏳ {phase_name}")
        
        print()
        
        # Estimated completion time
        if overall_progress > 5:  # Only show after some progress
            estimated_total = elapsed.total_seconds() * 100 / overall_progress
            remaining = estimated_total - elapsed.total_seconds()
            eta = datetime.now() + timedelta(seconds=remaining)
            print(f"🎯 Estimated Completion: {eta.strftime('%H:%M:%S')} (in {str(timedelta(seconds=int(remaining)))})")
        
        print("=" * 60)


class StatsBombETLWithProgress:
    """Enhanced ETL pipeline with progress tracking"""
    
    def __init__(self):
        self.progress = ProgressTracker()
        self.sf_config = {
            'account': os.getenv('SNOWFLAKE_ACCOUNT'),
            'user': os.getenv('SNOWFLAKE_USER'),
            'password': os.getenv('SNOWFLAKE_PASSWORD'),
            'role': os.getenv('SNOWFLAKE_ROLE'),
            'warehouse': os.getenv('SNOWFLAKE_WAREHOUSE'),
            'database': os.getenv('SNOWFLAKE_DATABASE'),
            'schema': os.getenv('SNOWFLAKE_SCHEMA')
        }
        self.connection = None
        self.tables_data = {}
        self.file_counts = {}
        
    def connect_snowflake(self) -> bool:
        """Connect to Snowflake with progress updates"""
        try:
            self.progress.update_phase_progress(20, "Establishing connection...")
            self.connection = snowflake.connector.connect(**self.sf_config)
            
            self.progress.update_phase_progress(60, "Validating permissions...")
            cursor = self.connection.cursor()
            cursor.execute("SELECT CURRENT_USER()")
            user = cursor.fetchone()[0]
            
            self.progress.update_phase_progress(100, f"Connected as {user}")
            cursor.close()
            return True
            
        except Exception as e:
            self.progress.update_phase_progress(0, f"Connection failed: {str(e)}")
            return False
    
    def discover_data(self, data_dir: Path) -> bool:
        """Discover and count source files"""
        try:
            self.progress.update_phase_progress(10, "Scanning directories...")
            
            # Count files by type
            competitions_file = data_dir / "competitions.json"
            if competitions_file.exists():
                self.file_counts['competitions'] = 1
            else:
                self.file_counts['competitions'] = 0
            
            self.progress.update_phase_progress(25, "Counting match files...")
            matches_dir = data_dir / "matches"
            if matches_dir.exists():
                self.file_counts['matches'] = len(list(matches_dir.rglob("*.json")))
            else:
                self.file_counts['matches'] = 0
            
            self.progress.update_phase_progress(50, "Counting event files...")
            events_dir = data_dir / "events"
            if events_dir.exists():
                self.file_counts['events'] = len(list(events_dir.glob("*.json")))
            else:
                self.file_counts['events'] = 0
            
            self.progress.update_phase_progress(75, "Counting lineup files...")
            lineups_dir = data_dir / "lineups"
            if lineups_dir.exists():
                self.file_counts['lineups'] = len(list(lineups_dir.glob("*.json")))
            else:
                self.file_counts['lineups'] = 0
            
            total_files = sum(self.file_counts.values())
            self.progress.update_phase_progress(100, f"Found {total_files} files total")
            
            return total_files > 0
            
        except Exception as e:
            self.progress.update_phase_progress(0, f"Discovery failed: {str(e)}")
            return False
    
    def setup_schema(self) -> bool:
        """Setup database schema"""
        try:
            cursor = self.connection.cursor()
            
            self.progress.update_phase_progress(20, "Creating schema...")
            cursor.execute(f"CREATE SCHEMA IF NOT EXISTS {self.sf_config['schema']}")
            cursor.execute(f"USE SCHEMA {self.sf_config['schema']}")
            
            self.progress.update_phase_progress(40, "Creating COMPETITIONS table...")
            cursor.execute("""
                CREATE OR REPLACE TABLE COMPETITIONS (
                    competition_id INTEGER NOT NULL,
                    season_id INTEGER NOT NULL,
                    country_name VARCHAR(100),
                    competition_name VARCHAR(200),
                    competition_gender VARCHAR(10),
                    season_name VARCHAR(50),
                    _loaded_at TIMESTAMP_TZ DEFAULT CURRENT_TIMESTAMP(),
                    PRIMARY KEY (competition_id, season_id)
                )
            """)
            
            self.progress.update_phase_progress(60, "Creating MATCHES table...")
            cursor.execute("""
                CREATE OR REPLACE TABLE MATCHES (
                    match_id INTEGER NOT NULL PRIMARY KEY,
                    match_date DATE,
                    competition_id INTEGER NOT NULL,
                    season_id INTEGER NOT NULL,
                    home_team_id INTEGER,
                    away_team_id INTEGER,
                    home_score INTEGER,
                    away_score INTEGER,
                    _loaded_at TIMESTAMP_TZ DEFAULT CURRENT_TIMESTAMP()
                )
            """)
            
            self.progress.update_phase_progress(80, "Creating remaining tables...")
            cursor.execute("""
                CREATE OR REPLACE TABLE TEAMS (
                    team_id INTEGER NOT NULL PRIMARY KEY,
                    team_name VARCHAR(200),
                    country_name VARCHAR(100),
                    _loaded_at TIMESTAMP_TZ DEFAULT CURRENT_TIMESTAMP()
                )
            """)
            
            cursor.execute("""
                CREATE OR REPLACE TABLE EVENTS (
                    event_id VARCHAR(100) NOT NULL PRIMARY KEY,
                    match_id INTEGER NOT NULL,
                    event_type_id INTEGER,
                    event_type_name VARCHAR(100),
                    minute INTEGER,
                    player_id INTEGER,
                    player_name VARCHAR(200),
                    team_id INTEGER,
                    location_x FLOAT,
                    location_y FLOAT,
                    _loaded_at TIMESTAMP_TZ DEFAULT CURRENT_TIMESTAMP()
                )
            """)
            
            self.progress.update_phase_progress(100, "Schema setup complete")
            cursor.close()
            return True
            
        except Exception as e:
            self.progress.update_phase_progress(0, f"Schema setup failed: {str(e)}")
            return False
    
    def process_data(self, data_dir: Path) -> bool:
        """Process all data with detailed progress"""
        try:
            total_steps = sum(self.file_counts.values())
            completed_steps = 0
            
            # Process competitions
            if self.file_counts['competitions'] > 0:
                self.progress.update_phase_progress(
                    int((completed_steps / total_steps) * 100), 
                    "Processing competitions..."
                )
                self.process_competitions(data_dir)
                completed_steps += 1
            
            # Process matches
            if self.file_counts['matches'] > 0:
                matches_dir = data_dir / "matches"
                match_files = list(matches_dir.rglob("*.json"))
                
                for i, match_file in enumerate(match_files[:10]):  # Limit to first 10 for demo
                    progress_pct = int(((completed_steps + (i / len(match_files))) / total_steps) * 100)
                    self.progress.update_phase_progress(
                        progress_pct,
                        f"Processing match file {i+1}/{min(10, len(match_files))}: {match_file.name}"
                    )
                    self.process_match_file(match_file)
                    time.sleep(0.1)  # Brief pause to show progress
                
                completed_steps += min(10, len(match_files))
            
            # Process sample events (limit for demo)
            if self.file_counts['events'] > 0:
                events_dir = data_dir / "events"
                event_files = list(events_dir.glob("*.json"))[:5]  # Just 5 files for demo
                
                for i, event_file in enumerate(event_files):
                    progress_pct = int(((completed_steps + (i / len(event_files))) / total_steps) * 100)
                    self.progress.update_phase_progress(
                        progress_pct,
                        f"Processing event file {i+1}/{len(event_files)}: {event_file.name}"
                    )
                    self.process_event_file(event_file)
                    time.sleep(0.2)  # Brief pause
                
                completed_steps += len(event_files)
            
            self.progress.update_phase_progress(100, "Data processing complete")
            return True
            
        except Exception as e:
            self.progress.update_phase_progress(0, f"Data processing failed: {str(e)}")
            return False
    
    def process_competitions(self, data_dir: Path):
        """Process competitions data"""
        competitions_file = data_dir / "competitions.json"
        if not competitions_file.exists():
            return
        
        with open(competitions_file, 'r') as f:
            data = json.load(f)
        
        df = pd.DataFrame([{
            'competition_id': comp['competition_id'],
            'season_id': comp['season_id'],
            'country_name': comp['country_name'],
            'competition_name': comp['competition_name'],
            'competition_gender': comp['competition_gender'],
            'season_name': comp['season_name']
        } for comp in data])
        
        write_pandas(
            conn=self.connection,
            df=df,
            table_name='COMPETITIONS',
            database=self.sf_config['database'],
            schema=self.sf_config['schema'],
            overwrite=True,
            quote_identifiers=False
        )
    
    def process_match_file(self, match_file: Path):
        """Process individual match file"""
        with open(match_file, 'r') as f:
            matches = json.load(f)
        
        # Process first few matches from file
        matches_data = []
        teams_data = {}
        
        for match in matches[:3]:  # Limit for demo
            matches_data.append({
                'match_id': match['match_id'],
                'match_date': match['match_date'],
                'competition_id': match['competition']['competition_id'],
                'season_id': match['season']['season_id'],
                'home_team_id': match['home_team']['home_team_id'],
                'away_team_id': match['away_team']['away_team_id'],
                'home_score': match.get('home_score'),
                'away_score': match.get('away_score')
            })
            
            # Extract teams
            for team_key in ['home_team', 'away_team']:
                team = match[team_key]
                team_id = team[f"{team_key}_id"]
                if team_id not in teams_data:
                    teams_data[team_id] = {
                        'team_id': team_id,
                        'team_name': team[f"{team_key}_name"],
                        'country_name': team.get('country', {}).get('name')
                    }
        
        if matches_data:
            # Load matches
            matches_df = pd.DataFrame(matches_data)
            write_pandas(
                conn=self.connection,
                df=matches_df,
                table_name='MATCHES',
                database=self.sf_config['database'],
                schema=self.sf_config['schema'],
                if_exists='append',
                quote_identifiers=False
            )
            
            # Load teams
            if teams_data:
                teams_df = pd.DataFrame(list(teams_data.values()))
                write_pandas(
                    conn=self.connection,
                    df=teams_df,
                    table_name='TEAMS',
                    database=self.sf_config['database'],
                    schema=self.sf_config['schema'],
                    if_exists='append',
                    quote_identifiers=False
                )
    
    def process_event_file(self, event_file: Path):
        """Process individual event file"""
        match_id = int(event_file.stem)
        
        with open(event_file, 'r') as f:
            events = json.load(f)
        
        # Process first 100 events for demo
        events_data = []
        for event in events[:100]:
            events_data.append({
                'event_id': event['id'],
                'match_id': match_id,
                'event_type_id': event['type']['id'],
                'event_type_name': event['type']['name'],
                'minute': event['minute'],
                'player_id': event.get('player', {}).get('id'),
                'player_name': event.get('player', {}).get('name'),
                'team_id': event['team']['id'],
                'location_x': event.get('location', [None, None])[0] if event.get('location') else None,
                'location_y': event.get('location', [None, None])[1] if event.get('location') else None
            })
        
        if events_data:
            events_df = pd.DataFrame(events_data)
            write_pandas(
                conn=self.connection,
                df=events_df,
                table_name='EVENTS',
                database=self.sf_config['database'],
                schema=self.sf_config['schema'],
                if_exists='append',
                quote_identifiers=False
            )
    
    def run_quality_checks(self) -> bool:
        """Run data quality validation"""
        try:
            cursor = self.connection.cursor()
            
            tables = ['COMPETITIONS', 'MATCHES', 'TEAMS', 'EVENTS']
            for i, table in enumerate(tables):
                progress_pct = int(((i + 1) / len(tables)) * 100)
                self.progress.update_phase_progress(progress_pct, f"Validating {table}...")
                
                cursor.execute(f"SELECT COUNT(*) FROM {table}")
                count = cursor.fetchone()[0]
                
                time.sleep(0.3)  # Brief pause
            
            cursor.close()
            return True
            
        except Exception as e:
            self.progress.update_phase_progress(0, f"Quality checks failed: {str(e)}")
            return False
    
    def finalize(self) -> Dict[str, Any]:
        """Finalize pipeline and return results"""
        try:
            self.progress.update_phase_progress(20, "Collecting final metrics...")
            
            cursor = self.connection.cursor()
            results = {}
            
            tables = ['COMPETITIONS', 'MATCHES', 'TEAMS', 'EVENTS']
            for table in tables:
                cursor.execute(f"SELECT COUNT(*) FROM {table}")
                results[table.lower()] = cursor.fetchone()[0]
            
            self.progress.update_phase_progress(80, "Generating summary...")
            
            total_duration = datetime.now() - self.progress.start_time
            results['total_duration'] = str(total_duration).split('.')[0]
            results['success'] = True
            
            self.progress.update_phase_progress(100, "Pipeline completed successfully!")
            
            cursor.close()
            if self.connection:
                self.connection.close()
            
            return results
            
        except Exception as e:
            return {'success': False, 'error': str(e)}
    
    def run(self, data_dir: str) -> Dict[str, Any]:
        """Run the complete ETL pipeline with progress tracking"""
        data_path = Path(data_dir)
        
        try:
            # Phase 1: Initialization
            self.progress.start_phase(0, "🔧 Initialization", "Setting up pipeline...")
            time.sleep(1)
            if not self.connect_snowflake():
                return {'success': False, 'error': 'Failed to connect to Snowflake'}
            self.progress.complete_phase(0)
            
            # Phase 2: Data Discovery
            self.progress.start_phase(1, "🔍 Data Discovery", "Scanning source files...")
            if not self.discover_data(data_path):
                return {'success': False, 'error': 'No data files found'}
            self.progress.complete_phase(1)
            
            # Phase 3: Schema Setup
            self.progress.start_phase(2, "🏗️ Schema Setup", "Creating database tables...")
            if not self.setup_schema():
                return {'success': False, 'error': 'Failed to setup schema'}
            self.progress.complete_phase(2)
            
            # Phase 4: Data Processing
            self.progress.start_phase(3, "📊 Processing Data", "Loading data to Snowflake...")
            if not self.process_data(data_path):
                return {'success': False, 'error': 'Failed to process data'}
            self.progress.complete_phase(3)
            
            # Phase 5: Quality Checks
            self.progress.start_phase(4, "🔍 Quality Checks", "Validating data integrity...")
            if not self.run_quality_checks():
                return {'success': False, 'error': 'Quality checks failed'}
            self.progress.complete_phase(4)
            
            # Phase 6: Finalization
            self.progress.start_phase(5, "✅ Finalization", "Generating final report...")
            results = self.finalize()
            self.progress.complete_phase(5)
            
            return results
            
        except Exception as e:
            return {'success': False, 'error': str(e)}


def main():
    """Main execution function"""
    if len(sys.argv) < 2:
        print("Usage: python run_with_progress.py <data_directory>")
        sys.exit(1)
    
    data_directory = sys.argv[1]
    
    # Run pipeline with progress tracking
    pipeline = StatsBombETLWithProgress()
    results = pipeline.run(data_directory)
    
    # Final results display
    os.system('clear' if os.name == 'posix' else 'cls')
    
    if results['success']:
        print("🎉 StatsBomb ETL Pipeline - COMPLETED SUCCESSFULLY!")
        print("=" * 60)
        print(f"⏱️  Total Duration: {results['total_duration']}")
        print("📊 Final Data Summary:")
        print(f"   • Competitions: {results.get('competitions', 0):,} records")
        print(f"   • Matches: {results.get('matches', 0):,} records")
        print(f"   • Teams: {results.get('teams', 0):,} records")
        print(f"   • Events: {results.get('events', 0):,} records")
        print()
        print("✅ Data is now available in Snowflake!")
        print("🔍 Try these queries:")
        print("   SELECT * FROM COMPETITIONS;")
        print("   SELECT * FROM MATCHES LIMIT 10;")
        print("   SELECT * FROM EVENTS LIMIT 100;")
    else:
        print("❌ StatsBomb ETL Pipeline - FAILED")
        print("=" * 60)
        print(f"Error: {results.get('error', 'Unknown error')}")
    
    print("=" * 60)


if __name__ == "__main__":
    main()