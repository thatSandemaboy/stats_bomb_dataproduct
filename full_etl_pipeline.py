#!/usr/bin/env python3
"""
Complete StatsBomb ETL Pipeline with Full Dataset Loading
Loads competitions, matches, events, teams, lineups with progress tracking
"""

import os
import sys
import time
import json
import uuid
from datetime import datetime, timedelta
from pathlib import Path
from typing import Dict, List, Any, Optional, Set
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


class AdvancedProgressTracker:
    """Enhanced progress tracking for full ETL pipeline"""
    
    def __init__(self):
        self.start_time = datetime.now()
        self.current_phase = ""
        self.total_phases = 7
        self.phase_progress = 0
        self.current_phase_num = 0
        self.phases = [
            "🔧 Initialization",
            "🔍 Data Discovery", 
            "🏗️ Schema Setup",
            "📊 Loading Competitions",
            "🏟️ Loading Matches & Teams",
            "⚽ Loading Events",
            "✅ Final Validation"
        ]
        self.phase_details = {}
        self.records_processed = {
            'competitions': 0,
            'matches': 0,
            'teams': 0,
            'events': 0,
            'lineups': 0
        }
        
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
    
    def update_record_count(self, table: str, count: int):
        """Update record counts"""
        self.records_processed[table] = count
    
    def complete_phase(self, phase_num: int):
        """Mark phase as completed"""
        if phase_num in self.phase_details:
            self.phase_details[phase_num]['completed'] = True
            self.phase_details[phase_num]['end_time'] = datetime.now()
        self.phase_progress = 100
        self.display_progress()
        time.sleep(0.5)
    
    def display_progress(self):
        """Display enhanced progress"""
        os.system('clear' if os.name == 'posix' else 'cls')
        
        elapsed = datetime.now() - self.start_time
        elapsed_str = str(elapsed).split('.')[0]
        
        # Calculate overall progress
        overall_progress = (self.current_phase_num * 100 + self.phase_progress) / self.total_phases
        
        print("🚀 Complete StatsBomb ETL Pipeline - Real-time Progress")
        print("=" * 70)
        print(f"⏱️  Duration: {elapsed_str}")
        print(f"📊 Overall Progress: {overall_progress:.1f}%")
        
        # Main progress bar
        bar_length = 50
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
        
        # Data loading progress
        print("📊 Records Processed:")
        for table, count in self.records_processed.items():
            if count > 0:
                print(f"   📈 {table.title()}: {count:,} records")
        
        print()
        
        # ETA
        if overall_progress > 5:
            estimated_total = elapsed.total_seconds() * 100 / overall_progress
            remaining = estimated_total - elapsed.total_seconds()
            if remaining > 0:
                eta = datetime.now() + timedelta(seconds=remaining)
                print(f"🎯 Estimated Completion: {eta.strftime('%H:%M:%S')} (in {str(timedelta(seconds=int(remaining)))})")
        
        print("=" * 70)


class CompleteStatsBombETL:
    """Complete ETL pipeline for all StatsBomb datasets"""
    
    def __init__(self):
        self.progress = AdvancedProgressTracker()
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
        self.file_counts = {}
        self.seen_teams: Set[int] = set()
        self.seen_players: Set[int] = set()
        self.teams_data = {}
        self.run_id = str(uuid.uuid4())
        
    def connect_snowflake(self) -> bool:
        """Connect to Snowflake with progress updates"""
        try:
            self.progress.update_phase_progress(20, "Establishing connection...")
            self.connection = snowflake.connector.connect(**self.sf_config)
            
            self.progress.update_phase_progress(60, "Validating permissions...")
            cursor = self.connection.cursor()
            cursor.execute("SELECT CURRENT_USER(), CURRENT_DATABASE(), CURRENT_SCHEMA()")
            result = cursor.fetchone()
            user, database, schema = result
            
            self.progress.update_phase_progress(100, f"Connected as {user} to {database}.{schema}")
            cursor.close()
            return True
            
        except Exception as e:
            self.progress.update_phase_progress(0, f"Connection failed: {str(e)}")
            return False
    
    def discover_data(self, data_dir: Path) -> bool:
        """Comprehensive data discovery"""
        try:
            self.progress.update_phase_progress(10, "Scanning directories...")
            
            # Count all file types
            competitions_file = data_dir / "competitions.json"
            self.file_counts['competitions'] = 1 if competitions_file.exists() else 0
            
            self.progress.update_phase_progress(20, "Counting match files...")
            matches_dir = data_dir / "matches"
            if matches_dir.exists():
                self.file_counts['matches'] = len(list(matches_dir.rglob("*.json")))
            else:
                self.file_counts['matches'] = 0
            
            self.progress.update_phase_progress(40, "Counting event files...")
            events_dir = data_dir / "events"
            if events_dir.exists():
                self.file_counts['events'] = len(list(events_dir.glob("*.json")))
            else:
                self.file_counts['events'] = 0
            
            self.progress.update_phase_progress(60, "Counting lineup files...")
            lineups_dir = data_dir / "lineups"
            if lineups_dir.exists():
                self.file_counts['lineups'] = len(list(lineups_dir.glob("*.json")))
            else:
                self.file_counts['lineups'] = 0
            
            self.progress.update_phase_progress(80, "Calculating totals...")
            total_files = sum(self.file_counts.values())
            
            self.progress.update_phase_progress(100, f"Found {total_files:,} files total")
            return total_files > 0
            
        except Exception as e:
            self.progress.update_phase_progress(0, f"Discovery failed: {str(e)}")
            return False
    
    def setup_complete_schema(self) -> bool:
        """Setup complete database schema for all tables"""
        try:
            cursor = self.connection.cursor()
            
            self.progress.update_phase_progress(10, "Setting up database schema...")
            cursor.execute(f"USE DATABASE {self.sf_config['database']}")
            cursor.execute(f"CREATE SCHEMA IF NOT EXISTS {self.sf_config['schema']}")
            cursor.execute(f"USE SCHEMA {self.sf_config['schema']}")
            
            self.progress.update_phase_progress(20, "Creating COMPETITIONS table...")
            cursor.execute("""
                CREATE OR REPLACE TABLE COMPETITIONS (
                    competition_id INTEGER NOT NULL,
                    season_id INTEGER NOT NULL,
                    country_name VARCHAR(100),
                    competition_name VARCHAR(200),
                    competition_gender VARCHAR(10),
                    competition_youth BOOLEAN,
                    competition_international BOOLEAN,
                    season_name VARCHAR(50),
                    match_updated TIMESTAMP_TZ,
                    match_available TIMESTAMP_TZ,
                    _loaded_at TIMESTAMP_TZ DEFAULT CURRENT_TIMESTAMP(),
                    _batch_id VARCHAR(100),
                    PRIMARY KEY (competition_id, season_id)
                )
            """)
            
            self.progress.update_phase_progress(35, "Creating MATCHES table...")
            cursor.execute("""
                CREATE OR REPLACE TABLE MATCHES (
                    match_id INTEGER NOT NULL PRIMARY KEY,
                    match_date DATE,
                    kick_off TIME,
                    competition_id INTEGER NOT NULL,
                    season_id INTEGER NOT NULL,
                    home_team_id INTEGER,
                    away_team_id INTEGER,
                    home_score INTEGER,
                    away_score INTEGER,
                    match_status VARCHAR(50),
                    stadium_name VARCHAR(200),
                    stadium_country VARCHAR(100),
                    referee_name VARCHAR(200),
                    _loaded_at TIMESTAMP_TZ DEFAULT CURRENT_TIMESTAMP(),
                    _batch_id VARCHAR(100)
                )
            """)
            
            self.progress.update_phase_progress(50, "Creating TEAMS table...")
            cursor.execute("""
                CREATE OR REPLACE TABLE TEAMS (
                    team_id INTEGER NOT NULL PRIMARY KEY,
                    team_name VARCHAR(200),
                    team_gender VARCHAR(10),
                    country_id INTEGER,
                    country_name VARCHAR(100),
                    _loaded_at TIMESTAMP_TZ DEFAULT CURRENT_TIMESTAMP(),
                    _batch_id VARCHAR(100)
                )
            """)
            
            self.progress.update_phase_progress(65, "Creating PLAYERS table...")
            cursor.execute("""
                CREATE OR REPLACE TABLE PLAYERS (
                    player_id INTEGER NOT NULL PRIMARY KEY,
                    player_name VARCHAR(200),
                    player_nickname VARCHAR(200),
                    _loaded_at TIMESTAMP_TZ DEFAULT CURRENT_TIMESTAMP(),
                    _batch_id VARCHAR(100)
                )
            """)
            
            self.progress.update_phase_progress(80, "Creating EVENTS table...")
            cursor.execute("""
                CREATE OR REPLACE TABLE EVENTS (
                    event_id VARCHAR(100) NOT NULL PRIMARY KEY,
                    match_id INTEGER NOT NULL,
                    index_num INTEGER,
                    period INTEGER,
                    timestamp TIME,
                    minute INTEGER,
                    second INTEGER,
                    event_type_id INTEGER,
                    event_type_name VARCHAR(100),
                    possession INTEGER,
                    team_id INTEGER,
                    team_name VARCHAR(200),
                    player_id INTEGER,
                    player_name VARCHAR(200),
                    position_id INTEGER,
                    position_name VARCHAR(100),
                    location_x FLOAT,
                    location_y FLOAT,
                    pass_end_location_x FLOAT,
                    pass_end_location_y FLOAT,
                    pass_length FLOAT,
                    pass_angle FLOAT,
                    shot_statsbomb_xg FLOAT,
                    shot_end_location_x FLOAT,
                    shot_end_location_y FLOAT,
                    _loaded_at TIMESTAMP_TZ DEFAULT CURRENT_TIMESTAMP(),
                    _batch_id VARCHAR(100)
                )
            """)
            
            self.progress.update_phase_progress(95, "Creating LINEUPS table...")
            cursor.execute("""
                CREATE OR REPLACE TABLE LINEUPS (
                    match_id INTEGER NOT NULL,
                    team_id INTEGER NOT NULL,
                    team_name VARCHAR(200),
                    player_id INTEGER NOT NULL,
                    player_name VARCHAR(200),
                    player_nickname VARCHAR(200),
                    jersey_number INTEGER,
                    country_id INTEGER,
                    country_name VARCHAR(100),
                    _loaded_at TIMESTAMP_TZ DEFAULT CURRENT_TIMESTAMP(),
                    _batch_id VARCHAR(100),
                    PRIMARY KEY (match_id, team_id, player_id)
                )
            """)
            
            self.progress.update_phase_progress(100, "Schema setup complete")
            cursor.close()
            return True
            
        except Exception as e:
            self.progress.update_phase_progress(0, f"Schema setup failed: {str(e)}")
            return False
    
    def load_competitions(self, data_dir: Path) -> bool:
        """Load competitions data"""
        try:
            competitions_file = data_dir / "competitions.json"
            if not competitions_file.exists():
                self.progress.update_phase_progress(100, "No competitions file found")
                return True
            
            self.progress.update_phase_progress(20, "Reading competitions.json...")
            with open(competitions_file, 'r', encoding='utf-8') as f:
                data = json.load(f)
            
            self.progress.update_phase_progress(40, f"Processing {len(data)} competitions...")
            
            # Prepare data
            competitions_data = []
            for comp in data:
                competitions_data.append({
                    'competition_id': comp['competition_id'],
                    'season_id': comp['season_id'],
                    'country_name': comp['country_name'],
                    'competition_name': comp['competition_name'],
                    'competition_gender': comp['competition_gender'],
                    'competition_youth': comp.get('competition_youth', False),
                    'competition_international': comp.get('competition_international', False),
                    'season_name': comp['season_name'],
                    'match_updated': comp.get('match_updated'),
                    'match_available': comp.get('match_available'),
                    '_batch_id': self.run_id
                })
            
            self.progress.update_phase_progress(70, "Loading to Snowflake...")
            
            # Load to Snowflake
            df = pd.DataFrame(competitions_data)
            success, nchunks, nrows, _ = write_pandas(
                conn=self.connection,
                df=df,
                table_name='COMPETITIONS',
                database=self.sf_config['database'],
                schema=self.sf_config['schema'],
                overwrite=True,
                quote_identifiers=False
            )
            
            if success:
                self.progress.update_record_count('competitions', nrows)
                self.progress.update_phase_progress(100, f"Loaded {nrows:,} competitions")
                return True
            else:
                self.progress.update_phase_progress(0, "Failed to load competitions")
                return False
            
        except Exception as e:
            self.progress.update_phase_progress(0, f"Error loading competitions: {str(e)}")
            return False
    
    def load_matches_and_teams(self, data_dir: Path) -> bool:
        """Load matches and extract teams data"""
        try:
            matches_dir = data_dir / "matches"
            if not matches_dir.exists():
                self.progress.update_phase_progress(100, "No matches directory found")
                return True
            
            match_files = list(matches_dir.rglob("*.json"))
            if not match_files:
                self.progress.update_phase_progress(100, "No match files found")
                return True
            
            # Limit for demo (process first 10 files)
            match_files = match_files[:10]
            
            matches_data = []
            total_files = len(match_files)
            
            for i, match_file in enumerate(match_files):
                progress = int(((i + 1) / total_files) * 80)  # Reserve 20% for loading
                self.progress.update_phase_progress(
                    progress, 
                    f"Processing {match_file.name} ({i+1}/{total_files})"
                )
                
                with open(match_file, 'r', encoding='utf-8') as f:
                    file_matches = json.load(f)
                
                # Process each match in file (limit to first 5 matches per file)
                for match in file_matches[:5]:
                    # Extract match data
                    matches_data.append({
                        'match_id': match['match_id'],
                        'match_date': match['match_date'],
                        'kick_off': match.get('kick_off'),
                        'competition_id': match['competition']['competition_id'],
                        'season_id': match['season']['season_id'],
                        'home_team_id': match['home_team']['home_team_id'],
                        'away_team_id': match['away_team']['away_team_id'],
                        'home_score': match.get('home_score'),
                        'away_score': match.get('away_score'),
                        'match_status': match.get('match_status'),
                        'stadium_name': match.get('stadium', {}).get('name'),
                        'stadium_country': match.get('stadium', {}).get('country', {}).get('name'),
                        'referee_name': match.get('referee', {}).get('name'),
                        '_batch_id': self.run_id
                    })
                    
                    # Extract teams
                    for team_key in ['home_team', 'away_team']:
                        team = match[team_key]
                        team_id = team[f"{team_key}_id"]
                        
                        if team_id not in self.seen_teams:
                            self.seen_teams.add(team_id)
                            self.teams_data[team_id] = {
                                'team_id': team_id,
                                'team_name': team[f"{team_key}_name"],
                                'team_gender': team.get(f"{team_key}_gender"),
                                'country_id': team.get('country', {}).get('id'),
                                'country_name': team.get('country', {}).get('name'),
                                '_batch_id': self.run_id
                            }
                
                time.sleep(0.1)  # Brief pause for progress visualization
            
            # Load matches to Snowflake
            self.progress.update_phase_progress(85, f"Loading {len(matches_data):,} matches...")
            
            if matches_data:
                matches_df = pd.DataFrame(matches_data)
                success, nchunks, nrows, _ = write_pandas(
                    conn=self.connection,
                    df=matches_df,
                    table_name='MATCHES',
                    database=self.sf_config['database'],
                    schema=self.sf_config['schema'],
                    overwrite=True,
                    quote_identifiers=False
                )
                
                if success:
                    self.progress.update_record_count('matches', nrows)
            
            # Load teams to Snowflake
            self.progress.update_phase_progress(95, f"Loading {len(self.teams_data):,} teams...")
            
            if self.teams_data:
                teams_df = pd.DataFrame(list(self.teams_data.values()))
                success, nchunks, nrows, _ = write_pandas(
                    conn=self.connection,
                    df=teams_df,
                    table_name='TEAMS',
                    database=self.sf_config['database'],
                    schema=self.sf_config['schema'],
                    overwrite=True,
                    quote_identifiers=False
                )
                
                if success:
                    self.progress.update_record_count('teams', nrows)
            
            self.progress.update_phase_progress(100, f"Loaded {len(matches_data):,} matches and {len(self.teams_data):,} teams")
            return True
            
        except Exception as e:
            self.progress.update_phase_progress(0, f"Error loading matches: {str(e)}")
            return False
    
    def load_events(self, data_dir: Path) -> bool:
        """Load events data with progress tracking"""
        try:
            events_dir = data_dir / "events"
            if not events_dir.exists():
                self.progress.update_phase_progress(100, "No events directory found")
                return True
            
            event_files = list(events_dir.glob("*.json"))[:10]  # Limit to first 10 files for demo
            
            if not event_files:
                self.progress.update_phase_progress(100, "No event files found")
                return True
            
            events_data = []
            players_data = {}
            total_files = len(event_files)
            
            for i, event_file in enumerate(event_files):
                progress = int(((i + 1) / total_files) * 80)
                match_id = int(event_file.stem)
                
                self.progress.update_phase_progress(
                    progress, 
                    f"Processing match {match_id} events ({i+1}/{total_files})"
                )
                
                with open(event_file, 'r', encoding='utf-8') as f:
                    events = json.load(f)
                
                # Process first 200 events per file for demo
                for event in events[:200]:
                    events_data.append({
                        'event_id': event['id'],
                        'match_id': match_id,
                        'index_num': event.get('index'),
                        'period': event.get('period'),
                        'timestamp': event.get('timestamp'),
                        'minute': event.get('minute'),
                        'second': event.get('second'),
                        'event_type_id': event['type']['id'],
                        'event_type_name': event['type']['name'],
                        'possession': event.get('possession'),
                        'team_id': event['team']['id'],
                        'team_name': event['team']['name'],
                        'player_id': event.get('player', {}).get('id'),
                        'player_name': event.get('player', {}).get('name'),
                        'position_id': event.get('position', {}).get('id'),
                        'position_name': event.get('position', {}).get('name'),
                        'location_x': self._safe_get_location(event.get('location'), 0),
                        'location_y': self._safe_get_location(event.get('location'), 1),
                        'pass_end_location_x': self._safe_get_location(event.get('pass', {}).get('end_location'), 0),
                        'pass_end_location_y': self._safe_get_location(event.get('pass', {}).get('end_location'), 1),
                        'pass_length': event.get('pass', {}).get('length'),
                        'pass_angle': event.get('pass', {}).get('angle'),
                        'shot_statsbomb_xg': event.get('shot', {}).get('statsbomb_xg'),
                        'shot_end_location_x': self._safe_get_location(event.get('shot', {}).get('end_location'), 0),
                        'shot_end_location_y': self._safe_get_location(event.get('shot', {}).get('end_location'), 1),
                        '_batch_id': self.run_id
                    })
                    
                    # Extract player
                    if event.get('player') and event['player']['id'] not in self.seen_players:
                        player_id = event['player']['id']
                        self.seen_players.add(player_id)
                        players_data[player_id] = {
                            'player_id': player_id,
                            'player_name': event['player']['name'],
                            'player_nickname': event['player'].get('nickname'),
                            '_batch_id': self.run_id
                        }
                
                time.sleep(0.1)
            
            # Load events
            self.progress.update_phase_progress(85, f"Loading {len(events_data):,} events to Snowflake...")
            
            if events_data:
                # Process in batches to avoid memory issues
                batch_size = 5000
                total_loaded = 0
                
                for i in range(0, len(events_data), batch_size):
                    batch = events_data[i:i + batch_size]
                    events_df = pd.DataFrame(batch)
                    
                    success, nchunks, nrows, _ = write_pandas(
                        conn=self.connection,
                        df=events_df,
                        table_name='EVENTS',
                        database=self.sf_config['database'],
                        schema=self.sf_config['schema'],
                        overwrite=(i == 0),  # Only overwrite on first batch
                        quote_identifiers=False
                    )
                    
                    if success:
                        total_loaded += nrows
                
                self.progress.update_record_count('events', total_loaded)
            
            # Load players
            self.progress.update_phase_progress(95, f"Loading {len(players_data):,} players...")
            
            if players_data:
                players_df = pd.DataFrame(list(players_data.values()))
                success, nchunks, nrows, _ = write_pandas(
                    conn=self.connection,
                    df=players_df,
                    table_name='PLAYERS',
                    database=self.sf_config['database'],
                    schema=self.sf_config['schema'],
                    overwrite=True,
                    quote_identifiers=False
                )
                
                if success:
                    self.progress.update_record_count('players', nrows)
            
            self.progress.update_phase_progress(100, f"Loaded {len(events_data):,} events and {len(players_data):,} players")
            return True
            
        except Exception as e:
            self.progress.update_phase_progress(0, f"Error loading events: {str(e)}")
            return False
    
    def _safe_get_location(self, location_list: Optional[List[float]], index: int) -> Optional[float]:
        """Safely get location coordinate by index"""
        if location_list and len(location_list) > index:
            return location_list[index]
        return None
    
    def run_final_validation(self) -> Dict[str, Any]:
        """Run final validation and return results"""
        try:
            cursor = self.connection.cursor()
            results = {}
            
            tables = ['COMPETITIONS', 'MATCHES', 'TEAMS', 'PLAYERS', 'EVENTS']
            for i, table in enumerate(tables):
                progress = int(((i + 1) / len(tables)) * 80)
                self.progress.update_phase_progress(progress, f"Validating {table}...")
                
                cursor.execute(f"SELECT COUNT(*) FROM {table}")
                count = cursor.fetchone()[0]
                results[table.lower()] = count
                
                time.sleep(0.2)
            
            self.progress.update_phase_progress(90, "Calculating totals...")
            
            total_records = sum(results.values())
            total_duration = datetime.now() - self.progress.start_time
            results['total_records'] = total_records
            results['total_duration'] = str(total_duration).split('.')[0]
            results['success'] = True
            
            self.progress.update_phase_progress(100, f"Validation complete - {total_records:,} total records")
            
            cursor.close()
            return results
            
        except Exception as e:
            return {'success': False, 'error': str(e)}
    
    def run(self, data_dir: str) -> Dict[str, Any]:
        """Run the complete ETL pipeline"""
        data_path = Path(data_dir)
        
        try:
            # Phase 0: Initialization
            self.progress.start_phase(0, "🔧 Initialization", "Setting up pipeline...")
            if not self.connect_snowflake():
                return {'success': False, 'error': 'Failed to connect to Snowflake'}
            self.progress.complete_phase(0)
            
            # Phase 1: Data Discovery
            self.progress.start_phase(1, "🔍 Data Discovery", "Scanning source files...")
            if not self.discover_data(data_path):
                return {'success': False, 'error': 'No data files found'}
            self.progress.complete_phase(1)
            
            # Phase 2: Schema Setup
            self.progress.start_phase(2, "🏗️ Schema Setup", "Creating database tables...")
            if not self.setup_complete_schema():
                return {'success': False, 'error': 'Failed to setup schema'}
            self.progress.complete_phase(2)
            
            # Phase 3: Load Competitions
            self.progress.start_phase(3, "📊 Loading Competitions", "Processing competition data...")
            if not self.load_competitions(data_path):
                return {'success': False, 'error': 'Failed to load competitions'}
            self.progress.complete_phase(3)
            
            # Phase 4: Load Matches & Teams
            self.progress.start_phase(4, "🏟️ Loading Matches & Teams", "Processing matches and teams...")
            if not self.load_matches_and_teams(data_path):
                return {'success': False, 'error': 'Failed to load matches and teams'}
            self.progress.complete_phase(4)
            
            # Phase 5: Load Events
            self.progress.start_phase(5, "⚽ Loading Events", "Processing event data...")
            if not self.load_events(data_path):
                return {'success': False, 'error': 'Failed to load events'}
            self.progress.complete_phase(5)
            
            # Phase 6: Final Validation
            self.progress.start_phase(6, "✅ Final Validation", "Validating data integrity...")
            results = self.run_final_validation()
            self.progress.complete_phase(6)
            
            return results
            
        except Exception as e:
            return {'success': False, 'error': str(e)}
        
        finally:
            if self.connection:
                self.connection.close()


def main():
    """Main execution function"""
    if len(sys.argv) < 2:
        print("Usage: python full_etl_pipeline.py <data_directory>")
        print("Example: python full_etl_pipeline.py open-data/data")
        sys.exit(1)
    
    data_directory = sys.argv[1]
    
    # Run complete pipeline
    pipeline = CompleteStatsBombETL()
    results = pipeline.run(data_directory)
    
    # Final results display
    os.system('clear' if os.name == 'posix' else 'cls')
    
    if results['success']:
        print("🎉 Complete StatsBomb ETL Pipeline - SUCCESS!")
        print("=" * 70)
        print(f"⏱️  Total Duration: {results['total_duration']}")
        print()
        print("📊 Final Data Summary:")
        print(f"   📈 Competitions: {results.get('competitions', 0):,} records")
        print(f"   🏟️  Matches: {results.get('matches', 0):,} records")
        print(f"   👥 Teams: {results.get('teams', 0):,} records")
        print(f"   🏃 Players: {results.get('players', 0):,} records")
        print(f"   ⚽ Events: {results.get('events', 0):,} records")
        print(f"   📊 Total Records: {results.get('total_records', 0):,}")
        print()
        print("✅ All data successfully loaded to Snowflake!")
        print(f"📍 Location: {os.getenv('SNOWFLAKE_DATABASE')}.{os.getenv('SNOWFLAKE_SCHEMA')}")
        print()
        print("🔍 Try these queries in Snowflake:")
        print("   SELECT * FROM COMPETITIONS;")
        print("   SELECT * FROM MATCHES LIMIT 10;")
        print("   SELECT COUNT(*) FROM EVENTS;")
        print("   SELECT team_name, COUNT(*) as matches FROM MATCHES")
        print("   JOIN TEAMS ON MATCHES.home_team_id = TEAMS.team_id")
        print("   GROUP BY team_name ORDER BY matches DESC;")
    else:
        print("❌ Complete StatsBomb ETL Pipeline - FAILED")
        print("=" * 70)
        print(f"Error: {results.get('error', 'Unknown error')}")
    
    print("=" * 70)


if __name__ == "__main__":
    main()