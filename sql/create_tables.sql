-- Snowflake DDL for StatsBomb Data Pipeline
-- Enterprise-grade table definitions with proper constraints and optimization

-- Use the specified database and schema
USE DATABASE STATSBOMB_RDV;

CREATE SCHEMA IF NOT EXISTS STATSBOMB;
CREATE SCHEMA IF NOT EXISTS PROCESSED_DATA;
CREATE SCHEMA IF NOT EXISTS AUDIT_DATA;

USE SCHEMA STATSBOMB;

-- Raw data tables (staging)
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
    match_updated_360 TIMESTAMP_TZ,
    match_available_360 TIMESTAMP_TZ,
    match_available TIMESTAMP_TZ,
    
    -- Audit columns
    _loaded_at TIMESTAMP_TZ DEFAULT CURRENT_TIMESTAMP(),
    _source_file VARCHAR(500),
    _batch_id VARCHAR(100),
    
    PRIMARY KEY (competition_id, season_id)
) 
CLUSTER BY (competition_id, season_id);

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
    match_status_360 VARCHAR(50),
    last_updated TIMESTAMP_TZ,
    last_updated_360 TIMESTAMP_TZ,
    match_week INTEGER,
    stadium_id INTEGER,
    stadium_name VARCHAR(200),
    stadium_country VARCHAR(100),
    referee_id INTEGER,
    referee_name VARCHAR(200),
    referee_country VARCHAR(100),
    
    -- Audit columns
    _loaded_at TIMESTAMP_TZ DEFAULT CURRENT_TIMESTAMP(),
    _source_file VARCHAR(500),
    _batch_id VARCHAR(100),
    
    FOREIGN KEY (competition_id, season_id) REFERENCES COMPETITIONS(competition_id, season_id)
)
CLUSTER BY (match_date, competition_id);

CREATE OR REPLACE TABLE TEAMS (
    team_id INTEGER NOT NULL PRIMARY KEY,
    team_name VARCHAR(200),
    team_gender VARCHAR(10),
    team_group VARCHAR(10),
    country_id INTEGER,
    country_name VARCHAR(100),
    
    -- Audit columns
    _loaded_at TIMESTAMP_TZ DEFAULT CURRENT_TIMESTAMP(),
    _source_file VARCHAR(500),
    _batch_id VARCHAR(100)
)
CLUSTER BY (team_id);

CREATE OR REPLACE TABLE PLAYERS (
    player_id INTEGER NOT NULL PRIMARY KEY,
    player_name VARCHAR(200),
    player_nickname VARCHAR(200),
    
    -- Audit columns
    _loaded_at TIMESTAMP_TZ DEFAULT CURRENT_TIMESTAMP(),
    _source_file VARCHAR(500),
    _batch_id VARCHAR(100)
)
CLUSTER BY (player_id);

CREATE OR REPLACE TABLE MANAGERS (
    manager_id INTEGER NOT NULL PRIMARY KEY,
    manager_name VARCHAR(200),
    manager_nickname VARCHAR(200),
    manager_dob DATE,
    manager_country_id INTEGER,
    manager_country_name VARCHAR(100),
    
    -- Audit columns
    _loaded_at TIMESTAMP_TZ DEFAULT CURRENT_TIMESTAMP(),
    _source_file VARCHAR(500),
    _batch_id VARCHAR(100)
)
CLUSTER BY (manager_id);

CREATE OR REPLACE TABLE POSITIONS (
    position_id INTEGER NOT NULL PRIMARY KEY,
    position_name VARCHAR(100),
    
    -- Audit columns
    _loaded_at TIMESTAMP_TZ DEFAULT CURRENT_TIMESTAMP(),
    _source_file VARCHAR(500),
    _batch_id VARCHAR(100)
);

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
    
    -- Audit columns
    _loaded_at TIMESTAMP_TZ DEFAULT CURRENT_TIMESTAMP(),
    _source_file VARCHAR(500),
    _batch_id VARCHAR(100),
    
    PRIMARY KEY (match_id, team_id, player_id),
    FOREIGN KEY (match_id) REFERENCES MATCHES(match_id),
    FOREIGN KEY (team_id) REFERENCES TEAMS(team_id),
    FOREIGN KEY (player_id) REFERENCES PLAYERS(player_id)
)
CLUSTER BY (match_id, team_id);

CREATE OR REPLACE TABLE EVENTS (
    event_id VARCHAR(100) NOT NULL PRIMARY KEY,
    match_id INTEGER NOT NULL,
    index INTEGER,
    period INTEGER,
    timestamp TIME,
    minute INTEGER,
    second INTEGER,
    event_type_id INTEGER,
    event_type_name VARCHAR(100),
    possession INTEGER,
    possession_team_id INTEGER,
    possession_team_name VARCHAR(200),
    play_pattern_id INTEGER,
    play_pattern_name VARCHAR(100),
    team_id INTEGER,
    team_name VARCHAR(200),
    duration FLOAT,
    under_pressure BOOLEAN,
    off_camera BOOLEAN,
    out BOOLEAN,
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
    pass_recipient_id INTEGER,
    pass_recipient_name VARCHAR(200),
    shot_statsbomb_xg FLOAT,
    shot_end_location_x FLOAT,
    shot_end_location_y FLOAT,
    shot_end_location_z FLOAT,
    
    -- Audit columns
    _loaded_at TIMESTAMP_TZ DEFAULT CURRENT_TIMESTAMP(),
    _source_file VARCHAR(500),
    _batch_id VARCHAR(100),
    
    FOREIGN KEY (match_id) REFERENCES MATCHES(match_id),
    FOREIGN KEY (team_id) REFERENCES TEAMS(team_id),
    FOREIGN KEY (player_id) REFERENCES PLAYERS(player_id)
)
CLUSTER BY (match_id, event_type_id, minute);

-- Audit and monitoring tables
CREATE OR REPLACE TABLE AUDIT_DATA.PIPELINE_RUNS (
    run_id VARCHAR(100) NOT NULL PRIMARY KEY,
    pipeline_name VARCHAR(100),
    run_status VARCHAR(50),
    start_time TIMESTAMP_TZ,
    end_time TIMESTAMP_TZ,
    duration_seconds INTEGER,
    records_processed INTEGER,
    records_loaded INTEGER,
    records_failed INTEGER,
    error_message TEXT,
    config_snapshot VARIANT,
    
    _created_at TIMESTAMP_TZ DEFAULT CURRENT_TIMESTAMP()
)
CLUSTER BY (start_time, pipeline_name);

CREATE OR REPLACE TABLE AUDIT_DATA.DATA_QUALITY_CHECKS (
    check_id VARCHAR(100) NOT NULL PRIMARY KEY,
    run_id VARCHAR(100),
    table_name VARCHAR(100),
    check_type VARCHAR(50),
    check_status VARCHAR(20),
    expected_value VARIANT,
    actual_value VARIANT,
    check_message TEXT,
    
    _created_at TIMESTAMP_TZ DEFAULT CURRENT_TIMESTAMP(),
    
    FOREIGN KEY (run_id) REFERENCES AUDIT_DATA.PIPELINE_RUNS(run_id)
);

-- File processing stage
CREATE OR REPLACE STAGE STATSBOMB_STAGE
    URL = 's3://statsbomb-data-lake/statsbomb/'
    CREDENTIALS = (AWS_KEY_ID = 'your-access-key' AWS_SECRET_KEY = 'your-secret-key')
    FILE_FORMAT = (TYPE = 'CSV' FIELD_DELIMITER = ',' SKIP_HEADER = 1);