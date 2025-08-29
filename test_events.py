#!/usr/bin/env python3
"""Test events loading to identify the issue"""

import os
import json
import pandas as pd
from dotenv import load_dotenv
import snowflake.connector
from snowflake.connector.pandas_tools import write_pandas

load_dotenv()

# Test with a single event file
event_file = "open-data/data/events/15946.json"

print(f"Testing events loading with {event_file}")

# Read the event file
try:
    with open(event_file, 'r', encoding='utf-8') as f:
        events = json.load(f)
    print(f"Successfully loaded {len(events)} events from file")
    
    # Show first event structure
    if events:
        print("\nFirst event structure:")
        print(json.dumps(events[0], indent=2)[:500] + "...")
        
except Exception as e:
    print(f"Error reading event file: {e}")
    exit(1)

# Connect to Snowflake
try:
    conn = snowflake.connector.connect(
        account=os.getenv('SNOWFLAKE_ACCOUNT'),
        user=os.getenv('SNOWFLAKE_USER'),
        password=os.getenv('SNOWFLAKE_PASSWORD'),
        role=os.getenv('SNOWFLAKE_ROLE'),
        warehouse=os.getenv('SNOWFLAKE_WAREHOUSE'),
        database=os.getenv('SNOWFLAKE_DATABASE'),
        schema=os.getenv('SNOWFLAKE_SCHEMA')
    )
    print("Connected to Snowflake successfully")
except Exception as e:
    print(f"Failed to connect to Snowflake: {e}")
    exit(1)

# Process first 5 events
events_data = []
match_id = 15946

for i, event in enumerate(events[:5]):
    try:
        event_data = {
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
            '_batch_id': 'test_batch'
        }
        events_data.append(event_data)
        print(f"Processed event {i+1}: {event_data['event_type_name']}")
        
    except Exception as e:
        print(f"Error processing event {i}: {e}")
        break

print(f"\nPrepared {len(events_data)} events for loading")

# Try to load to Snowflake
try:
    df = pd.DataFrame(events_data)
    print(f"Created DataFrame with shape: {df.shape}")
    print(f"DataFrame columns: {list(df.columns)}")
    
    # Check for any None values that might cause issues
    print(f"DataFrame info:")
    print(df.info())
    
    # Try the write_pandas operation
    success, nchunks, nrows, _ = write_pandas(
        conn=conn,
        df=df,
        table_name='EVENTS',
        database=os.getenv('SNOWFLAKE_DATABASE'),
        schema=os.getenv('SNOWFLAKE_SCHEMA'),
        overwrite=True,  # Use overwrite for testing
        quote_identifiers=False
    )
    
    if success:
        print(f"SUCCESS: Loaded {nrows} events to Snowflake")
    else:
        print("FAILED: write_pandas returned False")
        
except Exception as e:
    print(f"Error loading to Snowflake: {e}")
    import traceback
    traceback.print_exc()

finally:
    conn.close()