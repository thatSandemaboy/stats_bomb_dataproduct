#!/usr/bin/env python3
"""
Test Snowflake Connection Script
Quick validation of your Snowflake credentials and setup
"""

import os
import sys
from pathlib import Path
from dotenv import load_dotenv

# Load environment variables
env_file = Path(__file__).parent / '.env'
load_dotenv(env_file)

def test_snowflake_connection():
    """Test basic Snowflake connection"""
    print("🔧 Testing Snowflake Connection...")
    
    try:
        import snowflake.connector
        
        # Get credentials from environment
        connection_params = {
            'account': os.getenv('SNOWFLAKE_ACCOUNT'),
            'user': os.getenv('SNOWFLAKE_USER'),
            'password': os.getenv('SNOWFLAKE_PASSWORD'),
            'warehouse': os.getenv('SNOWFLAKE_WAREHOUSE'),
            'database': os.getenv('SNOWFLAKE_DATABASE'),
            'schema': os.getenv('SNOWFLAKE_SCHEMA'),
            'role': os.getenv('SNOWFLAKE_ROLE')
        }
        
        # Validate required parameters
        missing_params = [k for k, v in connection_params.items() if not v]
        if missing_params:
            print(f"❌ Missing environment variables: {', '.join(missing_params)}")
            return False
        
        print(f"📡 Connecting to: {connection_params['account']}")
        print(f"👤 User: {connection_params['user']}")
        print(f"🏢 Database: {connection_params['database']}")
        print(f"📊 Schema: {connection_params['schema']}")
        
        # Attempt connection
        conn = snowflake.connector.connect(**connection_params)
        
        # Test query
        cursor = conn.cursor()
        cursor.execute("SELECT CURRENT_VERSION()")
        version = cursor.fetchone()[0]
        
        cursor.execute("SELECT CURRENT_USER()")
        user = cursor.fetchone()[0]
        
        cursor.execute("SELECT CURRENT_WAREHOUSE()")
        warehouse = cursor.fetchone()[0]
        
        cursor.execute("SELECT CURRENT_DATABASE()")
        database = cursor.fetchone()[0]
        
        cursor.execute("SELECT CURRENT_SCHEMA()")
        schema = cursor.fetchone()[0]
        
        print("✅ Connection successful!")
        print(f"   Snowflake Version: {version}")
        print(f"   Connected User: {user}")
        print(f"   Active Warehouse: {warehouse}")
        print(f"   Active Database: {database}")
        print(f"   Active Schema: {schema}")
        
        # Test basic permissions
        cursor.execute("SHOW TABLES")
        tables = cursor.fetchall()
        print(f"   Tables in schema: {len(tables)}")
        
        cursor.close()
        conn.close()
        
        return True
        
    except ImportError:
        print("❌ snowflake-connector-python not installed")
        print("   Run: pip install snowflake-connector-python")
        return False
        
    except Exception as e:
        print(f"❌ Connection failed: {str(e)}")
        return False

def test_environment_setup():
    """Test environment configuration"""
    print("\n🔧 Testing Environment Setup...")
    
    # Check .env file
    env_file = Path(__file__).parent / '.env'
    if env_file.exists():
        print("✅ .env file found")
    else:
        print("❌ .env file not found")
        return False
    
    # Check required directories
    required_dirs = ['open-data/data', 'logs', 'temp']
    for dir_name in required_dirs:
        dir_path = Path(__file__).parent / dir_name
        if dir_path.exists():
            print(f"✅ Directory exists: {dir_name}")
        else:
            print(f"⚠️  Directory missing: {dir_name} (will be created)")
            dir_path.mkdir(parents=True, exist_ok=True)
    
    # Check StatsBomb data
    data_dir = Path(__file__).parent / 'open-data' / 'data'
    if data_dir.exists():
        competitions_file = data_dir / 'competitions.json'
        if competitions_file.exists():
            print("✅ StatsBomb competitions.json found")
        else:
            print("⚠️  StatsBomb competitions.json not found")
        
        matches_dir = data_dir / 'matches'
        if matches_dir.exists():
            match_files = list(matches_dir.rglob('*.json'))
            print(f"✅ Found {len(match_files)} match files")
        else:
            print("⚠️  StatsBomb matches directory not found")
    else:
        print("⚠️  StatsBomb data directory not found")
    
    return True

def test_dependencies():
    """Test required Python dependencies"""
    print("\n🔧 Testing Python Dependencies...")
    
    required_packages = [
        'pandas',
        'snowflake.connector',
        'yaml',
        'boto3',
        'structlog',
        'tenacity',
        'pydantic'
    ]
    
    missing_packages = []
    
    for package in required_packages:
        try:
            if package == 'yaml':
                import yaml
            elif '.' in package:
                module_parts = package.split('.')
                module = __import__(module_parts[0])
                for part in module_parts[1:]:
                    module = getattr(module, part)
            else:
                __import__(package)
            print(f"✅ {package}")
        except ImportError:
            print(f"❌ {package}")
            missing_packages.append(package)
    
    if missing_packages:
        print(f"\n⚠️  Missing packages. Install with:")
        print(f"   pip install {' '.join(missing_packages)}")
        return False
    
    return True

def main():
    """Run all tests"""
    print("🚀 StatsBomb ETL Pipeline Connection Test")
    print("=" * 50)
    
    # Test dependencies
    deps_ok = test_dependencies()
    
    # Test environment
    env_ok = test_environment_setup()
    
    # Test Snowflake connection
    if deps_ok and env_ok:
        snowflake_ok = test_snowflake_connection()
    else:
        print("\n❌ Skipping Snowflake test due to failed prerequisites")
        snowflake_ok = False
    
    print("\n" + "=" * 50)
    print("📋 Test Summary:")
    print(f"   Dependencies: {'✅ PASS' if deps_ok else '❌ FAIL'}")
    print(f"   Environment:  {'✅ PASS' if env_ok else '❌ FAIL'}")
    print(f"   Snowflake:    {'✅ PASS' if snowflake_ok else '❌ FAIL'}")
    
    if deps_ok and env_ok and snowflake_ok:
        print("\n🎉 All tests passed! Ready to run the ETL pipeline.")
        print("\nNext steps:")
        print("   1. Run: python src/pipeline_core.py config/pipeline_config.yaml open-data/data")
        print("   2. Or use Docker: docker-compose up")
        return True
    else:
        print("\n⚠️  Some tests failed. Please fix the issues above.")
        return False

if __name__ == "__main__":
    success = main()
    sys.exit(0 if success else 1)