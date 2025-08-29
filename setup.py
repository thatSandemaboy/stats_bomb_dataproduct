#!/usr/bin/env python3
"""
StatsBomb ETL Pipeline Setup Script
Automated installation and configuration
"""

import os
import subprocess
import sys
from pathlib import Path

def run_command(command, description):
    """Run a shell command with error handling"""
    print(f"🔧 {description}...")
    try:
        result = subprocess.run(command, shell=True, check=True, capture_output=True, text=True)
        print(f"✅ {description} completed successfully")
        return True
    except subprocess.CalledProcessError as e:
        print(f"❌ {description} failed:")
        print(f"   Error: {e.stderr}")
        return False

def check_python_version():
    """Check if Python version is compatible"""
    if sys.version_info < (3, 8):
        print("❌ Python 3.8+ required. Current version:", sys.version)
        return False
    print(f"✅ Python {sys.version_info.major}.{sys.version_info.minor} detected")
    return True

def create_virtual_environment():
    """Create Python virtual environment"""
    venv_path = Path("venv")
    if venv_path.exists():
        print("📁 Virtual environment already exists")
        return True
    
    return run_command("python -m venv venv", "Creating virtual environment")

def install_dependencies():
    """Install required Python packages"""
    pip_cmd = "venv/bin/pip" if os.name != 'nt' else "venv\\Scripts\\pip.exe"
    return run_command(f"{pip_cmd} install -r requirements.txt", "Installing dependencies")

def setup_environment_file():
    """Setup .env file from template"""
    env_file = Path(".env")
    env_example = Path(".env.example")
    
    if env_file.exists():
        print("📄 .env file already exists")
        return True
    
    if env_example.exists():
        run_command("cp .env.example .env", "Creating .env file from template")
        print("⚠️  IMPORTANT: Edit .env file with your Snowflake credentials")
        print("   - SNOWFLAKE_ACCOUNT")
        print("   - SNOWFLAKE_USER") 
        print("   - SNOWFLAKE_PASSWORD")
        return True
    else:
        print("❌ .env.example template not found")
        return False

def clone_statsbomb_data():
    """Clone StatsBomb open data repository"""
    data_path = Path("open-data")
    if data_path.exists():
        print("📊 StatsBomb data already exists")
        return True
    
    return run_command(
        "git clone https://github.com/statsbomb/open-data.git",
        "Cloning StatsBomb open data repository"
    )

def main():
    """Main setup function"""
    print("🚀 StatsBomb ETL Pipeline Setup")
    print("=" * 50)
    
    # Check prerequisites
    if not check_python_version():
        sys.exit(1)
    
    # Setup steps
    steps = [
        create_virtual_environment,
        install_dependencies,
        setup_environment_file,
        clone_statsbomb_data
    ]
    
    failed_steps = []
    for step in steps:
        if not step():
            failed_steps.append(step.__name__)
    
    print("\n" + "=" * 50)
    if failed_steps:
        print(f"❌ Setup completed with {len(failed_steps)} failed steps:")
        for step in failed_steps:
            print(f"   - {step}")
        print("\n⚠️  Please resolve these issues before running the pipeline")
    else:
        print("🎉 Setup completed successfully!")
        print("\n📋 Next Steps:")
        print("   1. Edit .env file with your Snowflake credentials")
        print("   2. Test connection: python test_connection.py")
        print("   3. Run pipeline: python full_etl_pipeline.py open-data/data")

if __name__ == "__main__":
    main()