#!/bin/bash
# Dashboard-only launcher for Oracle Special Character Validator
# Usage: ./run-dashboard.sh
# Starts the dashboard to view existing validation results without re-running validation

echo "Oracle Special Character Validator - Dashboard"
echo "==============================================="
echo ""

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

# Check for virtual environment
if [ -d "venv" ]; then
    VENV_DIR="venv"
elif [ -d ".venv" ]; then
    VENV_DIR=".venv"
else
    echo "Virtual environment not found."
    echo "Run 'bash start-all.sh' first to set up the environment and generate data."
    exit 1
fi

# Activate virtual environment
echo "Activating virtual environment..."
if [ -f "$VENV_DIR/bin/activate" ]; then
    source "$VENV_DIR/bin/activate"
elif [ -f "$VENV_DIR/Scripts/activate" ]; then
    source "$VENV_DIR/Scripts/activate"
else
    echo "ERROR: Could not find virtual environment activation script."
    exit 1
fi

# Check if validation_results directory exists
if [ ! -d "validation_results" ]; then
    echo "WARNING: No validation results found."
    echo "Run 'bash start-all.sh' first to generate validation data."
    echo ""
    echo "Starting dashboard anyway (will show 'No Data' message)..."
    echo ""
fi

# Check if flask is installed
if ! python -c "import flask" 2>/dev/null; then
    echo "Installing dashboard dependencies..."
    pip install -q flask pandas
fi

# Start the dashboard
echo "Starting dashboard server..."
echo "Dashboard URL: http://localhost:5000"
echo ""
echo "Press Ctrl+C to stop the server"
echo ""

python -m src.dashboard.app
