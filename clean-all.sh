#!/bin/bash
# Cleanup script for Oracle Special Character Validator
# Removes output files and virtual environment

echo "Oracle Special Character Validator - Cleanup"
echo "============================================="
echo ""

# Remove output files
echo "Removing output files..."
rm -rf validation_results
rm -rf src/validator/validation_results
rm -f validation.log
rm -f validation.log.*
rm -f validation_samples.csv
rm -f special_characters_summary.csv
rm -f validation_state.json
# Backward compatibility: remove old summary filename if present
rm -f special_characters_summary_report.csv
echo "Output files removed."

# Remove database files
echo "Removing database files..."
rm -f validation_state.db
rm -f validation_state.db-wal
rm -f validation_state.db-shm
rm -f validation_state_dryrun.db
rm -f validation_state_dryrun.db-wal
rm -f validation_state_dryrun.db-shm
rm -f validation_state_debug.db
rm -f validation_state_debug.db-wal
rm -f validation_state_debug.db-shm
rm -f validation_state_dryrun_debug.db
rm -f validation_state_dryrun_debug.db-wal
rm -f validation_state_dryrun_debug.db-shm
# Remove any other SQLite WAL files that might exist
rm -f *.db-wal 2>/dev/null || true
rm -f *.db-shm 2>/dev/null || true
echo "Database files removed."

# Remove virtual environment
if [ -d "venv" ]; then
    echo "Removing virtual environment..."
    rm -rf venv
    echo "Virtual environment removed."
else
    echo "Virtual environment not found (already clean)."
fi

# Remove portable Python
if [ -d "python-portable" ]; then
    echo "Removing portable Python..."
    # Use force flags to immediately delete all files, even if processes are holding handles
    rm -rf python-portable 2>/dev/null || {
        # If normal rm fails on Windows, try alternative approach
        if command -v rmdir &>/dev/null; then
            find python-portable -type f -delete 2>/dev/null
            rmdir -p python-portable 2>/dev/null || true
        fi
    }
    echo "Portable Python removed."
else
    echo "Portable Python not found (already clean)."
fi

# Remove Python cache
echo "Removing Python cache..."
find . -type d -name "__pycache__" -exec rm -rf {} + 2>/dev/null || true
find . -type f -name "*.pyc" -delete 2>/dev/null || true
echo "Python cache removed."

# Remove lock files
echo "Removing lock files..."
find . -type f -name "*.lock" -delete 2>/dev/null || true
echo "Lock files removed."

echo ""
echo "Cleanup complete!"
echo ""
echo "To run the validator again, execute: ./start-all.sh"
