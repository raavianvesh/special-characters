#!/usr/bin/env python
"""Cleanup script to remove validation result files for excluded tables.

This script removes CSV and YAML result files for any tables that are currently
in the exclude_tables list in db_config.yaml. Useful when you want to completely
remove excluded tables from the dashboard and free up disk space.

Usage:
    python src/validator/cleanup_excluded_results.py              # Interactive (asks for confirmation)
    python src/validator/cleanup_excluded_results.py --confirm    # Automatic (no confirmation needed)
    python src/validator/cleanup_excluded_results.py --dry-run    # Preview what would be deleted
"""

import argparse
import logging
import sys
from pathlib import Path
from fnmatch import fnmatch

# Add src directory to path for imports
sys.path.insert(0, str(Path(__file__).parent.parent))

from validator.config import ConfigLoader
from dashboard.exclude_utils import get_exclude_tables

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

PROJECT_ROOT = Path(__file__).parent.parent.parent
OUTPUT_DIR = PROJECT_ROOT / "validation_results"
CONFIG_PATH = PROJECT_ROOT / "db_config.yaml"


def get_result_files_for_table(output_dir: Path, schema: str, table: str) -> list:
    """Get all result files for a given table.
    
    Returns a list of file paths that match the table pattern:
    - table_validation.csv
    - table_column_metrics.csv
    - table_primary_keys.csv
    - table_violations.csv (legacy)
    - table.yaml
    """
    schema_dir = output_dir / schema
    if not schema_dir.exists():
        return []
    
    patterns = [
        f"{table}_validation.csv",
        f"{table}_column_metrics.csv",
        f"{table}_primary_keys.csv",
        f"{table}_violations.csv",
        f"{table}.yaml",
    ]
    
    files = []
    for pattern in patterns:
        matches = list(schema_dir.glob(pattern))
        files.extend(matches)
    
    return files


def cleanup_excluded_tables(dry_run: bool = False, confirm: bool = False) -> None:
    """Remove result files for all excluded tables across all schemas.
    
    Args:
        dry_run: If True, only preview what would be deleted
        confirm: If True, delete without asking for confirmation
    """
    
    if not CONFIG_PATH.exists():
        logger.error(f"Config file not found: {CONFIG_PATH}")
        return
    
    if not OUTPUT_DIR.exists():
        logger.error(f"Output directory not found: {OUTPUT_DIR}")
        return
    
    try:
        config = ConfigLoader(PROJECT_ROOT).load()
    except Exception as e:
        logger.error(f"Failed to load config: {e}")
        return
    
    total_files = 0
    total_size = 0
    deleted_files = 0
    deleted_size = 0
    
    # Process each schema directory
    for schema_dir in sorted(OUTPUT_DIR.iterdir()):
        if not schema_dir.is_dir() or schema_dir.name.startswith('.'):
            continue
        
        schema_name = schema_dir.name
        
        # Get exclude patterns for this schema
        exclude_patterns = get_exclude_tables(CONFIG_PATH, schema_name)
        if not exclude_patterns:
            logger.debug(f"No exclude patterns for schema {schema_name}")
            continue
        
        logger.info(f"Processing schema: {schema_name} ({len(exclude_patterns)} exclusion patterns)")
        
        # Find all result files for this schema
        for result_file in sorted(schema_dir.glob("*_validation.csv")):
            # Extract table name from filename
            table_name = result_file.stem.replace("_validation", "")
            
            # Check if table matches any exclude pattern
            if any(fnmatch(table_name.upper(), pattern) for pattern in exclude_patterns):
                # Get all related files for this table
                files_to_delete = get_result_files_for_table(OUTPUT_DIR, schema_name, table_name)
                
                if files_to_delete:
                    file_size = sum(f.stat().st_size for f in files_to_delete if f.exists())
                    total_files += len(files_to_delete)
                    total_size += file_size
                    
                    logger.info(f"  Will remove {table_name}: {len(files_to_delete)} file(s), {file_size:,} bytes")
                    
                    if not dry_run:
                        try:
                            for file in files_to_delete:
                                if file.exists():
                                    file.unlink()
                                    deleted_files += 1
                                    deleted_size += file.stat().st_size if file.exists() else 0
                            logger.info(f"    [OK] Deleted {len(files_to_delete)} file(s)")
                        except Exception as e:
                            logger.error(f"    [ERROR] Failed to delete files: {e}")
    
    # Summary
    logger.info("")
    logger.info("=" * 70)
    if dry_run:
        logger.info(f"DRY RUN: Would delete {total_files} file(s), {total_size:,} bytes total")
        logger.info("Re-run without --dry-run to actually delete files")
    else:
        logger.info(f"Deleted {deleted_files} file(s), {deleted_size:,} bytes total")
        logger.info("Excluded tables are now removed from validation results")
    logger.info("=" * 70)


def main():
    parser = argparse.ArgumentParser(
        description="Remove validation result files for excluded tables",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  python src/validator/cleanup_excluded_results.py              # Interactive (asks for confirmation)
  python src/validator/cleanup_excluded_results.py --confirm    # Delete without confirmation
  python src/validator/cleanup_excluded_results.py --dry-run    # Preview what would be deleted
        """
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Preview what would be deleted without actually deleting"
    )
    parser.add_argument(
        "--confirm",
        action="store_true",
        help="Delete without asking for confirmation"
    )
    
    args = parser.parse_args()
    
    # If not dry-run and not confirm, ask for confirmation
    if not args.dry_run and not args.confirm:
        logger.warning("This will PERMANENTLY DELETE result files for excluded tables")
        response = input("Are you sure? Type 'yes' to continue: ").strip().lower()
        if response != 'yes':
            logger.info("Cancelled")
            return
    
    cleanup_excluded_tables(dry_run=args.dry_run, confirm=args.confirm)


if __name__ == "__main__":
    main()
