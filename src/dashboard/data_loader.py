"""Data loading utilities for the validation dashboard."""

import logging
import shutil
import threading
import time
from pathlib import Path
from typing import Dict, List, Optional, Tuple
from datetime import datetime
import pandas as pd
import math
from fnmatch import fnmatch

from dashboard.exclude_utils import get_exclude_tables

logger = logging.getLogger(__name__)


class ValidationDataLoader:
    """Loads and aggregates validation CSV data with thread-safe polling."""

    def __init__(self, output_dir: Path, polling_interval: int = 30, state_manager=None):
        """Initialize data loader.
        
        Args:
            output_dir: Directory containing validation results
            polling_interval: How often to re-read CSV files in seconds (1-300)
            state_manager: Optional StateManager for filtering excluded tables
        """
        self.output_dir = output_dir
        self.polling_interval = max(1, min(300, polling_interval))  # Clamp 1-300
        self.state_manager = state_manager
        
        # File timestamp caching for polling
        self._last_modified: Optional[float] = None
        self._last_read_time: Optional[float] = None
        self._file_cache: Dict[str, Tuple[float, object]] = {}  # {filepath: (timestamp, data)}
        self._cache_lock = threading.Lock()
        
        # Hot-reload support for exclude_tables patterns
        self._exclude_tables_cache: Dict[str, List[str]] = {}  # {schema: [patterns]}
        self._config_path = output_dir.parent / "db_config.yaml"
        self._load_exclude_tables_all_schemas()
        
        # Multi-database support
        self._databases_to_schemas: Optional[Dict[str, List[str]]] = None
        self._load_database_schema_mapping()
        
        # Subscribe to config reload events
        try:
            from validator.pub_sub import ConfigSubscriber
            self._config_subscriber = ConfigSubscriber()
            self._config_subscriber.on_filtering_reload(self._on_filtering_reload)
            logger.debug("Dashboard subscribed to filtering reload events")
        except Exception as e:
            logger.debug(f"Could not subscribe to pub/sub events: {e}")
        
        logger.debug(
            "ValidationDataLoader initialized with polling_interval=%ds",
            self.polling_interval
        )

    @staticmethod
    def _sanitize_for_json(obj):
        """Convert non-JSON-serializable values (like NaN) to None."""
        if isinstance(obj, dict):
            return {k: ValidationDataLoader._sanitize_for_json(v) for k, v in obj.items()}
        elif isinstance(obj, list):
            return [ValidationDataLoader._sanitize_for_json(item) for item in obj]
        elif isinstance(obj, float):
            # Convert NaN and Inf to None for JSON compatibility
            if math.isnan(obj) or math.isinf(obj):
                return None
            return obj
        return obj

    @staticmethod
    def _read_csv_atomic(csv_path: Path, max_retries: int = 3) -> Optional[pd.DataFrame]:
        """Read CSV file with atomic read pattern to prevent race conditions.
        
        Uses copy-to-temp-parse pattern:
        1. Copy CSV to temp file (atomic copy operation)
        2. Parse from temp file
        3. Delete temp file
        
        This prevents reading partial/corrupted files when scheduler is writing.
        
        Args:
            csv_path: Path to CSV file
            max_retries: Maximum number of retries on lock/IO errors
        
        Returns:
            Parsed DataFrame, or None if file cannot be read
        
        Raises:
            OSError: If retries exceeded
        """
        if not csv_path.exists():
            return None
        
        temp_path = csv_path.parent / f".{csv_path.name}.tmp"
        
        for attempt in range(max_retries):
            try:
                # Atomic copy to temp file
                shutil.copy2(csv_path, temp_path)
                
                try:
                    # Parse from temp file (safe copy)
                    df = pd.read_csv(temp_path)
                    return df
                finally:
                    # Clean up temp file
                    temp_path.unlink(missing_ok=True)
            
            except (IOError, OSError, PermissionError) as e:
                # File locked or permission issue, retry with exponential backoff
                if attempt < max_retries - 1:
                    wait_time = min(2 ** attempt, 5)  # Exponential backoff: 1s, 2s, 4s, max 5s
                    logger.debug(
                        "CSV read failed (attempt %d/%d), retrying after %ds: %s",
                        attempt + 1, max_retries, wait_time, str(e)
                    )
                    time.sleep(wait_time)
                else:
                    logger.warning(
                        "Failed to read CSV %s after %d retries: %s",
                        csv_path, max_retries, str(e)
                    )
                    temp_path.unlink(missing_ok=True)
                    return None
            
            except Exception as e:
                logger.warning("Unexpected error reading CSV %s: %s", csv_path, str(e))
                temp_path.unlink(missing_ok=True)
                return None
        
        return None

    def _should_refresh_cache(self, csv_path: Path) -> bool:
        """Check if cache needs refresh based on polling interval and file timestamp.
        
        Args:
            csv_path: Path to CSV file
        
        Returns:
            True if cache should be refreshed, False otherwise
        """
        current_time = time.time()
        
        # Always refresh if never read
        if self._last_read_time is None:
            return True
        
        # Refresh based on polling interval (more aggressive for real-time updates)
        # Check if enough time has passed since last read
        if current_time - self._last_read_time >= self.polling_interval:
            # ALWAYS refresh when interval expires, don't check mtime
            # This ensures we pick up new files immediately
            return True
        
        # Between intervals, only refresh if file was modified
        if current_time - self._last_read_time >= 1.0:  # At least 1 second has passed
            try:
                mtime = csv_path.stat().st_mtime if csv_path.exists() else 0
                if mtime != self._file_cache.get(str(csv_path), (0,))[0]:
                    return True
            except (FileNotFoundError, OSError):
                pass
        
        return False

    @staticmethod
    def _get_codepoint(char: str) -> str:
        """Get Unicode codepoint representation for a character.
        
        Handles multi-character strings (e.g., grapheme clusters) by returning
        the codepoint of the first character or 'N/A' if empty.
        """
        if not char:
            return "N/A"
        try:
            # Use first character for multi-char strings (rare edge case)
            return f"U+{ord(char[0]):04X}"
        except (TypeError, IndexError):
            return "N/A"


    def get_schemas(self) -> List[str]:
        """Get list of schema directories."""
        if not self.output_dir.exists():
            return []
        return sorted([
            d.name for d in self.output_dir.iterdir()
            if d.is_dir() and not d.name.startswith('.')
        ])

    def get_last_modified(self) -> float:
        """Get the most recent modification time of any CSV file."""
        if not self.output_dir.exists():
            return 0.0
        
        latest = 0.0
        for schema_dir in self.output_dir.iterdir():
            if schema_dir.is_dir():
                for csv_file in schema_dir.glob("*_validation.csv"):
                    mtime = csv_file.stat().st_mtime
                    if mtime > latest:
                        latest = mtime
        return latest

    def get_schema_stats(self, schema: str) -> Dict:
        """Get statistics for a schema with atomic CSV polling.
        
        Uses atomic read pattern with exponential backoff to safely read CSVs
        that may be actively written by the scheduler.
        
        Returns:
            Dict with table_count, total_violations, and list of table stats.
        """
        schema_dir = self.output_dir / schema
        if not schema_dir.exists():
            return {"table_count": 0, "total_violations": 0, "tables": []}

        tables = []
        total_violations = 0

        # --- Exclude tables matching exclude_tables patterns ---
        # Use cached patterns (updated via hot-reload if config changed)
        exclude_patterns = self._get_exclude_patterns(schema)

        def is_excluded(table_name):
            for pattern in exclude_patterns:
                if fnmatch(table_name.upper(), pattern):
                    return True
            return False

        for csv_file in sorted(schema_dir.glob("*_validation.csv")):
            table_name = csv_file.stem.replace("_validation", "")
            if is_excluded(table_name):
                continue
            try:
                # Atomic read with retry
                df = self._read_csv_atomic(csv_file)
                if df is None:
                    logger.warning("Failed to read validation CSV %s", csv_file)
                    tables.append({"name": table_name, "violations": 0, "columns_affected": 0, "rows_affected": 0})
                    continue
                violations = int(df["occurrences"].sum()) if "occurrences" in df.columns else 0
                total_violations += violations
                # Count actual affected rows from primary keys file (also atomic)
                affected_rows = 0
                pk_file = schema_dir / f"{table_name}_primary_keys.csv"
                if pk_file.exists():
                    pk_df = self._read_csv_atomic(pk_file)
                    if pk_df is not None:
                        affected_rows = len(pk_df)
                    else:
                        logger.debug("Failed to read primary keys file %s", pk_file)
                tables.append({
                    "name": table_name,
                    "violations": violations,
                    "columns_affected": df["column_name"].nunique() if "column_name" in df.columns else 0,
                    "rows_affected": affected_rows
                })
            except Exception as e:
                logger.warning("Failed to process validation stats for %s: %s", csv_file, e)
                tables.append({"name": table_name, "violations": 0, "columns_affected": 0, "rows_affected": 0})

        return {
            "table_count": len(tables),
            "total_violations": total_violations,
            "tables": tables
        }

    def get_schema_character_distribution(self, schema: str) -> List[Dict]:
        """Get character distribution for pie chart with atomic CSV polling.
        
        Returns a list of character distribution records, each containing:
        - character: The special character
        - codepoint: Unicode codepoint (e.g., U+00A0)
        - count: Total occurrences
        - percentage: Percentage of total violations
        - columns: List of columns containing this character with counts
        - tables: List of tables containing this character
        
        Uses atomic read pattern with exponential backoff to safely read CSVs.
        """
        schema_dir = self.output_dir / schema
        if not schema_dir.exists():
            return []

        char_data: Dict[str, Dict] = {}

        for csv_file in schema_dir.glob("*_validation.csv"):
            table_name = csv_file.stem.replace("_validation", "")
            try:
                # Atomic read with retry
                df = self._read_csv_atomic(csv_file)
                if df is None:
                    logger.debug("Failed to read validation CSV %s", csv_file)
                    continue
                
                if "special_character" in df.columns and "occurrences" in df.columns:
                    for _, row in df.iterrows():
                        char = row["special_character"]
                        
                        # Convert NaN characters to NULL placeholder
                        if pd.isna(char):
                            char = "\x00"  # NULL character placeholder
                        
                        count = int(row["occurrences"])
                        column_name = row.get("column_name", "unknown")
                        
                        if char not in char_data:
                            char_data[char] = {
                                "count": 0,
                                "columns": {},
                                "tables": set()
                            }
                        
                        char_data[char]["count"] += count
                        char_data[char]["tables"].add(table_name)
                        
                        # Track per-column counts (with table prefix for clarity)
                        full_column = f"{table_name}.{column_name}"
                        if full_column not in char_data[char]["columns"]:
                            char_data[char]["columns"][full_column] = 0
                        char_data[char]["columns"][full_column] += count
            except Exception as e:
                logger.debug("Failed to process CSV %s: %s", csv_file, e)
                continue

        total = sum(d["count"] for d in char_data.values())
        if total == 0:
            return []

        result = []
        for char, data in sorted(char_data.items(), key=lambda x: x[1]["count"], reverse=True):
            # Convert columns dict to sorted list (top 10 for brevity)
            columns_list = [
                {"name": col, "count": cnt}
                for col, cnt in sorted(data["columns"].items(), key=lambda x: x[1], reverse=True)[:10]
            ]
            
            result.append({
                "character": char,
                "codepoint": self._get_codepoint(char),
                "count": data["count"],
                "percentage": round(data["count"] / total * 100, 2),
                "columns": columns_list,
                "tables": sorted(data["tables"])
            })
        
        # Sanitize the result to ensure all values are JSON-serializable
        return self._sanitize_for_json(result)

    def get_table_character_distribution(self, schema: str, table: str) -> List[Dict]:
        """Get character distribution for a specific table with atomic CSV polling.
        
        Returns a list of character distribution records, each containing:
        - character: The special character
        - codepoint: Unicode codepoint (e.g., U+00A0)
        - count: Total occurrences
        - percentage: Percentage of total violations
        - columns: List of columns containing this character with row counts
        
        Uses atomic read pattern with exponential backoff to safely read CSVs.
        """
        csv_file = self.output_dir / schema / f"{table}_validation.csv"
        if not csv_file.exists():
            return []

        try:
            # Atomic read with retry
            df = self._read_csv_atomic(csv_file)
            if df is None:
                logger.warning("Failed to read table validation CSV %s.%s", schema, table)
                return []
            
            if "special_character" not in df.columns or "occurrences" not in df.columns:
                return []

            # Aggregate by character and track columns per character
            char_data: Dict[str, Dict] = {}
            for _, row in df.iterrows():
                char = row["special_character"]
                
                # Convert NaN characters to NULL placeholder
                if pd.isna(char):
                    char = "\x00"  # NULL character placeholder
                
                count = int(row["occurrences"])
                column_name = row.get("column_name", "unknown")
                
                if char not in char_data:
                    char_data[char] = {
                        "count": 0,
                        "columns": {}
                    }
                
                char_data[char]["count"] += count
                
                # Track per-column counts and unique affected columns
                if column_name not in char_data[char]["columns"]:
                    char_data[char]["columns"][column_name] = 0
                char_data[char]["columns"][column_name] += count

            total = sum(d["count"] for d in char_data.values())
            if total == 0:
                return []

            result = []
            for char, data in sorted(char_data.items(), key=lambda x: x[1]["count"], reverse=True):
                # Convert columns dict to sorted list with column_name and row_count
                columns_list = [
                    {"column_name": col, "row_count": cnt}
                    for col, cnt in sorted(data["columns"].items(), key=lambda x: x[1], reverse=True)
                ]
                
                result.append({
                    "character": char,
                    "codepoint": self._get_codepoint(char),
                    "count": data["count"],
                    "percentage": round(data["count"] / total * 100, 2),
                    "columns": columns_list
                })
            
            # Sanitize the result to ensure all values are JSON-serializable
            return self._sanitize_for_json(result)
        except Exception as e:
            logger.warning("Failed to get table character distribution for %s.%s: %s", schema, table, e)
            return []

    def get_table_primary_keys(self, schema: str, table: str) -> Dict:
        """Get primary keys for a specific table with atomic CSV polling."""
        csv_file = self.output_dir / schema / f"{table}_primary_keys.csv"
        if not csv_file.exists():
            return {"found": False, "message": "No primary keys file found", "keys": [], "column": None}

        try:
            # Atomic read with retry
            df = self._read_csv_atomic(csv_file)
            if df is None:
                return {"found": False, "message": "Failed to read primary keys file", "keys": [], "column": None}
            
            if df.empty:
                return {"found": True, "message": "No primary keys recorded", "keys": [], "column": None}
            
            # Get primary key column name (first column excluding timestamp_et)
            non_timestamp_cols = [col for col in df.columns if col != "timestamp_et"]
            if not non_timestamp_cols:
                return {"found": True, "message": "No primary key column found", "keys": [], "column": None}
            pk_column = non_timestamp_cols[0]
            
            # Get unique primary key values
            keys = df[pk_column].dropna().unique().tolist()
            
            return {
                "found": True,
                "column": pk_column,
                "count": len(keys),
                "keys": keys  # Return all keys, pagination handled in frontend
            }
        except Exception as e:
            return {"found": False, "message": str(e), "keys": [], "column": None}

    def get_tables_for_schema(self, schema: str) -> List[str]:
        """Get list of tables with validation data for a schema.
        
        Excludes tables that:
        1. Are in the exclude_tables list in db_config.yaml
        2. Were marked as EXCLUDED during validation (if state_manager available)
        """
        schema_dir = self.output_dir / schema
        if not schema_dir.exists():
            return []

        tables = sorted([
            f.stem.replace("_validation", "")
            for f in schema_dir.glob("*_validation.csv")
        ])
        
        # Get exclude patterns from config
        exclude_patterns = self._get_exclude_patterns(schema)
        
        # Filter out excluded tables based on config and/or state manager
        filtered_tables = []
        for table in tables:
            # Check if table matches any exclude pattern in config
            if exclude_patterns and any(fnmatch(table.upper(), pattern) for pattern in exclude_patterns):
                logger.debug("Filtering out excluded table (config): %s.%s", schema, table)
                continue
            
            # Check if table has stop_reason="EXCLUDED" in state manager
            if self.state_manager:
                try:
                    progress = self.state_manager.get_table_progress(schema, table)
                    if progress and progress.get("stop_reason") == "EXCLUDED":
                        logger.debug("Filtering out excluded table (state): %s.%s", schema, table)
                        continue
                except Exception as e:
                    logger.warning("Failed to check exclusion status for %s.%s: %s", schema, table, e)
            
            filtered_tables.append(table)
        
        return filtered_tables

    def get_column_metrics(self, schema: str, table: str) -> Dict:
        """Get column-level performance metrics for a table with atomic CSV polling.
        
        Returns a dict with 'metrics' list, 'total_rows', and 'validation_timestamp' (local timezone),
        including validation time, rows scanned, violations, and performance statistics.
        The validation_timestamp is the last_validation_timestamp from the table's YAML metadata file.
        
        Uses atomic read pattern with exponential backoff to safely read CSVs.
        """
        metrics_file = self.output_dir / schema / f"{table}_column_metrics.csv"
        if not metrics_file.exists():
            return {"metrics": [], "total_rows": 0, "validation_timestamp": ""}
        
        try:
            # Atomic read with retry
            df = self._read_csv_atomic(metrics_file)
            if df is None:
                logger.warning("Failed to read column metrics for %s.%s", schema, table)
                return {"metrics": [], "total_rows": 0, "validation_timestamp": ""}
            
            # Get last_validation_timestamp from the table's YAML metadata
            validation_timestamp_local = ""
            yaml_file = self.output_dir / schema / f"{table}.yaml"
            
            if yaml_file.exists():
                try:
                    import yaml
                    with open(yaml_file, 'r') as f:
                        yaml_data = yaml.safe_load(f)
                    
                    last_validation_time_str = yaml_data.get("last_validation_timestamp")
                    if last_validation_time_str:
                        # Parse ISO format datetime string (includes timezone info)
                        dt = datetime.fromisoformat(last_validation_time_str)
                        # Convert to local time and format nicely
                        local_dt = dt.astimezone()
                        validation_timestamp_local = local_dt.strftime("%Y-%m-%d %H:%M:%S %Z")
                except Exception:
                    pass
            
            # Convert to list of dicts, sorted by validation time (slowest first)
            metrics_list = []
            max_rows_scanned = 0
            
            for _, row in df.iterrows():
                rows_scanned = int(row.get("rows_scanned", 0))
                max_rows_scanned = max(max_rows_scanned, rows_scanned)
                
                metrics_list.append({
                    "column_name": row.get("column_name", "unknown"),
                    "column_type": row.get("column_type", "superset"),
                    "rows_scanned": rows_scanned,
                    "rows_with_violations": int(row.get("rows_with_violations", 0)),
                    "violation_rate_percent": float(row.get("violation_rate_percent", 0)),
                    "validation_time_sec": float(row.get("validation_time_sec", 0)),
                    "rows_per_second": int(row.get("rows_per_second", 0)),
                    "timestamp_et": row.get("timestamp_et", ""),
                })
            
            # Sort by validation time (slowest/most time-consuming first)
            sorted_metrics = sorted(metrics_list, key=lambda x: x["validation_time_sec"], reverse=True)
            
            return {
                "metrics": sorted_metrics,
                "total_rows": max_rows_scanned,
                "validation_timestamp": validation_timestamp_local
            }
            
        except Exception as e:
            logger.debug("Failed to get column metrics for %s.%s: %s", schema, table, e)
            return {"metrics": [], "total_rows": 0, "validation_timestamp": ""}

    def _load_exclude_tables_all_schemas(self, old_cache: Optional[Dict[str, List[str]]] = None) -> None:
        """Load exclude_tables patterns for all schemas from db_config.yaml.
        
        Populates the _exclude_tables_cache with patterns from the config file.
        Called on initialization and on config reload.
        
        Args:
            old_cache: Previous exclude patterns (for detecting new exclusions).
                      If provided, newly excluded tables will have their files deleted.
        """
        new_cache = {}
        
        try:
            # Get all schema directories
            if not self.output_dir.exists():
                logger.debug("Output directory does not exist: %s", self.output_dir)
                self._exclude_tables_cache = new_cache
                return
            
            for schema_dir in self.output_dir.iterdir():
                if schema_dir.is_dir() and not schema_dir.name.startswith('.'):
                    schema_name = schema_dir.name
                    # Load patterns for this schema
                    patterns = get_exclude_tables(self._config_path, schema_name)
                    if patterns:
                        new_cache[schema_name] = patterns
                        logger.debug("Loaded %d exclude patterns for schema %s", len(patterns), schema_name)
            
            # Check for newly excluded tables if old cache provided
            if old_cache is not None:
                self._cleanup_newly_excluded_tables(old_cache, new_cache)
        
        except Exception as e:
            logger.warning("Failed to load exclude_tables from config: %s", e)
        finally:
            self._exclude_tables_cache = new_cache
    
    def _cleanup_newly_excluded_tables(self, old_cache: Dict[str, List[str]], new_cache: Dict[str, List[str]]) -> None:
        """Delete result files for tables that were newly added to exclude_tables.
        
        Compares old and new exclusion patterns to find tables that are now excluded
        but weren't before, then deletes their result files.
        
        Args:
            old_cache: Previous exclude patterns {schema: [patterns]}
            new_cache: New exclude patterns {schema: [patterns]}
        """
        try:
            for schema_name, new_patterns in new_cache.items():
                old_patterns = old_cache.get(schema_name, [])
                
                # Only process if new patterns are more restrictive (more tables excluded)
                if len(new_patterns) <= len(old_patterns):
                    continue
                
                schema_dir = self.output_dir / schema_name
                if not schema_dir.exists():
                    continue
                
                # Find tables that match new patterns but not old patterns
                for result_file in schema_dir.glob("*_validation.csv"):
                    table_name = result_file.stem.replace("_validation", "")
                    table_upper = table_name.upper()
                    
                    matches_new = any(fnmatch(table_upper, pattern) for pattern in new_patterns)
                    matches_old = any(fnmatch(table_upper, pattern) for pattern in old_patterns)
                    
                    # If matches new exclusions but didn't match old ones = newly excluded
                    if matches_new and not matches_old:
                        self._delete_table_result_files(schema_name, table_name)
        
        except Exception as e:
            logger.warning("Error during cleanup of newly excluded tables: %s", e)
    
    def _delete_table_result_files(self, schema: str, table: str) -> None:
        """Delete all result files for a specific table.
        
        Args:
            schema: Schema name
            table: Table name
        """
        schema_dir = self.output_dir / schema
        if not schema_dir.exists():
            return
        
        patterns = [
            f"{table}_validation.csv",
            f"{table}_column_metrics.csv",
            f"{table}_primary_keys.csv",
            f"{table}_violations.csv",
            f"{table}.yaml",
        ]
        
        deleted_count = 0
        total_size = 0
        
        for pattern in patterns:
            for file_path in schema_dir.glob(pattern):
                try:
                    file_size = file_path.stat().st_size
                    file_path.unlink()
                    deleted_count += 1
                    total_size += file_size
                    logger.debug("Deleted result file: %s", file_path.name)
                except Exception as e:
                    logger.warning("Failed to delete %s: %s", file_path, e)
        
        if deleted_count > 0:
            logger.info("Excluded table %s.%s: deleted %d file(s), %d bytes", 
                       schema, table, deleted_count, total_size)
    
    def _get_exclude_patterns(self, schema: str) -> List[str]:
        """Get exclude_tables patterns for a specific schema.
        
        Returns cached patterns (loaded via _load_exclude_tables_all_schemas).
        
        Args:
            schema: Schema name to get patterns for
        
        Returns:
            List of uppercase exclude patterns, or empty list if none configured
        """
        return self._exclude_tables_cache.get(schema, [])
    
    def _on_filtering_reload(self) -> None:
        """Callback triggered when filtering config is reloaded via pub/sub.
        
        Refreshes the exclude_tables patterns cache and automatically deletes
        result files for any newly excluded tables.
        """
        logger.info("Config reload event received, refreshing exclude_tables patterns")
        # Pass old cache so we can detect newly excluded tables and delete their files
        old_cache = dict(self._exclude_tables_cache)
        self._load_exclude_tables_all_schemas(old_cache=old_cache)
    
    def _load_database_schema_mapping(self) -> None:
        """Load database-to-schemas mapping from db_config.yaml.
        
        Supports both single-database and multi-database configurations.
        Builds a dict mapping database aliases to their schemas.
        
        Raises:
            Exception: If configuration loading fails or database config is invalid.
        """
        from validator.config.loader import ConfigLoader
        # Pass explicit config file path to avoid interactive prompts
        config_loader = ConfigLoader(str(self._config_path))
        config = config_loader.load()  # Returns a dict, not an object with attributes
        
        self._databases_to_schemas = {}
        
        # Extract database config (dict access, not attribute access)
        db_config = config.get("database", {})
        
        # Check if multi-database or single-database configuration
        if "databases" in db_config:
            # Multi-database configuration: databases[DB][SCHEMA]
            for db_alias, db_alias_config in db_config["databases"].items():
                schemas = []
                # Try both 'schemas' and 'schema' keys
                if isinstance(db_alias_config, dict):
                    schemas = db_alias_config.get("schemas") or db_alias_config.get("schema", [])
                    if schemas and not isinstance(schemas, (list, tuple)):
                        schemas = [schemas]
                    elif not schemas:
                        schemas = []
                self._databases_to_schemas[db_alias] = list(schemas)
                logger.debug(f"Loaded {len(schemas)} schemas for database '{db_alias}'")
        else:
            # Single-database configuration
            db_alias = "default_database"
            schemas = []
            # Try both 'schemas' and 'schema' keys (schema is more common in YAML)
            schemas = db_config.get("schemas") or db_config.get("schema", [])
            if schemas and not isinstance(schemas, (list, tuple)):
                schemas = [schemas]
            elif not schemas:
                # Fallback: Use SID as schema if no explicit schema list
                if "sid" in db_config:
                    schemas = [db_config["sid"]]
                else:
                    schemas = []
            
            self._databases_to_schemas[db_alias] = list(schemas)
            logger.debug(f"Single-database configuration: 'default_database' with {len(schemas)} schemas")
        
        logger.info(f"Loaded database-schema mapping: {len(self._databases_to_schemas)} database(s)")
    
    def get_databases(self) -> List[str]:
        """Get list of all databases/aliases in the system.
        
        Returns:
            List of database aliases (e.g., ['default_database'] or ['PROD', 'TEST'])
        """
        if self._databases_to_schemas is None:
            self._load_database_schema_mapping()
        return sorted(list(self._databases_to_schemas.keys())) if self._databases_to_schemas else ["default_database"]
    
    def get_schemas_for_database(self, database_alias: str) -> List[str]:
        """Get schemas that belong to a specific database.
        
        Args:
            database_alias: Database alias (e.g., 'default_database' or 'PROD')
        
        Returns:
            List of schema names in the database
        """
        if self._databases_to_schemas is None:
            self._load_database_schema_mapping()
        
        return sorted(self._databases_to_schemas.get(database_alias, []))
