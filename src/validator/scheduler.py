"""
Periodic Validation Scheduler.

Manages scheduled validation runs at schema and table level using APScheduler
with SQLite jobstore for persistence. Implements config file watching for
dynamic job updates without restart.

Job Lifecycle:
- CREATE: Jobs created when schema_scheduling defined in config
- RUN: Jobs execute at configured validation_interval
- DISABLE: Set enabled: false to disable (job removed from scheduler)
- REMOVE: Delete schema from database.schema list entirely (job auto-removed from jobstore)

Job Persistence:
- Jobs stored in: validation_results/scheduler.db (SQLite jobstore)
- Jobstore persists across scheduler restarts (survives cold restarts)
- On startup, scheduler reconciles jobstore against current config:
  * Jobs for schemas NOT in current config are automatically removed
  * Stale/orphaned jobs cannot accumulate
  * Config is the source of truth; jobstore is implementation detail

Features:
- Parse and validate validation_interval (1m-30d range)
- APScheduler with SQLite jobstore persistence and auto-reconciliation
- Config file watcher (watchdog) for dynamic job updates
- Resume-from-checkpoint support via StateManager
- Coalescing enabled to skip overlapping runs
- Graceful shutdown with signal handling
- Automatic cleanup of jobs with missing configuration

Usage:
    scheduler = ValidationScheduler(config_path)
    scheduler.start()  # Blocks until shutdown signal (SIGINT/SIGTERM)
    
    # View jobs: python scheduler_admin.py list
    # Remove specific job: python scheduler_admin.py remove <job_id>
    # Reset all jobs: python scheduler_admin.py reset --confirm
"""

import json
import logging
import os
import re
import signal
import subprocess
import sys
import threading
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Set, Tuple

from .constants import (
    TIME_UNIT_MULTIPLIERS,
    SECONDS_PER_DAY,
    SECONDS_PER_HOUR,
    SECONDS_PER_MINUTE,
    MIN_VALIDATION_INTERVAL_SECONDS,
    MAX_VALIDATION_INTERVAL_SECONDS,
)

try:
    from apscheduler.schedulers.background import BackgroundScheduler
    from apscheduler.jobstores.sqlalchemy import SQLAlchemyJobStore
    from apscheduler.jobstores.memory import MemoryJobStore
    from apscheduler.triggers.interval import IntervalTrigger
    APSCHEDULER_AVAILABLE = True
except ImportError:
    APSCHEDULER_AVAILABLE = False

try:
    from watchdog.observers import Observer
    from watchdog.events import FileSystemEventHandler
    WATCHDOG_AVAILABLE = True
except ImportError:
    WATCHDOG_AVAILABLE = False

from .config import ConfigLoader
from .pub_sub import get_global_publisher
from .error_handler import ErrorHandler


# Module-level function for APScheduler (must not be a bound method)
def _run_validation_job(schema: str, table: Optional[str] = None, database_alias: str = "default_database") -> None:
    """Execute validation job as subprocess with 3-attempt retry logic.
    
    This is a module-level function (not a method) to avoid serialization issues
    with APScheduler's jobstore when trying to pickle instance methods.
    
    Implements retry logic: On failure, retries up to 3 times with exponential
    backoff (1s, 2s, 4s delays). Provides user-friendly messages at each step.
    
    CONCURRENCY PROTECTION:
    APScheduler is configured with job_defaults={'coalesce': True, 'max_instances': 1}
    which prevents overlapping execution. However, this function includes defensive
    checks to log any concurrent execution attempts and prevent duplicate processing.
    
    Args:
        schema: Schema to validate
        table: Optional specific table. Currently informational; validator runs schema-wide
               validation and relies on StateManager to resume from last completed table.
               Future: May support table-specific validation via CLI flags.
        database_alias: Database alias for multi-database support (default: default_database)
    """
    logger = logging.getLogger(__name__)
    
    # Build descriptive message
    if table:
        job_desc = f"{database_alias}.{schema}.{table} (table-level job)"
    else:
        job_desc = f"{database_alias}.{schema} (schema-level job)"
    
    # === CONCURRENCY CHECK: Verify no other instance is already running ===
    # APScheduler's max_instances: 1 should prevent this, but we verify explicitly for safety
    job_lock_file = Path(os.getcwd()) / "validation_results" / f".{schema}_{table or 'schema'}_running.lock"
    
    if job_lock_file.exists():
        # Another instance may be running - check if lock is stale (older than 2 hours)
        lock_age_seconds = time.time() - job_lock_file.stat().st_mtime
        lock_age_hours = lock_age_seconds / 3600
        
        # Format lock age: show seconds if recent, hours if old
        if lock_age_seconds < 300:  # Less than 5 minutes
            lock_age_display = f"{lock_age_seconds:.0f}s"
        else:
            lock_age_display = f"{lock_age_hours:.2f}h"
        
        if lock_age_seconds < 7200:  # 2 hours = 7200 seconds
            logger.warning(
                "================================================================================\n"
                "CONCURRENCY DETECTED: Job for %s appears to be already running.\n"
                "  Lock file age: %s\n"
                "  Lock file: %s\n"
                "  APScheduler coalesce=True, max_instances=1 should prevent concurrent execution.\n"
                "  This warning indicates a potential race condition or scheduler misconfiguration.\n"
                "  Skipping this execution to prevent duplicate processing.\n"
                "================================================================================",
                job_desc, lock_age_display, job_lock_file
            )
            print(f"\n[WARNING] Concurrent execution detected for {job_desc}")
            print(f"[WARNING] Job is already running (lock age: {lock_age_display})")
            print(f"[WARNING] Skipping this execution to prevent duplicate processing")
            return  # Skip this execution
        else:
            # Stale lock file - clean it up
            lock_age_display_stale = f"{lock_age_hours:.2f}h"
            logger.info(
                "Removing stale lock file for %s (age: %s): %s",
                job_desc, lock_age_display_stale, job_lock_file
            )
            try:
                job_lock_file.unlink()
                logger.debug("Stale lock file removed successfully")
            except OSError as e:
                logger.warning(
                    "Could not remove stale lock file for %s: %s. Proceeding with caution.",
                    job_desc, e
                )
    
    # Create lock file to mark this job as running
    try:
        job_lock_file.parent.mkdir(parents=True, exist_ok=True)
        job_lock_file.touch(exist_ok=True)
        logger.debug("Created job lock file: %s", job_lock_file)
    except OSError as e:
        logger.warning("Could not create job lock file: %s. Proceeding anyway.", e)
    
    logger.info("=" * 80)
    logger.info("JOB EXECUTION: Starting validation for %s", job_desc)
    logger.info("=" * 80)
    logger.debug("Timestamp: %s", datetime.now().isoformat())
    
    # Build command
    # Use absolute path to Python executable
    python_exe = Path(sys.executable).resolve()
    
    # Verify Python executable exists
    if not python_exe.exists():
        logger.error("Python executable not found at: %s", python_exe)
        logger.error("This typically means the virtual environment may have been deleted or moved")
        print(f"\n[ERROR] Python executable not found: {python_exe}")
        raise FileNotFoundError(f"Python executable not found: {python_exe}")
    
    # Use list format - works cross-platform on Unix and Windows
    cmd = [str(python_exe), "-m", "validator", "--resume"]
    logger.debug("Command: %s", ' '.join(cmd))
    logger.debug("Python executable: %s (exists: %s)", python_exe, python_exe.exists())
    
    # Prepare environment for subprocess
    env = os.environ.copy()
    # Add src directory to PYTHONPATH so validator module can be found
    src_path = str(Path(__file__).parent.parent)  # src directory
    if "PYTHONPATH" in env:
        env["PYTHONPATH"] = f"{src_path}{os.pathsep}{env['PYTHONPATH']}"
    else:
        env["PYTHONPATH"] = src_path
    logger.debug("PYTHONPATH: %s", env.get("PYTHONPATH"))
    
    # Retry logic: attempt up to 1 time (no retries to avoid account lockout)
    max_retries = 1
    try:
        for attempt in range(max_retries):
            try:
                # Run validator as subprocess
                logger.debug("Spawning validator subprocess (attempt %d/%d)...", attempt + 1, max_retries)
                
                result = subprocess.run(
                    cmd,
                    capture_output=True,
                    text=True,
                    timeout=3600,  # 1 hour timeout
                    env=env,  # Pass environment with PYTHONPATH
                )
                
                logger.debug("Subprocess returned with code: %d", result.returncode)
                
                if result.returncode == 0:
                    logger.info("=" * 80)
                    logger.info("[OK] Validation for %s completed successfully", job_desc)
                    logger.info("=" * 80)
                    return  # Success - exit retry loop
                else:
                    # Non-zero exit code - may be retryable
                    error_msg = f"Validation for {job_desc} failed with return code {result.returncode}"
                    
                    # Always log subprocess output for debugging
                    if result.stdout:
                        logger.debug("Subprocess STDOUT:\n%s", result.stdout)
                    if result.stderr:
                        logger.error("Subprocess STDERR:\n%s", result.stderr)
                    
                    if attempt < max_retries - 1:
                        # Not the last attempt - prepare to retry
                        delay = 2 ** attempt  # Exponential backoff: 1s, 2s, 4s
                        logger.warning(
                            "[ERROR] %s (attempt %d/%d). Retrying in %ds...",
                            error_msg, attempt + 1, max_retries, delay
                        )
                        print(f"\n[WARNING] {error_msg}")
                        print(f"[INFO] Retrying in {delay} seconds... (attempt {attempt + 1}/{max_retries})")
                        time.sleep(delay)
                    else:
                        # Last attempt failed
                        logger.error("=" * 80)
                        logger.error("[ERROR] %s (attempt %d/%d) - Max retries exceeded", 
                                    error_msg, attempt + 1, max_retries)
                        logger.error("=" * 80)
                        print(f"\n[ERROR] {error_msg}")
                        print(f"[ERROR] All {max_retries} retry attempts failed")
                        # Log full output even on success logging
                        if result.stderr:
                            logger.error("Last STDERR output:\n%s", result.stderr)
                            print(f"[ERROR] STDERR:\n{result.stderr}")
                        if result.stdout:
                            logger.error("Last STDOUT output:\n%s", result.stdout)
                            print(f"[ERROR] STDOUT:\n{result.stdout}")
            
            except subprocess.TimeoutExpired:
                error_msg = f"Validation for {job_desc} timed out (1 hour)"
                
                if attempt < max_retries - 1:
                    delay = 2 ** attempt
                    logger.warning(
                        "[TIMEOUT] %s (attempt %d/%d). Retrying in %ds...",
                        error_msg, attempt + 1, max_retries, delay
                    )
                    print(f"\n[WARNING] {error_msg}")
                    print(f"[INFO] Retrying in {delay} seconds... (attempt {attempt + 1}/{max_retries})")
                    time.sleep(delay)
                else:
                    logger.error("=" * 80)
                    logger.error("[TIMEOUT] %s (attempt %d/%d) - Max retries exceeded",
                                error_msg, attempt + 1, max_retries)
                    logger.error("=" * 80)
                    print(f"\n[ERROR] {error_msg}")
                    print(f"[ERROR] All {max_retries} retry attempts timed out")
            
            except Exception as e:
                error_msg = f"Failed to run validation for {job_desc}: {str(e)}"
                
                if attempt < max_retries - 1:
                    delay = 2 ** attempt
                    logger.warning(
                        "[ERROR] %s (attempt %d/%d). Retrying in %ds...",
                        error_msg, attempt + 1, max_retries, delay
                    )
                    print(f"\n[WARNING] {error_msg}")
                    print(f"[INFO] Retrying in {delay} seconds... (attempt {attempt + 1}/{max_retries})")
                    time.sleep(delay)
                else:
                    logger.error("=" * 80)
                    logger.error("[ERROR] %s (attempt %d/%d) - Max retries exceeded",
                                error_msg, attempt + 1, max_retries)
                    logger.error("=" * 80)
                    logger.error("Exception: %s", str(e), exc_info=True)
                    print(f"\n[ERROR] {error_msg}")
                    print(f"[ERROR] All {max_retries} retry attempts failed")
    
    finally:
        # === CLEANUP: Remove lock file when job completes (success or failure) ===
        try:
            if job_lock_file.exists():
                job_lock_file.unlink()
                logger.debug("Job lock file removed: %s", job_lock_file)
        except OSError as e:
            logger.warning(
                "Could not remove job lock file for %s (cleanup may impact next scheduled run): %s",
                job_desc, e
            )


class IntervalValidator:
    """Validates and converts validation_interval strings."""
    
    # Unit conversions to seconds
    UNIT_TO_SECONDS = TIME_UNIT_MULTIPLIERS
    MIN_SECONDS = MIN_VALIDATION_INTERVAL_SECONDS  # 1 minute
    MAX_SECONDS = MAX_VALIDATION_INTERVAL_SECONDS  # 30 days
    
    @staticmethod
    def parse_interval(interval_str: str) -> int:
        """Parse interval string to seconds with validation.
        
        Args:
            interval_str: Format: {N}[smhd] (e.g., '30m', '24h', '7d')
        
        Returns:
            Total seconds for the interval
        
        Raises:
            ValueError: If format invalid or bounds exceeded
        """
        if not interval_str or not interval_str.strip():
            raise ValueError("Interval string cannot be empty")
        
        match = re.match(r'^(\d+)([smhd])$', interval_str.strip())
        if not match:
            raise ValueError(
                f"Invalid interval format '{interval_str}'. "
                f"Expected {{N}}[smhd] (e.g., '30m', '24h', '7d')"
            )
        
        amount, unit = match.groups()
        amount = int(amount)
        total_seconds = amount * IntervalValidator.UNIT_TO_SECONDS[unit]
        
        if total_seconds < IntervalValidator.MIN_SECONDS:
            raise ValueError(
                f"Interval '{interval_str}' ({total_seconds}s) is below minimum of 1 minute"
            )
        
        if total_seconds > IntervalValidator.MAX_SECONDS:
            raise ValueError(
                f"Interval '{interval_str}' ({total_seconds}s) exceeds maximum of 30 days"
            )
        
        return total_seconds


if WATCHDOG_AVAILABLE:
    class ConfigWatcher(FileSystemEventHandler):
        """Watches db_config.yaml for changes and triggers scheduler updates."""
        
        def __init__(self, config_path: Path, callback: Callable, logger: logging.Logger, debounce_seconds: float = 2.0):
            """Initialize config watcher.
            
            Args:
                config_path: Path to db_config.yaml
                callback: Function to call when config changes
                logger: Logger instance
                debounce_seconds: Delay before responding to config changes (default: 2.0 seconds)
            """
            self.config_path = config_path
            self.callback = callback
            self.logger = logger
            self.last_modified = time.time() if config_path.exists() else 0
            self.debounce_seconds = debounce_seconds
            self.last_trigger = 0
        
        def on_modified(self, event):
            """Handle file modification events."""
            if event.is_directory:
                return
            
            # Check if it's our config file
            event_path = Path(event.src_path)
            if event_path.resolve() != self.config_path.resolve():
                return
            
            # Debounce: wait 2 seconds before triggering (multiple events may fire)
            current_time = time.time()
            if current_time - self.last_trigger < self.debounce_seconds:
                return
            
            self.last_trigger = current_time
            self.logger.info("Config file changed, triggering scheduler update")
            self.callback()
else:
    class ConfigWatcher:
        """Stub ConfigWatcher when watchdog is not available."""
        def __init__(self, config_path: Path, callback: Callable, logger: logging.Logger, debounce_seconds: float = 2.0):
            self.logger = logger
            self.logger.warning("watchdog not installed, config file watching disabled")


class ValidationScheduler:
    """Manages periodic validation scheduling with config watching."""
    
    def __init__(self, config_path: Path, output_dir: Optional[Path] = None):
        """Initialize scheduler.
        
        Args:
            config_path: Path to db_config.yaml
            output_dir: Output directory (defaults to validation_results/)
        """
        self.config_path = Path(config_path)
        self.output_dir = Path(output_dir) if output_dir else Path("validation_results")
        self.logger = self._setup_logging()
        
        # Check dependencies
        if not APSCHEDULER_AVAILABLE:
            self.logger.error("APScheduler not installed. Install with: pip install apscheduler")
            raise ImportError("APScheduler required for scheduler")
        
        if not WATCHDOG_AVAILABLE:
            self.logger.warning("Watchdog not installed. Config changes won't be detected. "
                              "Install with: pip install watchdog")
        
        # Jobstore path
        self.jobstore_db = self.output_dir / "scheduler.db"
        
        # State manager for checking if initial validation has completed (lazy load)
        self._state_manager: Optional[Any] = None
        
        # Track last poll time for detecting newly completed tables
        self._last_poll_time: Optional[str] = None
        self._known_completed_tables: Set[str] = set()  # {schema.table}
        
        # Scheduler and state
        self.scheduler: Optional[BackgroundScheduler] = None
        self.current_config: Dict[str, Any] = {}
        # Use pub/sub for config changes instead of locks
        from .pub_sub import get_global_publisher
        self._config_publisher = get_global_publisher()
        # Subscribe to validation complete events to add newly validated tables to schedule
        self._config_publisher.subscribe_validation_complete(self._handle_validation_complete)
        self.config_watcher: Optional[Observer] = None
        self.scheduled_jobs: Dict[str, str] = {}  # {job_id: job_name}
        
        # Shutdown flag
        self.should_shutdown = False
        
        # Load initial config
        self._load_config()
        
        self.logger.info(
            "ValidationScheduler initialized with config: %s, jobstore: %s",
            self.config_path, self.jobstore_db
        )
    
    def _setup_logging(self) -> logging.Logger:
        """Setup logging for scheduler to both file and console."""
        logger = logging.getLogger("scheduler")
        if not logger.handlers:
            formatter = logging.Formatter(
                '%(asctime)s - %(name)s - %(levelname)s - %(message)s'
            )
            
            # File handler - write to scheduler.log
            log_file = self.output_dir / "scheduler.log"
            file_handler = logging.FileHandler(log_file, encoding='utf-8')
            file_handler.setFormatter(formatter)
            file_handler.setLevel(logging.DEBUG)
            logger.addHandler(file_handler)
            
            # Console handler - write to stdout
            console_handler = logging.StreamHandler(sys.stdout)
            console_handler.setFormatter(formatter)
            console_handler.setLevel(logging.INFO)
            logger.addHandler(console_handler)
            
            logger.setLevel(logging.DEBUG)
        return logger
    
    def _load_config(self) -> None:
        """Load configuration from YAML file."""
        import yaml
        
        try:
            with open(self.config_path, 'r', encoding='utf-8') as f:
                self.current_config = yaml.safe_load(f) or {}
            self.logger.debug("Loaded config from %s", self.config_path)
            # Auto-migrate old flat scheduling format to nested format
            self._normalize_scheduling_config()
        except Exception as e:
            self.logger.error("Failed to load config: %s", str(e))
            raise
    
    def _extract_scheduling_config(self) -> Dict[str, Any]:
        """Extract scheduling configuration from loaded config.
        
        Returns:
            Dict with global and database/schema/table-level intervals
        """
        scheduling = self.current_config.get("scheduling", {})
        
        # Support both old (scheduling.interval) and new (scheduling.defaults) paths
        defaults = scheduling.get("defaults", {})
        if not defaults and "interval" in scheduling:
            defaults = scheduling.get("interval", {})
        
        return {
            "defaults": defaults,
            "databases": scheduling.get("databases", {}),
            "schemas": scheduling.get("schemas", {}),  # Legacy flat format
        }
    
    def _normalize_scheduling_config(self) -> None:
        """Auto-convert old flat scheduling format to nested at load time.
        
        If scheduling.schemas exists without scheduling.databases, this method
        wraps schemas into nested format under 'default_database' alias.
        Modifies self.current_config in-place.
        """
        scheduling = self.current_config.get("scheduling", {})
        
        if not isinstance(scheduling, dict):
            return
        
        has_schemas = bool(scheduling.get("schemas"))
        has_databases = bool(scheduling.get("databases"))
        
        if has_schemas and not has_databases:
            # Migrate: wrap schemas into nested format
            self.logger.info(
                "Auto-migrating scheduling from flat format (schemas) to nested format (databases)"
            )
            schemas = scheduling.get("schemas", {})
            scheduling["databases"] = {
                "default_database": {
                    "schemas": schemas
                }
            }
            self.current_config["scheduling"] = scheduling
            self.logger.debug("Scheduling migrated to nested format under 'default_database'")
    
    def _migrate_job_ids(self) -> None:
        """Migrate existing job IDs from old format to new database-aware format.
        
        Renames jobs from 'validate-SCHEMA[-TABLE]' to 'validate-DB-SCHEMA[-TABLE]'
        on first startup. Maps schemas to 'default_database' for legacy jobs.
        
        This ensures old jobs use the new naming convention after upgrade.
        """
        if not self.scheduler:
            return
        
        jobs_to_migrate = []
        
        for job in self.scheduler.get_jobs():
            job_id = job.id
            
            # Skip jobs that already have database prefix (new format)
            # New format has pattern: validate-{db}-{schema} with at least 3 parts
            if job_id.startswith("validate-"):
                parts = job_id.split("-")
                # Old format: validate-schema or validate-schema-table (2 or 3 parts)
                # New format: validate-db-schema or validate-db-schema-table (3 or 4+ parts)
                # To distinguish: if 2nd part looks like schema (uppercase), it's old format
                if len(parts) >= 2:
                    second_part = parts[1]
                    # If second part is all letters, likely old format
                    if second_part and all(c.isalpha() or c == '_' for c in second_part):
                        jobs_to_migrate.append(job_id)
        
        if not jobs_to_migrate:
            self.logger.debug("No old-format job IDs found - migration not needed")
            return
        
        self.logger.info("Detected %d old-format job IDs, auto-renaming...", len(jobs_to_migrate))
        
        for old_job_id in jobs_to_migrate:
            try:
                job = self.scheduler.get_job(old_job_id)
                if not job:
                    continue
                
                # Parse old job ID: validate-schema or validate-schema-table
                parts = old_job_id.split("-", 2)  # Split on first 2 dashes
                if len(parts) < 2:
                    continue
                
                schema = parts[1].upper()
                table = parts[2].upper() if len(parts) > 2 else None
                
                # New job ID with database prefix: validate-db-schema[-table]
                new_job_id = self._build_job_id("default_database", schema, table)
                
                self.logger.info(
                    "Migrating job ID: %s -> %s",
                    old_job_id, new_job_id
                )
                
                # Create new job with migrated ID
                if table:
                    new_kwargs = {"schema": schema, "table": table, "database_alias": "default_database"}
                else:
                    new_kwargs = {"schema": schema, "table": None, "database_alias": "default_database"}
                
                self.scheduler.add_job(
                    _run_validation_job,
                    job.trigger,
                    id=new_job_id,
                    name=job.name,
                    kwargs=new_kwargs,
                    replace_existing=True,
                )
                
                # Remove old job
                self.scheduler.remove_job(old_job_id)
                self.logger.info("Job migration complete: %s", new_job_id)
            
            except Exception as e:
                self.logger.error(
                    "Failed to migrate job %s: %s",
                    old_job_id, str(e)
                )
    
    def _build_job_id(self, database_alias: str, schema: str, table: Optional[str] = None) -> str:
        """Build unique job ID for database/schema or table.
        
        Args:
            database_alias: Database alias
            schema: Schema name
            table: Optional table name
        
        Returns:
            Job ID string in format 'validate-{DB}-{SCHEMA}[-{TABLE}]'
        """
        if table:
            return f"validate-{database_alias.lower()}-{schema.lower()}-{table.lower()}"
        return f"validate-{database_alias.lower()}-{schema.lower()}"
    
    def _is_validation_enabled(self, database_alias: str, schema: str, table: Optional[str] = None) -> bool:
        """Check if validation is enabled for database/schema/table.
        
        Checks both scheduling.enabled flags AND filtering config (include/exclude_tables).
        
        Priority for "enabled" flag (table > schema > database > global):
        1. Table-level: scheduling.databases[DB].schemas[SCHEMA].tables[TABLE].enabled
        2. Schema-level: scheduling.databases[DB].schemas[SCHEMA].enabled
        3. Database-level: scheduling.databases[DB].enabled
        4. Default: True (validation enabled unless explicitly disabled)
        
        Additionally checks filtering config:
        - Table must be in include_tables (if specified)
        - Table must NOT be in exclude_tables
        
        Args:
            database_alias: Database alias
            schema: Schema name
            table: Optional table name
        
        Returns:
            True if validation enabled, False if disabled
        """
        # First check filtering config (include_tables/exclude_tables)
        if table and self._is_table_filtered_out(schema, table):
            return False
        
        databases = self.current_config.get("scheduling", {}).get("databases", {})
        if not isinstance(databases, dict) or database_alias not in databases:
            return True
        
        db_config = databases[database_alias]
        if not isinstance(db_config, dict):
            return True
        
        schemas = db_config.get("schemas", {})
        if not isinstance(schemas, dict) or schema not in schemas:
            return True
        
        schema_config = schemas[schema]
        if not isinstance(schema_config, dict):
            return True
        
        # Check table-level enabled flag
        if table:
            tables = schema_config.get("tables", {})
            if isinstance(tables, dict) and table in tables:
                table_config = tables[table]
                if isinstance(table_config, dict) and "enabled" in table_config:
                    return bool(table_config.get("enabled", True))
        
        # Check schema-level enabled flag
        if "enabled" in schema_config:
            return bool(schema_config.get("enabled", True))
        
        # Check database-level enabled flag
        if "enabled" in db_config:
            return bool(db_config.get("enabled", True))
        
        # Default: enabled
        return True
    
    def _is_table_filtered_out(self, schema: str, table: str) -> bool:
        """Check if a table is filtered out by include_tables/exclude_tables config.
        
        A table is filtered out if:
        1. It's NOT in include_tables (when include_tables is specified)
        2. It's in exclude_tables
        
        Args:
            schema: Schema name
            table: Table name
            
        Returns:
            True if the table is filtered out and should NOT be scheduled
        """
        import fnmatch
        
        filtering = self.current_config.get("filtering", {})
        schema_upper = schema.upper()
        table_upper = table.upper()
        
        # Get schema-specific filtering config
        if schema_upper not in filtering:
            # No filtering defined for this schema - table is NOT filtered out
            return False
        
        schema_config = filtering[schema_upper]
        if not isinstance(schema_config, dict):
            return False
        
        include_tables = schema_config.get("include_tables", [])
        exclude_tables = schema_config.get("exclude_tables", [])
        
        # Check include_tables first
        if include_tables:
            # If include_tables is specified, table must match one of the patterns
            included = False
            for pattern in include_tables:
                if fnmatch.fnmatch(table_upper, pattern.upper()):
                    included = True
                    break
            if not included:
                # Table is NOT in include_tables - it's filtered out
                return True
        
        # Check exclude_tables
        for pattern in exclude_tables:
            if fnmatch.fnmatch(table_upper, pattern.upper()):
                # Table matches exclude pattern - it's filtered out
                return True
        
        # Table is not filtered out
        return False
    
    def _cleanup_validation_results(self, schema: str, table: str) -> int:
        """Clean up validation result files for an excluded table.
        
        Removes CSV and YAML files for a table that has been moved to exclude_tables.
        
        Args:
            schema: Schema name
            table: Table name
            
        Returns:
            Number of files deleted
        """
        from pathlib import Path
        
        # Construct output directory path
        output_dir = Path(self.config_path).parent / "validation_results" / schema
        if not output_dir.exists():
            return 0
        
        # Patterns for result files
        patterns = [
            f"{table}_validation.csv",
            f"{table}_column_metrics.csv",
            f"{table}_primary_keys.csv",
            f"{table}_violations.csv",
            f"{table}.yaml",
        ]
        
        deleted_count = 0
        for pattern in patterns:
            for result_file in output_dir.glob(pattern):
                try:
                    result_file.unlink()
                    deleted_count += 1
                    self.logger.debug("Deleted result file: %s", result_file)
                except Exception as e:
                    self.logger.warning("Failed to delete %s: %s", result_file, e)
        
        if deleted_count > 0:
            self.logger.info(
                "Cleaned up %d validation result file(s) for excluded table %s.%s",
                deleted_count, schema, table
            )
        
        return deleted_count
    
    def _get_job_interval_seconds(self, database_alias: str, schema: str, table: Optional[str] = None) -> int:
        """Get validation interval for database/schema/table.
        
        Priority (table > schema > database > global):
        1. Table-level: scheduling.databases[DB].schemas[SCHEMA].tables[TABLE].validation_interval
        2. Schema-level: scheduling.databases[DB].schemas[SCHEMA].validation_interval
        3. Database-level: scheduling.databases[DB].validation_interval
        4. Global: scheduling.defaults.validation_interval
        
        Args:
            database_alias: Database alias
            schema: Schema name
            table: Optional table name
        
        Returns:
            Interval in seconds
        """
        databases = self.current_config.get("scheduling", {}).get("databases", {})
        if not isinstance(databases, dict) or database_alias not in databases:
            # Fallback to global
            return self._get_global_interval()
        
        db_config = databases[database_alias]
        if not isinstance(db_config, dict):
            return self._get_global_interval()
        
        schemas = db_config.get("schemas", {})
        if not isinstance(schemas, dict) or schema not in schemas:
            # Schema not in database config, use database or global
            interval_str = db_config.get("validation_interval")
            if interval_str:
                try:
                    return IntervalValidator.parse_interval(interval_str)
                except ValueError as e:
                    self.logger.warning(
                        "Invalid interval for database %s: %s, using global default",
                        database_alias, str(e)
                    )
            return self._get_global_interval()
        
        schema_config = schemas[schema]
        if not isinstance(schema_config, dict):
            return self._get_global_interval()
        
        # Check table-level interval
        if table:
            tables = schema_config.get("tables", {})
            if isinstance(tables, dict) and table in tables:
                table_config = tables[table]
                if isinstance(table_config, dict):
                    interval_str = table_config.get("validation_interval")
                    if interval_str:
                        try:
                            return IntervalValidator.parse_interval(interval_str)
                        except ValueError as e:
                            self.logger.warning(
                                "Invalid interval for %s.%s.%s: %s, using schema default",
                                database_alias, schema, table, str(e)
                            )
        
        # Check schema-level interval
        interval_str = schema_config.get("validation_interval")
        if interval_str:
            try:
                return IntervalValidator.parse_interval(interval_str)
            except ValueError as e:
                self.logger.warning(
                    "Invalid interval for %s.%s: %s, using database default",
                    database_alias, schema, str(e)
                )
        
        # Check database-level interval
        interval_str = db_config.get("validation_interval")
        if interval_str:
            try:
                return IntervalValidator.parse_interval(interval_str)
            except ValueError as e:
                self.logger.warning(
                    "Invalid interval for database %s: %s, using global default",
                    database_alias, str(e)
                )
        
        # Use global default
        return self._get_global_interval()
    
    def _get_global_interval(self) -> int:
        """Get global default validation interval.
        
        Returns:
            Interval in seconds
        """
        scheduling = self.current_config.get("scheduling", {})
        global_interval = (
            scheduling.get("defaults", {}).get("validation_interval") or
            scheduling.get("interval", {}).get("validation_interval") or
            "24h"
        )
        try:
            return IntervalValidator.parse_interval(global_interval)
        except ValueError as e:
            self.logger.error(
                "Invalid global interval '%s': %s, defaulting to 24h",
                global_interval, str(e)
            )
            return IntervalValidator.parse_interval("24h")
    
    def _create_scheduler(self) -> BackgroundScheduler:
        """Create APScheduler with SQLAlchemy jobstore.
        
        Returns:
            Configured BackgroundScheduler instance
        """
        # Ensure output directory exists
        self.output_dir.mkdir(parents=True, exist_ok=True)
        
        # SQLAlchemy jobstore URL (convert Path to URL-safe string)
        # Use pathlib's as_posix() for cross-platform compatibility
        jobstore_url = f"sqlite:///{self.jobstore_db.as_posix()}"
        
        jobstore = SQLAlchemyJobStore(
            url=jobstore_url
        )
        
        scheduler_config = {
            'apscheduler.jobstores.default': jobstore,
            'apscheduler.jobstores.memory': MemoryJobStore(),  # For internal jobs that can't be pickled
            'apscheduler.timezone': 'UTC',
        }
        
        scheduler = BackgroundScheduler(
            job_defaults={'coalesce': True, 'max_instances': 1}
        )
        scheduler.configure(scheduler_config)
        
        return scheduler
    
    @property
    def state_manager(self) -> Any:
        """Lazy load StateManager to avoid import issues in scheduler_daemon.
        
        Returns:
            StateManager instance
        
        Note:
            Uses project_root (parent of output_dir) to match validator's StateManager path.
            Both validator and scheduler must use the same database file.
        """
        if self._state_manager is None:
            from .state_manager import StateManager
            # Use project root (parent of output_dir) to match validator's state database location
            project_root = self.output_dir.parent
            self._state_manager = StateManager(project_root)
        return self._state_manager
    
    def _has_initial_validation_completed(self, schema: str, table: Optional[str] = None) -> bool:
        """Check if initial validation has been completed for a resource.
        
        Prevents scheduler from activating jobs for resources that have never
        been validated. This ensures baseline state exists for growth detection
        and proper resumption behavior.
        
        Args:
            schema: Schema name to check
            table: Optional table name. If None, checks if any table in schema has been validated.
        
        Returns:
            True if initial validation completed, False otherwise
        """
        try:
            if table:
                # Check specific table for any completion record
                progress = self.state_manager.get_table_progress(schema, table)
                return progress is not None
            else:
                # Check if any tables in schema have been processed
                processed_tables = self.state_manager.get_processed_tables(schema)
                return len(processed_tables) > 0
        except Exception as e:
            self.logger.warning(
                "Error checking initial validation status for %s.%s: %s",
                schema, table or "(schema-level)", str(e)
            )
            return False
    
    def _handle_validation_complete(self, event) -> None:
        """Handle validation complete event from pub/sub.
        
        Called when a table completes its initial validation. Checks if the table
        is configured for scheduling and if so, triggers a reschedule to add it.
        
        Args:
            event: TableValidationCompleteEvent with database_alias, schema, table, total_rows
        """
        try:
            database_alias = event.database_alias
            schema = event.schema
            table = event.table
            
            self.logger.info(
                "Received validation complete event: %s.%s.%s (%d rows)",
                database_alias, schema, table, event.total_rows
            )
            
            # Check if this specific database.schema.table is configured for scheduling
            scheduling = self.current_config.get("scheduling", {})
            databases = scheduling.get("databases", {})
            
            # Look for the specific database alias from the event
            db_config = databases.get(database_alias, {})
            if not db_config.get("enabled", True):
                self.logger.debug(
                    "Database %s is disabled in scheduling config",
                    database_alias
                )
                return
                
            schemas = db_config.get("schemas", {})
            schema_config = schemas.get(schema, {})
            if not schema_config.get("enabled", True):
                self.logger.debug(
                    "Schema %s.%s is disabled in scheduling config",
                    database_alias, schema
                )
                return
            
            tables = schema_config.get("tables", {})
            if table in tables:
                table_config = tables[table]
                if table_config.get("enabled", True):
                    self.logger.info(
                        "Table %s.%s.%s is configured for scheduling, triggering reschedule",
                        database_alias, schema, table
                    )
                    # Reschedule to pick up the newly completed table
                    self._schedule_jobs()
                    return
            
            self.logger.debug(
                "Table %s.%s.%s completed but not configured for scheduling",
                database_alias, schema, table
            )
                
        except Exception as e:
            self.logger.warning("Error handling validation complete event: %s", str(e))
    
    def _poll_for_completed_tables(self) -> None:
        """Poll state database for newly completed tables.
        
        SQLite doesn't support change notifications, so we poll periodically.
        This method queries the processed_tables table and detects new entries
        since the last poll. When new tables are found, it triggers a reschedule.
        
        Called by a scheduled job at configurable interval (default: 30 seconds).
        """
        try:
            # Query all completed tables from state database
            from .state_manager import ProcessedTable
            from sqlalchemy.orm import Session
            
            with Session(self.state_manager.engine) as session:
                completed = session.query(ProcessedTable).all()
                current_completed = {
                    f"{row.schema_name}.{row.table_name}" for row in completed
                }
            
            # Find newly completed tables
            newly_completed = current_completed - self._known_completed_tables
            
            if newly_completed:
                self.logger.info(
                    "[POLL] Detected %d newly completed tables: %s",
                    len(newly_completed),
                    list(newly_completed)[:5]  # Log first 5 for brevity
                )
                
                # Update known set
                self._known_completed_tables = current_completed
                
                # Check if any newly completed tables are configured for scheduling
                scheduling = self.current_config.get("scheduling", {})
                databases = scheduling.get("databases", {})
                
                should_reschedule = False
                for table_key in newly_completed:
                    schema, table = table_key.split(".", 1)
                    
                    # Check all database configs for this schema.table
                    for db_alias, db_config in databases.items():
                        if not db_config.get("enabled", True):
                            continue
                        
                        schemas = db_config.get("schemas", {})
                        schema_config = schemas.get(schema, {})
                        if not schema_config.get("enabled", True):
                            continue
                        
                        tables = schema_config.get("tables", {})
                        if table in tables and tables[table].get("enabled", True):
                            self.logger.info(
                                "[POLL] Table %s.%s is configured for scheduling, will reschedule",
                                schema, table
                            )
                            should_reschedule = True
                            break
                    
                    if should_reschedule:
                        break
                
                if should_reschedule:
                    self._schedule_jobs()
            else:
                self.logger.debug("[POLL] No newly completed tables detected")
                
        except Exception as e:
            self.logger.warning("[POLL] Error polling for completed tables: %s", str(e))
    
    def _get_poll_interval_seconds(self) -> int:
        """Get polling interval from config (default: 30 seconds).
        
        Returns:
            Polling interval in seconds
        """
        scheduling = self.current_config.get("scheduling", {})
        config_watcher = scheduling.get("config_watcher", {})
        return config_watcher.get("poll_interval_seconds", 30)

    def _schedule_jobs(self) -> None:
        """Schedule validation jobs based on current config.
        
        Iterates through scheduling.databases and creates jobs with database context.
        
        Creates jobs at schema or table level depending on configuration:
        - If scheduling.databases[DB].schemas[SCHEMA].tables is defined: creates per-table jobs
        - If scheduling.databases[DB].schemas[SCHEMA].tables is empty/missing: creates schema-level job
        
        Job ID format: 'validate-{DB}-{SCHEMA}[-{TABLE}]'
        
        Updates scheduler with new/modified jobs while preserving
        execution history from jobstore. Removes jobs for disabled databases/schemas/tables
        or those no longer in configuration.
        
        NOTE: Only schedules resources that have completed initial validation.
              Resources without baseline state are skipped with a warning.
        """
        if not self.scheduler:
            return
        
        # Get current config snapshot (no lock needed with pub/sub)
        config = self.current_config.copy()
        
        # Get databases from scheduling (already auto-migrated during _load_config)
        scheduling = config.get("scheduling", {})
        databases = scheduling.get("databases", {})
        
        if not isinstance(databases, dict) or not databases:
            self.logger.warning("No databases configured for validation")
            # If no databases configured, remove all validation jobs
            for job in list(self.scheduler.get_jobs()):
                self.scheduler.remove_job(job.id)
                self.logger.info("Removed job %s (no databases in config)", job.id)
            self.scheduled_jobs = {}
            return
        
        new_jobs = {}
        
        # Iterate through each database
        for database_alias, db_config in databases.items():
            if not isinstance(db_config, dict):
                continue
            
            # Check if validation is enabled for this database
            if not self._is_validation_enabled(database_alias, "", None):
                self.logger.info("Validation disabled for database %s", database_alias)
                # Remove all jobs for this database
                for job in list(self.scheduler.get_jobs()):
                    if job.id.startswith(f"validate-{database_alias.lower()}-"):
                        self.scheduler.remove_job(job.id)
                        self.logger.info("Removed job %s (validation disabled)", job.id)
                continue
            
            # Get schemas for this database
            schemas_config = db_config.get("schemas", {})
            if not isinstance(schemas_config, dict):
                continue
            
            for schema_name, schema_config in schemas_config.items():
                if not isinstance(schema_config, dict):
                    continue
                
                schema = schema_name.upper()
                
                # Check if validation is enabled for this schema
                if not self._is_validation_enabled(database_alias, schema, None):
                    self.logger.info(
                        "Validation disabled for schema %s.%s",
                        database_alias, schema
                    )
                    # Remove existing jobs (both schema-level and table-level)
                    schema_job_id = self._build_job_id(database_alias, schema)
                    if self.scheduler.get_job(schema_job_id):
                        self.scheduler.remove_job(schema_job_id)
                        self.logger.info("Removed job %s (validation disabled)", schema_job_id)
                    
                    # Also remove any table-level jobs for this schema
                    for job in list(self.scheduler.get_jobs()):
                        if job.id.startswith(f"validate-{database_alias.lower()}-{schema.lower()}-"):
                            self.scheduler.remove_job(job.id)
                            self.logger.info("Removed job %s (validation disabled)", job.id)
                    continue
                
                # Get table-level configurations for this schema
                tables_config = schema_config.get("tables", {}) if isinstance(schema_config, dict) else {}
                
                # Decide: use table-level jobs if defined, otherwise use schema-level job
                if tables_config and isinstance(tables_config, dict):
                    # Create per-table jobs for explicitly scheduled tables
                    has_table_jobs = False
                    for table_name, table_cfg in tables_config.items():
                        # Skip non-dict entries
                        if not isinstance(table_cfg, dict):
                            continue
                        
                        table = table_name.upper()
                        
                        # Check if this table is enabled
                        if not self._is_validation_enabled(database_alias, schema, table):
                            self.logger.info(
                                "Validation disabled for table %s.%s.%s",
                                database_alias, schema, table
                            )
                            # Remove existing job if present
                            table_job_id = self._build_job_id(database_alias, schema, table)
                            if self.scheduler.get_job(table_job_id):
                                self.scheduler.remove_job(table_job_id)
                                self.logger.info("Removed job %s (validation disabled)", table_job_id)
                            
                            # Clean up validation result files for excluded table
                            if self._is_table_filtered_out(schema, table):
                                self._cleanup_validation_results(schema, table)
                            continue
                        
                        # Check if initial validation has been completed for this table
                        if not self._has_initial_validation_completed(schema, table):
                            self.logger.warning(
                                "Skipping scheduler for %s.%s.%s: initial validation has not completed. "
                                "Run initial validation first: python special_characters.py",
                                database_alias, schema, table
                            )
                            continue
                        
                        # Create table-level job
                        table_job_id = self._build_job_id(database_alias, schema, table)
                        interval_seconds = self._get_job_interval_seconds(database_alias, schema, table)
                        interval_delta = timedelta(seconds=interval_seconds)
                        
                        # Check if job already exists
                        existing_job = self.scheduler.get_job(table_job_id)
                        if existing_job:
                            # Update interval if changed
                            if existing_job.trigger.interval != interval_delta:
                                self.logger.info(
                                    "Updating job %s interval from %s to %d seconds",
                                    table_job_id, existing_job.trigger.interval, interval_seconds
                                )
                                self.scheduler.reschedule_job(
                                    table_job_id,
                                    trigger=IntervalTrigger(seconds=interval_seconds)
                                )
                        else:
                            # Add new job
                            self.logger.info(
                                "Scheduling table-level job for %s.%s.%s with interval %d seconds (%s)",
                                database_alias, schema, table, interval_seconds,
                                self._format_duration(interval_seconds)
                            )
                            self.scheduler.add_job(
                                _run_validation_job,
                                IntervalTrigger(seconds=interval_seconds),
                                id=table_job_id,
                                name=f"Validate table {database_alias}.{schema}.{table}",
                                kwargs={
                                    "schema": schema,
                                    "table": table,
                                    "database_alias": database_alias
                                },
                                replace_existing=True,
                            )
                        
                        new_jobs[table_job_id] = f"Validate table {database_alias}.{schema}.{table}"
                        has_table_jobs = True
                    
                    # Remove schema-level job if we created table-level jobs
                    if has_table_jobs:
                        schema_job_id = self._build_job_id(database_alias, schema)
                        if self.scheduler.get_job(schema_job_id):
                            self.scheduler.remove_job(schema_job_id)
                            self.logger.info(
                                "Removed schema-level job %s (table-level jobs now in use)",
                                schema_job_id
                            )
                else:
                    # No table-level config, use schema-level job
                    schema_job_id = self._build_job_id(database_alias, schema)
                    
                    # Check if initial validation has been completed for this schema
                    if not self._has_initial_validation_completed(schema):
                        self.logger.warning(
                            "Skipping scheduler for %s.%s: initial validation has not completed. "
                            "Run initial validation first: python special_characters.py",
                            database_alias, schema
                        )
                        # Remove existing job if present (schema validation has never completed)
                        if self.scheduler.get_job(schema_job_id):
                            self.scheduler.remove_job(schema_job_id)
                            self.logger.info("Removed job %s (no initial validation found)", schema_job_id)
                        continue
                    
                    interval_seconds = self._get_job_interval_seconds(database_alias, schema)
                    interval_delta = timedelta(seconds=interval_seconds)
                    
                    # Check if job already exists
                    existing_job = self.scheduler.get_job(schema_job_id)
                    if existing_job:
                        # Update interval if changed
                        if existing_job.trigger.interval != interval_delta:
                            self.logger.info(
                                "Updating job %s interval from %s to %d seconds",
                                schema_job_id, existing_job.trigger.interval, interval_seconds
                            )
                            self.scheduler.reschedule_job(
                                schema_job_id,
                                trigger=IntervalTrigger(seconds=interval_seconds)
                            )
                    else:
                        # Add new job
                        self.logger.info(
                            "Scheduling schema-level job for %s.%s with interval %d seconds (%s)",
                            database_alias, schema, interval_seconds,
                            self._format_duration(interval_seconds)
                        )
                        self.scheduler.add_job(
                            _run_validation_job,
                            IntervalTrigger(seconds=interval_seconds),
                            id=schema_job_id,
                            name=f"Validate schema {database_alias}.{schema}",
                            kwargs={
                                "schema": schema,
                                "table": None,
                                "database_alias": database_alias
                            },
                            replace_existing=True,
                        )
                    
                    new_jobs[schema_job_id] = f"Validate schema {database_alias}.{schema}"
        
        # Remove jobs for databases/schemas/tables that no longer exist in configuration
        for job in list(self.scheduler.get_jobs()):
            job_id = job.id
            
            # Skip non-validation jobs
            if not job_id.startswith('validate-'):
                continue
            
            # If job is not in new_jobs, the job should be removed
            if job_id not in new_jobs:
                self.scheduler.remove_job(job_id)
                self.logger.info("Removed job %s (no longer in configuration)", job_id)
        
        self.scheduled_jobs = new_jobs
        
        # Log next run times
        self._log_next_runs()
    
        
        self.scheduled_jobs = new_jobs
        
        # Log next run times
        self._log_next_runs()
    
    def _log_next_runs(self) -> None:
        """Log next scheduled run times for all jobs."""
        if not self.scheduler:
            return
        
        for job in self.scheduler.get_jobs():
            next_run = getattr(job, 'next_run_time', None)
            if next_run:
                delta = next_run - datetime.now(timezone.utc)
                self.logger.info(
                    "Job '%s' next run in %s at %s",
                    job.name,
                    self._format_duration(delta.total_seconds()),
                    next_run.isoformat()
                )
    
    def _format_duration(self, seconds: float) -> str:
        """Format duration in seconds to human-readable string.
        
        Args:
            seconds: Duration in seconds
        
        Returns:
            Formatted string (e.g., "2d 3h 45m")
        """
        if seconds < SECONDS_PER_MINUTE:
            return f"{int(seconds)}s"
        
        units = [('d', SECONDS_PER_DAY), ('h', SECONDS_PER_HOUR), ('m', SECONDS_PER_MINUTE), ('s', 1)]
        parts = []
        remaining = int(seconds)
        
        for unit, divisor in units:
            if remaining >= divisor:
                value = remaining // divisor
                remaining %= divisor
                parts.append(f"{value}{unit}")
            if len(parts) >= 2:  # Show max 2 units
                break
        
        return ' '.join(parts) if parts else "0s"
    
    def _handle_config_change(self) -> None:
        """Handle configuration file change event.
        
        Reloads config, detects newly excluded tables, publishes exclusion events,
        detects performance setting changes, and updates scheduled jobs.
        """
        try:
            # Get previous config state before reload (snapshot without lock)
            prev_excluded = set()
            old_perf = {}
            if self.current_config:
                db_config = self.current_config.get("database", {})
                for schema_config in db_config.get("schemas", []):
                    schema_name = schema_config.get("name")
                    if schema_name:
                        excluded = schema_config.get("exclude_tables", [])
                        for table in excluded:
                            prev_excluded.add((schema_name, table))
            
            # Capture old performance settings BEFORE config reload
            old_perf = self.current_config.get('performance_tuning', {})
            if not isinstance(old_perf, dict):
                # Handle Pydantic model format
                old_perf = {
                    'max_clob_read_size_mb': getattr(old_perf, 'max_clob_read_size_mb', None),
                    'state_update_frequency': getattr(old_perf, 'state_update_frequency', None),
                    'clob_chunk_size_kb': getattr(old_perf, 'clob_chunk_size_kb', None),
                }
        
            # Load new config
            self._load_config()
            
            # Detect newly excluded tables
            curr_excluded = set()
            db_config = self.current_config.get("database", {})
            for schema_config in db_config.get("schemas", []):
                schema_name = schema_config.get("name")
                if schema_name:
                    excluded = schema_config.get("exclude_tables", [])
                    for table in excluded:
                        curr_excluded.add((schema_name, table))
            
            # Find new exclusions (tables that weren't excluded before, but are now)
            new_exclusions = curr_excluded - prev_excluded
            if new_exclusions:
                publisher = get_global_publisher()
                for schema, table in new_exclusions:
                    self.logger.info(
                        "New exclusion detected via config reload: %s.%s",
                        schema, table
                    )
                    # Publish exclusion event to notify running threads
                    publisher.publish(schema, table, "EXCLUDED")
            
            # Detect safe performance setting changes and publish events
            safe_perf_settings = [
                'max_clob_read_size_mb',
                'state_update_frequency',
                'clob_chunk_size_kb'
            ]
            
            # Get new perf values from freshly loaded config
            new_perf = self.current_config.get('performance_tuning', {})
            if not isinstance(new_perf, dict):
                # Handle Pydantic model format
                new_perf = {
                    'max_clob_read_size_mb': getattr(new_perf, 'max_clob_read_size_mb', None),
                    'state_update_frequency': getattr(new_perf, 'state_update_frequency', None),
                    'clob_chunk_size_kb': getattr(new_perf, 'clob_chunk_size_kb', None),
                }
            
            publisher = get_global_publisher()
            perf_changes_count = 0
            
            # Check safe performance settings for changes
            for setting in safe_perf_settings:
                old_val = old_perf.get(setting) if old_perf else None
                new_val = new_perf.get(setting) if new_perf else None
                
                # Publish event if values differ
                if old_val != new_val and new_val is not None:
                    from .pub_sub import PerformanceChangeEvent
                    event = PerformanceChangeEvent(
                        setting_name=setting,
                        old_value=old_val,
                        new_value=new_val
                    )
                    publisher.publish_performance(event)
                    self.logger.info(
                        "Performance setting changed (safe): %s - old=%s, new=%s",
                        setting, old_val, new_val
                    )
                    perf_changes_count += 1
            
            # Detect unsafe performance setting changes (block with warning, but don't publish)
            unsafe_perf_settings = [
                'batch_size',
                'max_sample_rows_global',
                'max_clob_read_iterations'
            ]
            
            unsafe_changes_count = 0
            for setting in unsafe_perf_settings:
                old_val = old_perf.get(setting) if old_perf else None
                new_val = new_perf.get(setting) if new_perf else None
                
                # Warn if unsafe setting changed
                if old_val != new_val and new_val is not None:
                    self.logger.warning(
                        "Unsafe performance setting change attempted (ignored): %s - old=%s, new=%s. "
                        "This setting requires restart. Keeping original value.",
                        setting, old_val, new_val
                    )
                    unsafe_changes_count += 1
            
                # Update scheduled jobs (inside lock to ensure consistent state)
                self._schedule_jobs()
                self.logger.info(
                    "Config reloaded - %d new exclusions notified, "
                    "%d safe perf changes published, %d unsafe changes blocked",
                    len(new_exclusions), perf_changes_count, unsafe_changes_count
                )
        except Exception as e:
            self.logger.error("Failed to handle config change: %s", str(e))
    
    def start(self) -> None:
        """Start scheduler and config watcher."""
        try:
            # Create and start scheduler
            self.logger.info("=" * 80)
            self.logger.info("STARTING SCHEDULER")
            self.logger.info("=" * 80)
            
            self.logger.debug("Step 1: Creating APScheduler instance...")
            self.scheduler = self._create_scheduler()
            self.logger.debug("[OK] APScheduler instance created")
            
            self.logger.debug("Step 2: Scheduling jobs from config...")
            self._schedule_jobs()
            self.logger.info("[OK] Jobs scheduled: %d jobs ready", len(self.scheduled_jobs))
            
            self.logger.debug("Step 2b: Migrating legacy job IDs...")
            self._migrate_job_ids()
            
            if self.scheduled_jobs:
                self.logger.debug("Job list:")
                for job_id, job_name in list(self.scheduled_jobs.items())[:10]:
                    self.logger.debug("  - %s: %s", job_id, job_name)
                if len(self.scheduled_jobs) > 10:
                    self.logger.debug("  ... and %d more", len(self.scheduled_jobs) - 10)
            
            self.logger.debug("Step 3: Starting APScheduler...")
            self.scheduler.start()
            self.logger.info("[OK] APScheduler started successfully")
            
            self.logger.info("Scheduler started with %d jobs", len(self.scheduled_jobs))
            
            # Start config watcher if available
            if WATCHDOG_AVAILABLE:
                self.logger.debug("Step 4: Starting config file watcher...")
                self.config_watcher = Observer()
                # Get debounce setting from config
                debounce = self.current_config.get("scheduling", {}).get("config_watcher", {}).get("debounce_seconds", 2.0)
                event_handler = ConfigWatcher(
                    self.config_path,
                    self._handle_config_change,
                    self.logger,
                    debounce_seconds=float(debounce)
                )
                # Watch the directory containing the config file
                watch_dir = self.config_path.parent
                self.config_watcher.schedule(event_handler, str(watch_dir), recursive=False)
                self.config_watcher.start()
                self.logger.info("[OK] Config file watcher started for %s", watch_dir)
            else:
                self.logger.warning("Watchdog not available, config changes will not be detected")
            
            # Initialize known completed tables from state database
            self.logger.debug("Step 5: Initializing state database polling...")
            try:
                from .state_manager import ProcessedTable
                from sqlalchemy.orm import Session
                with Session(self.state_manager.engine) as session:
                    completed = session.query(ProcessedTable).all()
                    self._known_completed_tables = {
                        f"{row.schema_name}.{row.table_name}" for row in completed
                    }
                self.logger.debug(
                    "[OK] Initialized with %d known completed tables",
                    len(self._known_completed_tables)
                )
            except Exception as e:
                self.logger.warning("Failed to initialize completed tables: %s", str(e))
                self._known_completed_tables = set()
            
            # Schedule polling job for detecting newly completed tables
            # SQLite doesn't support change notifications, so we poll periodically
            # Use 'memory' jobstore because this job can't be pickled (contains StateManager)
            poll_interval = self._get_poll_interval_seconds()
            self.scheduler.add_job(
                self._poll_for_completed_tables,
                trigger=IntervalTrigger(seconds=poll_interval),
                id='poll-completed-tables',
                name='Poll for newly completed tables',
                replace_existing=True,
                coalesce=True,
                max_instances=1,
                jobstore='memory'  # Use memory jobstore to avoid pickling issues
            )
            self.logger.info(
                "[OK] State database polling started (every %d seconds)",
                poll_interval
            )
            
            # Register signal handlers for graceful shutdown
            self.logger.debug("Step 6: Registering signal handlers...")
            signal.signal(signal.SIGINT, self._handle_shutdown_signal)
            signal.signal(signal.SIGTERM, self._handle_shutdown_signal)
            self.logger.debug("[OK] Signal handlers registered")
            
            self.logger.info("=" * 80)
            self.logger.info("SCHEDULER READY - Waiting for jobs to execute...")
            self.logger.info("=" * 80)
            
            # Block until shutdown
            while not self.should_shutdown:
                time.sleep(1)
        
        except Exception as e:
            self.logger.error("=" * 80)
            self.logger.error("SCHEDULER FAILED WITH EXCEPTION")
            self.logger.error("=" * 80)
            self.logger.error("Error: %s", str(e), exc_info=True)
            self.logger.error("=" * 80)
            raise
            raise
        finally:
            self.stop()
    
    def _handle_shutdown_signal(self, signum: int, frame: Any) -> None:
        """Handle shutdown signals (SIGINT, SIGTERM)."""
        self.logger.info("Received signal %d, initiating graceful shutdown", signum)
        self.should_shutdown = True
    
    def stop(self) -> None:
        """Stop scheduler and config watcher."""
        self.logger.info("Stopping scheduler...")
        
        if self.config_watcher:
            self.config_watcher.stop()
            self.config_watcher.join()
            self.logger.info("Config watcher stopped")
        
        if self.scheduler and self.scheduler.running:
            self.scheduler.shutdown(wait=True)
            self.logger.info("Scheduler stopped")
        
        self.logger.info("Scheduler shutdown complete")


if __name__ == "__main__":
    # Simple CLI entry point
    import sys
    from pathlib import Path
    
    config_path = Path.cwd() / "db_config.yaml"
    output_dir = Path.cwd() / "validation_results"
    
    if len(sys.argv) > 1:
        config_path = Path(sys.argv[1])
    if len(sys.argv) > 2:
        output_dir = Path(sys.argv[2])
    
    scheduler = ValidationScheduler(config_path, output_dir)
    scheduler.start()
