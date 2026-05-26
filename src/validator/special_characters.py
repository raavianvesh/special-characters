"""Oracle Special Character Validator.

Scans Oracle database tables for characters outside an allowed set and writes per-table CSV reports.
Supports multiple schemas, filtering, sampling, and parallel execution.

Features:
    - Column-type validation: Apply type-specific character sets
    - Dry-run mode: Extract metadata and suggest column classifications
    - Graceful shutdown: Handle Ctrl+C cleanly with partial results
    - Hot-reload: Configuration changes apply immediately without restart
"""

import argparse
import csv
import os
import queue
import re
import shutil
import signal
import sys
import time
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime
from fnmatch import fnmatch
from pathlib import Path
from threading import Event, Lock, Semaphore, Thread
from typing import Dict, List, Optional, Tuple, Callable

import pytz

# Add src directory to path for absolute imports
sys.path.insert(0, str(Path(__file__).parent.parent))

# Check if watchdog is available for real-time config file watching
try:
    from watchdog.observers import Observer
    from watchdog.events import FileSystemEventHandler
    WATCHDOG_AVAILABLE = True
except ImportError:
    WATCHDOG_AVAILABLE = False

from validator.config import ConfigLoader
from validator.filters import FilterService
from validator.logging_utils import LoggingSetup
from validator.oracle_connection import OracleConnection
from validator.state_manager import StateManager
from validator.table_processor import TableProcessor
from validator.writers import CSVWriter

# Column type-based validation components
from validator.column_classifier import ColumnClassifier
from validator.pattern_builder import PatternBuilder as TypePatternBuilder
from validator.metadata_manager import MetadataManager

# Hot-reload support
from validator.pub_sub import (
    get_global_publisher,
    ConfigSubscriber,
    FilteringReloadEvent,
    ColumnTypesReloadEvent,
    PerformanceReloadEvent,
    init_global_metadata_writer,
    shutdown_global_metadata_writer,
)

# Table timeout management
from validator.table_timeout_manager import (
    TableTimeoutManager,
    TimeoutCalculator,
    ChunkProcessor,
    get_table_timeout_manager,
    set_table_timeout_manager,
    initialize_table_timeout_manager_from_config,
)


class ConfigFileWatcher:
    """Thread-safe file modification watcher with debounce.
    
    Monitors a config file for changes and detects them via mtime.
    Debounces rapid successive changes (e.g., editor saves multiple times).
    
    Thread Safety:
        - Uses Lock to protect _last_mtime and _last_reload_time
        - Safe to call from multiple threads
        - Reload not triggered until debounce period expires
    
    Example:
        watcher = ConfigFileWatcher("/path/to/db_config.yaml", debounce_seconds=2.0)
        
        # In main loop or before processing each schema
        new_config = watcher.check_and_reload()
        if new_config:
            # Config changed - publish events
            publish_config_changes(new_config)
    """
    
    def __init__(self, config_file_path: str, debounce_seconds: float = 2.0):
        """Initialize file watcher.
        
        Args:
            config_file_path: Path to the configuration file to monitor
            debounce_seconds: Minimum time between reloads (prevents rapid successive reloads)
        """
        self.config_file_path = config_file_path
        self.debounce_seconds = debounce_seconds
        self._last_mtime: Optional[float] = None
        self._last_reload_time: Optional[float] = None
        self._lock = Lock()
        # Use LoggingSetup.setup to initialize logger
        # Fallback to default log file and config if not available
        log_file = Path("validation.log")
        logging_config = {}
        try:
            # Try to load config for logging if possible
            from validator.config import ConfigLoader
            project_root = Path(os.path.dirname(os.path.abspath(__file__))).parent.parent
            temp_config = ConfigLoader(project_root).load()
            output_config_temp = temp_config.get("output", {})
            logging_config = temp_config.get("logging", {})
            log_file = project_root / output_config_temp.get("log_file", "validation.log")
        except Exception:
            pass
        self.logger = LoggingSetup.setup(log_file, logging_config)
        
        # Initialize mtime to current value to avoid reload on first check
        try:
            self._last_mtime = os.path.getmtime(self.config_file_path)
        except OSError:
            pass
    
    def check_and_reload(self) -> Optional[dict]:
        """Check if config file changed since last check.
        
        Returns:
            New configuration dict if file changed and debounce period elapsed, None otherwise.
            Does not log if file hasn't changed or debounce period hasn't elapsed.
            Only logs on successful reload.
        
        Thread Safety:
            Uses internal lock to ensure atomic check-and-reload operation.
        """
        try:
            current_mtime = os.path.getmtime(self.config_file_path)
        except OSError:
            return None
        
        with self._lock:
            # Check if file actually changed
            if self._last_mtime is not None and current_mtime == self._last_mtime:
                return None
            
            # Check debounce period
            now = time.time()
            if self._last_reload_time is not None:
                elapsed = now - self._last_reload_time
                if elapsed < self.debounce_seconds:
                    return None
            
            # File changed and debounce period elapsed - reload
            try:
                # Get project root from config file path
                config_path = Path(self.config_file_path)
                project_root = config_path.parent
                
                new_config = ConfigLoader(project_root).load()
                self._last_mtime = current_mtime
                self._last_reload_time = now
                
                self.logger.info(
                    "Configuration file changed - reloaded successfully (mtime: %s)",
                    datetime.fromtimestamp(current_mtime).isoformat()
                )
                return new_config
            except Exception as e:
                self.logger.error(
                    "Failed to reload configuration: %s",
                    str(e)
                )
                return None


# Watchdog-based real-time config file watcher
if WATCHDOG_AVAILABLE:
    class ConfigFileEventHandler(FileSystemEventHandler):
        """Watchdog event handler for real-time config file monitoring.
        
        Detects file modifications and triggers immediate config reload.
        This provides faster hot-reload than polling-based detection.
        """
        
        def __init__(self, config_path: Path, callback: Callable[[], None], 
                     logger, debounce_seconds: float = 2.0):
            """Initialize event handler.
            
            Args:
                config_path: Path to the config file to watch
                callback: Function to call when config changes
                logger: Logger instance
                debounce_seconds: Minimum time between callbacks
            """
            self.config_path = config_path.resolve()
            self.callback = callback
            self.logger = logger
            self.debounce_seconds = debounce_seconds
            self.last_trigger = 0
        
        def on_modified(self, event):
            """Handle file modification events."""
            if event.is_directory:
                return
            
            # Check if it's our config file
            event_path = Path(event.src_path).resolve()
            if event_path != self.config_path:
                return
            
            # Debounce: prevent rapid successive triggers
            current_time = time.time()
            if current_time - self.last_trigger < self.debounce_seconds:
                return
            
            self.last_trigger = current_time
            self.logger.info("[WATCHDOG] Config file changed, triggering immediate reload")
            
            try:
                self.callback()
            except Exception as e:
                self.logger.error("[WATCHDOG] Error in config reload callback: %s", str(e))


class ValidatorApp:
    """Orchestrates schema and table validation.
    
    Uses column-type validation where each column type has its own
    allowed character set defined in the column_types configuration.
    
    Supports graceful shutdown on Ctrl+C (SIGINT).
    """

    def __init__(self, project_root: Path, dry_run_override: bool = False, extraction_mode: bool = False, classification_mode: str = "overwrite", resume: bool = False) -> None:
        """Initialize validator application with configuration and logging.

        Args:
            project_root: Absolute path to project root directory containing db_config.yaml
            dry_run_override: If True, force dry-run mode regardless of config
            extraction_mode: If True, only extract metadata without validation
            classification_mode: How to handle classifications during dry-run: "merge" or "overwrite"
            resume: If True, resume from a previous incomplete run (skipping already-processed tables)
        """
        self.project_root = project_root
        self.dry_run_override = dry_run_override
        self.extraction_mode = extraction_mode
        self.classification_mode = classification_mode
        self.resume = resume
        
        # Graceful shutdown support
        self._shutdown_event = Event()
        self._original_sigint_handler = None
        
        # Initialize logger early (before it's used)
        # Load config once and cache it
        temp_config = None
        logging_config = {}
        try:
            temp_config = ConfigLoader(project_root).load()
            output_config_temp = temp_config.get("output", {})
            logging_config = temp_config.get("logging", {})
        except (FileNotFoundError, ValueError, OSError):
            # If config load fails, use defaults for logging setup
            output_config_temp = {}
            logging_config = {}
        
        self.log_file = project_root / output_config_temp.get("log_file", "validation.log")
        self.logger = LoggingSetup.setup(self.log_file, logging_config, resume=self.resume)
        
        # Validate config file exists
        config_file = project_root / "db_config.yaml"
        if not config_file.exists():
            raise FileNotFoundError(f"Configuration file not found: {config_file}. Please ensure db_config.yaml exists in {project_root}")
        
        # Use cached config if available, otherwise load again
        if temp_config is not None:
            self.config = temp_config
        else:
            try:
                self.config = ConfigLoader(project_root).load()
            except Exception as e:
                raise ValueError(f"Failed to load configuration from {config_file}: {e}")
        
        # Override dry_run setting if --dry-run flag was passed
        if self.dry_run_override:
            if "dry_run" not in self.config:
                self.config["dry_run"] = {}
            self.config["dry_run"]["enabled"] = True
            self.logger.info("Dry-run mode FORCED via --dry-run flag (config override)")
        
        self.logger.debug("Config loaded: %s", self.config)

        output_config = self.config.get("output", {})
        
        # Update paths if they differ from initial setup
        self.log_file = project_root / output_config.get("log_file", "validation.log")
        self.output_dir = project_root / output_config.get("output_dir", "validation_results")
        
        # Create output directory if it doesn't exist
        try:
            self.output_dir.mkdir(parents=True, exist_ok=True)
        except OSError as e:
            raise RuntimeError(f"Failed to create output directory {self.output_dir}: {e}")
        
        # Check disk space before processing
        self._check_disk_space(self.output_dir, output_config)
        
        # Register signal handlers for graceful shutdown (SIGINT and SIGTERM)
        self._register_signal_handlers()

        timezone_str = output_config.get("timezone", "local")
        if timezone_str.lower() == "local":
            # Use the machine's local timezone
            self.run_ts = datetime.now().astimezone().isoformat()
        else:
            try:
                tz = pytz.timezone(timezone_str)
                self.run_ts = datetime.now(tz).isoformat()
            except pytz.exceptions.UnknownTimeZoneError:
                self.logger.warning("Invalid timezone '%s', falling back to local timezone", timezone_str)
                self.run_ts = datetime.now().astimezone().isoformat()

        # Initialize state manager for resumption support
        dry_run_enabled = bool(self.config.get("dry_run", {}).get("enabled", False)) or self.dry_run_override
        self.state_manager: StateManager = StateManager(project_root, dry_run=dry_run_enabled)
        if self.resume:
            self.logger.info("Resume mode enabled - will skip already-processed tables")
        else:
            # Fresh run - reset state if not resuming
            self.state_manager.reset_state()
            self.logger.info("Fresh run mode - state will be tracked for future resumption")

        # Initialize column-type validation components (required)
        column_types = self.config.get("column_types")
        if not column_types:
            raise ValueError(
                "Configuration error: 'column_types' section is required.\n"
                "Please define column types with their allowed character sets in db_config.yaml."
            )
        
        self.logger.info("Column-type validation enabled with %d types", len(column_types))
        self.metadata_manager: MetadataManager = MetadataManager(str(self.output_dir), create_backups=False)
        self.column_classifier: ColumnClassifier = ColumnClassifier(self.config, metadata_manager=self.metadata_manager, output_dir=self.output_dir)
        self.type_pattern_builder: TypePatternBuilder = TypePatternBuilder(column_types)

        self.sample_rows: List[dict] = []
        self.sample_counts: Dict[Tuple[str, str, str], int] = defaultdict(int)
        self.global_violations: Dict[str, Dict[str, int]] = defaultdict(lambda: defaultdict(int))
        self.lock = Lock()

        performance = self.config.get("performance", {})
        self.cpu_count = os.cpu_count() or 4
        
        # Read database configuration once (consolidate to single source)
        # This is the source of truth for schemas - use consistently throughout
        database_config = self.config.get("database", {})
        self.schemas = database_config.get("schemas", [])
        if not self.schemas:
            raise ValueError("No schemas configured in database section")
        
        # Initialize performance config object for auto-detection
        from validator.config.performance_config import PerformanceConfig
        perf_config = PerformanceConfig(**performance)
        
        # Get effective threading values with auto-detection based on number of schemas
        self.max_schema_threads = perf_config.get_effective_schema_threads(len(self.schemas))
        self.max_table_workers = perf_config.get_effective_table_workers()
        self.max_db_connections = perf_config.get_effective_db_connections(self.max_schema_threads)
        
        # Connection semaphore must allow concurrent table workers
        # Each table worker needs a connection, so reserve enough for:
        # - All schema threads running in parallel (each may create table workers)
        # - All table workers within a single schema running in parallel
        # Formula: (schema_threads * table_workers_per_schema) ensures N parallel tables can run
        max_concurrent_connections = self.max_schema_threads * self.max_table_workers
        # But also respect the explicit max_db_connections config if it's set high enough
        effective_max_connections = max(max_concurrent_connections, self.max_db_connections)
        
        # Limit concurrent connections to avoid exhausting Oracle connection limits
        self.connection_semaphore = Semaphore(effective_max_connections)
        
        self.max_tables_per_schema = int(performance.get("max_tables_per_schema", 0))
        self.batch_size = int(performance.get("batch_size", 5000))
        self.future_timeout_seconds = int(performance.get("future_timeout_seconds", 300))
        self.max_violations_per_table = int(performance.get("max_violations_per_table", 0))
        
        self.logger.info(
            "Adaptive threading enabled: max_schema_threads=%d, max_table_workers=%d, max_concurrent_connections=%d (CPU cores: %d, schemas: %d)",
            self.max_schema_threads,
            self.max_table_workers,
            effective_max_connections,
            self.cpu_count,
            len(self.schemas)
        )
        self.logger.debug("Performance config: batch_size=%s, max_violations=%s, max_tables_per_schema=%s", 
                         self.batch_size,
                         self.max_violations_per_table,
                         self.max_tables_per_schema)

        filtering = self.config.get("filtering", {})
        self.filtering_config = filtering
        
        # Initialize table timeout manager for adaptive timeout calculation and chunking
        # Build timeout overrides from filtering configuration  
        timeout_overrides: Dict[str, Dict[str, int]] = {}
        
        # Extract timeout configuration from filtering (both flat and schema-specific formats)
        if isinstance(filtering, dict):
            # Flat format: timeout_override_seconds and table_timeouts apply to all schemas
            global_timeout_override = filtering.get("timeout_override_seconds")
            global_table_timeouts = filtering.get("table_timeouts", {})
            
            # If global timeouts are specified, apply to all schemas
            if global_timeout_override or global_table_timeouts:
                for schema in self.schemas:
                    schema_upper = (schema or "").upper()
                    if global_timeout_override is not None:
                        timeout_overrides.setdefault(schema_upper, {})[None] = global_timeout_override
                    if global_table_timeouts:
                        timeout_overrides.setdefault(schema_upper, {}).update(global_table_timeouts)
            
            # Schema-specific format: nested dict with per-schema timeouts
            for key, value in filtering.items():
                if isinstance(value, dict) and key not in ["include_tables", "exclude_tables", "include_columns", "exclude_columns", "timeout_override_seconds", "table_timeouts"]:
                    # This is a schema-specific filtering config
                    schema_timeout_override = value.get("timeout_override_seconds")
                    schema_table_timeouts = value.get("table_timeouts", {})
                    
                    if schema_timeout_override or schema_table_timeouts:
                        schema_upper = key.upper()
                        timeout_overrides.setdefault(schema_upper, {}).update(schema_table_timeouts or {})
                        if schema_timeout_override is not None:
                            timeout_overrides[schema_upper][None] = schema_timeout_override
        
        # Initialize timeout manager from configuration
        # All adaptive timeout parameters are read from performance config
        self.timeout_manager = initialize_table_timeout_manager_from_config(
            global_timeout=self.future_timeout_seconds,
            timeout_overrides=timeout_overrides,
            performance_config=performance,
        )
        
        self.logger.debug(
            "Timeout manager initialized from configuration: global_timeout=%ds, "
            "config: adaptive_rows_per_second=%s, safety_margin=%s, min=%s, max=%s",
            self.future_timeout_seconds,
            performance.get("adaptive_timeout_rows_per_second", 100),
            performance.get("adaptive_timeout_safety_margin", 1.5),
            performance.get("adaptive_timeout_min_seconds", 60),
            performance.get("adaptive_timeout_max_seconds", 3600),
        )
        
        # Store column_types config reference for hot-reload
        self.column_types_config = self.config.get("column_types", {})
        
        # Store performance section config reference for hot-reload
        self.performance_config = self.config.get("performance", {})
        
        # Store performance_tuning config reference for hot-reload
        self.performance_tuning_config = self.config.get("performance_tuning", {})
        
        # Validate flat filtering format (applies to all schemas)
        if filtering.get("include_tables") is not None or filtering.get("exclude_tables") is not None:
            include_tables = filtering.get("include_tables") or ["*"]
            exclude_tables = filtering.get("exclude_tables") or []
            if "*" in include_tables and "*" in exclude_tables:
                raise ValueError('Configuration error: "*" cannot be present in both include_tables and exclude_tables')
            self.logger.debug("Table filtering (flat format): include=%s, exclude=%s", include_tables, exclude_tables)
        else:
            self.logger.debug("Table filtering (schema-specific format): %s", list(filtering.keys()))

        # =================================================================
        # HOT-RELOAD CONFIGURATION
        # =================================================================
        # Initialize config file watcher for detecting runtime config changes
        # Debounce period prevents rapid successive reloads (e.g., editor saves)
        scheduling_config = self.config.get("scheduling", {})
        config_watcher_settings = scheduling_config.get("config_watcher", {})
        debounce_seconds = config_watcher_settings.get("debounce_seconds", 2.0)
        
        self._config_file_path = str(project_root / "db_config.yaml")
        self._config_watcher = ConfigFileWatcher(
            self._config_file_path,
            debounce_seconds=debounce_seconds
        )
        
        # Initialize queue for config reload requests (thread-safe between watchdog + main thread)
        # Watchdog callback queues requests, main thread processes them
        self._config_reload_queue: queue.Queue = queue.Queue(maxsize=1)  # Max 1 pending reload
        
        # Subscribe to configuration reload events
        # This allows ValidatorApp to update its own config references when events are published
        self._config_subscriber = ConfigSubscriber()
        self._config_subscriber.on_filtering_reload(self._on_filtering_reload)
        self._config_subscriber.on_column_types_reload(self._on_column_types_reload)
        self._config_subscriber.on_performance_reload(self._on_performance_reload)
        
        # Initialize watchdog file observer for real-time config change detection
        # This provides immediate hot-reload instead of waiting for polling
        self._watchdog_observer: Optional[Observer] = None
        if WATCHDOG_AVAILABLE:
            try:
                self._watchdog_observer = Observer()
                config_path = Path(self._config_file_path)
                event_handler = ConfigFileEventHandler(
                    config_path,
                    self._on_watchdog_config_change,
                    self.logger,
                    debounce_seconds=debounce_seconds
                )
                # Watch the directory containing the config file
                watch_dir = str(config_path.parent)
                self._watchdog_observer.schedule(event_handler, watch_dir, recursive=False)
                self._watchdog_observer.start()
                self.logger.info("[WATCHDOG] Real-time config file watcher started for %s", watch_dir)
            except Exception as e:
                self.logger.warning("[WATCHDOG] Failed to start file watcher: %s. Falling back to polling.", str(e))
                self._watchdog_observer = None
        else:
            self.logger.info("Watchdog not available. Install with 'pip install watchdog' for real-time config reload.")
        
        self.logger.info("Hot-reload initialized (debounce: %.1fs)", debounce_seconds)

        self.logger.info("Starting validation for %d schema(s): %s", len(self.schemas), ", ".join(self.schemas))
        print(f"Starting validation for {len(self.schemas)} schema(s): {', '.join(self.schemas)}")

    # =========================================================================
    # HOT-RELOAD METHODS
    # =========================================================================
    
    def _on_watchdog_config_change(self) -> None:
        """Callback triggered by watchdog when config file changes.
        
        Queues a reload request to be processed by main thread. This is thread-safe
        because Queue.put() is safe to call from background threads.
        
        Thread Safety:
            - Called from watchdog's background thread
            - Queues request (thread-safe operation)
            - Main thread processes queue before each schema
            - No direct config mutation from background thread
        """
        try:
            # Non-blocking queue put - if queue full, discard (new request replaces old)
            self._config_reload_queue.put_nowait(True)
            self.logger.debug("[WATCHDOG] Config reload request queued")
        except queue.Full:
            # Queue already has pending reload - next schema processing will handle it
            self.logger.debug("[WATCHDOG] Reload already queued, skipping duplicate")
    
    def _reload_config_if_changed_with_ordered_events(self) -> None:
        """Check if config changed and publish reload events in strict order.
        
        This method is called before processing each schema. It detects file changes,
        compares sections, and publishes events in order: filtering -> column_types -> performance.
        
        Thread Safety:
            - Only called from main thread (during schema enumeration)
            - ConfigFileWatcher.check_and_reload() is thread-safe (uses Lock)
            - Event publication uses GIL-atomic dict assignment for config updates
            - Each worker (TableProcessor) has own reference to config, updated atomically
        
        Order Guarantee:
            - Filtering events always published first (affects table selection)
            - Column types events published second (affects column filtering)
            - Performance events published last (affects monitoring/abort checks)
            - This order prevents workers from seeing partial config updates
        
        Exception Handling:
            - If callback raises exception, publisher catches it and continues
            - Program never stops due to callback exception
            - Workers continue with last-known-good config if callback fails
        """
        new_config = self._config_watcher.check_and_reload()
        if not new_config:
            return
        
        # Detect which sections changed
        changed_sections = set()
        new_filtering = new_config.get('filtering', {})
        new_column_types = new_config.get('column_types', {})
        new_performance = new_config.get('performance', {})
        new_performance_tuning = new_config.get('performance_tuning', {})
        
        if new_filtering != self.filtering_config:
            changed_sections.add('filtering')
        if new_column_types != self.column_types_config:
            changed_sections.add('column_types')
        if new_performance != self.performance_config:
            changed_sections.add('performance')
        if new_performance_tuning != self.performance_tuning_config:
            changed_sections.add('performance_tuning')
        
        if not changed_sections:
            self.logger.debug("Config file changed but no relevant sections modified")
            return
        
        self.logger.info("Config changed, reloading sections: %s", changed_sections)
        
        # Update local references BEFORE publishing events
        # (events will carry the new values to subscribers)
        if 'filtering' in changed_sections:
            self.filtering_config = new_filtering
        if 'column_types' in changed_sections:
            self.column_types_config = new_column_types
        if 'performance' in changed_sections:
            self.performance_config = new_performance
        if 'performance_tuning' in changed_sections:
            self.performance_tuning_config = new_performance_tuning
        
        # Also update the full config reference
        self.config = new_config
        
        # Publish events in strict order via global publisher
        get_global_publisher().publish_config_changes(
            changed_sections,
            self.filtering_config,
            self.column_types_config,
            self.performance_tuning_config,
            performance_section_config=self.performance_config,
            type_pattern_builder_class=TypePatternBuilder
        )
    
    def _on_filtering_reload(self, event: FilteringReloadEvent) -> None:
        """Handle filtering reload event from pub/sub.
        
        Updates local filtering config reference. This is called via pub/sub
        when another component publishes a filtering reload event.
        
        Supports multi-schema validation by updating specific schema if provided,
        or all schemas if schema is None in event.
        
        Args:
            event: FilteringReloadEvent with new exclude/include patterns and optional schema
        
        Thread Safety:
            Atomic dict assignment (GIL-protected). No locks required.
        """
        # Copy existing config and update only the affected schema(s)
        new_filtering_config = dict(self.filtering_config)
        
        schema_to_update = event.schema if event.schema else None
        
        if schema_to_update:
            # Update specific schema
            new_filtering_config[schema_to_update] = {
                'exclude_tables': list(event.exclude_tables),
                'include_tables': list(event.include_tables),
                'exclude_columns': event.exclude_columns or {},
                'include_columns': event.include_columns or {}
            }
            update_scope = f"schema={schema_to_update}"
        else:
            # Update all schemas (apply global patterns to all schemas)
            for schema in new_filtering_config.keys():
                new_filtering_config[schema] = {
                    'exclude_tables': list(event.exclude_tables),
                    'include_tables': list(event.include_tables),
                    'exclude_columns': event.exclude_columns or {},
                    'include_columns': event.include_columns or {}
                }
            update_scope = "all schemas"
        
        # Atomically replace config
        self.filtering_config = new_filtering_config
        
        self.logger.debug(
            "Filtering config updated via pub/sub (%s): %d exclude, %d include patterns",
            update_scope, len(event.exclude_tables), len(event.include_tables)
        )
        
        # Validate the reloaded config
        self.logger.info("Validating config after hot-reload (filtering patterns)")
        try:
            # Check if patterns are valid fnmatch patterns
            from fnmatch import fnmatch
            test_table = "TEST_TABLE"
            for pattern in event.exclude_tables:
                try:
                    fnmatch(test_table, pattern)
                except Exception as e:
                    self.logger.error("Invalid exclude pattern '%s': %s", pattern, e)
            for pattern in event.include_tables:
                try:
                    fnmatch(test_table, pattern)
                except Exception as e:
                    self.logger.error("Invalid include pattern '%s': %s", pattern, e)
            self.logger.info("Filtering patterns validated successfully")
        except Exception as e:
            self.logger.warning("Error validating filtering patterns: %s", e)
    
    def _on_column_types_reload(self, event: ColumnTypesReloadEvent) -> None:
        """Handle column types reload event from pub/sub.
        
        Updates local type_pattern_builder reference.
        
        Args:
            event: ColumnTypesReloadEvent with new TypePatternBuilder
        """
        if event.type_pattern_builder:
            self.type_pattern_builder = event.type_pattern_builder
            self.logger.debug("Type pattern builder updated via pub/sub")
            
            # Validate the reloaded patterns
            self.logger.info("Validating config after hot-reload (column type patterns)")
            try:
                type_names = event.type_pattern_builder.get_type_names()
                self.logger.info("Column types validated: %d types loaded", len(type_names))
            except Exception as e:
                self.logger.error("Error validating column type patterns: %s", e)
    
    def _on_performance_reload(self, event: PerformanceReloadEvent) -> None:
        """Handle performance reload event from pub/sub.
        
        Updates only abort_check_frequency (the only HOT-RELOADABLE parameter).
        Other parameters like batch_size require application restart since
        ThreadPoolExecutor is immutable in Python.
        
        Args:
            event: PerformanceReloadEvent with new abort_check_frequency
        
        Thread Safety:
            Integer assignment is atomic (GIL-protected). No locks required.
        """
        self.performance_tuning_config = {
            'abort_check_frequency': event.abort_check_frequency
        }
        self.logger.debug(
            "Performance config updated via pub/sub: abort_freq=%d",
            event.abort_check_frequency
        )

    def _process_config_reload_queue(self) -> None:
        """Process any pending config reload requests from the queue.
        
        Called from main thread before each schema to ensure config changes
        are applied in main thread context (not watchdog's background thread).
        
        Thread Safety:
            - Only called from main thread
            - Safely drains queue without concurrent access
        """
        try:
            # Non-blocking drain of queue
            while True:
                self._config_reload_queue.get_nowait()
                # Reload config in main thread context
                self._reload_config_if_changed_with_ordered_events()
        except queue.Empty:
            # No pending reloads
            pass

    def _process_schema(self, schema: str) -> None:
        """Process all tables in a single schema.
        
        Multi-database aware: Automatically detects which database contains the schema
        using the optional database field in filtering configuration.

        Args:
            schema: Name of the Oracle schema to process
        """
        schema_name = (schema or "").upper()
        self.logger.info("Processing schema: %s", schema_name)
        self.logger.debug("Creating database connection for schema: %s", schema_name)
        print(f"\n=== Processing schema: {schema_name} ===")

        # =================================================================
        # HOT-RELOAD CHECK  
        # =================================================================
        # Process any config reload requests queued by watchdog callback.
        # This ensures config updates happen in main thread, not background thread.
        # Prevents thread safety issues with config mutation.
        self._process_config_reload_queue()

        # Reset rescan counts at start of each schema to prevent carrying over from previous invocations
        # This allows one rescan per table per invocation, preventing infinite loops on continuously-growing tables
        self.state_manager.reset_rescan_counts(schema_name)

        # Acquire a short-lived connection to enumerate tables, then release before per-table work
        # OracleConnection automatically detects database from filtering.SCHEMA.database field
        with self.connection_semaphore:
            with OracleConnection(self.config, schema=schema) as conn:
                all_tables = conn.get_tables()
                database_alias = conn.database_alias  # Get the database being used
                self.logger.debug("Retrieved %d total tables from schema %s (database: %s)", 
                                 len(all_tables), schema_name, database_alias)

        tables = FilterService.filter_tables(all_tables, self.filtering_config, schema)
        self.logger.debug("Filtered to %d tables from %d total", len(tables), len(all_tables))
        
        # Apply max_tables_per_schema limit if configured
        if self.max_tables_per_schema > 0 and len(tables) > self.max_tables_per_schema:
            tables = tables[:self.max_tables_per_schema]
            self.logger.info("Limited to %d tables per schema configuration", self.max_tables_per_schema)
        
        # Filter out already-processed tables based on mode and resume flag
        if self.resume:
            # For full validation: skip tables in processed list (row-level tracking)
            if not (self.config.get("dry_run", {}).get("enabled", False) or self.dry_run_override):
                processed = self.state_manager.get_processed_tables(schema_name)
                if processed:
                    original_count = len(tables)
                    
                    # Get growth detection configuration
                    growth_config = self.config.get("growth_detection", {})
                    growth_detection_enabled = growth_config.get("enabled", True)
                    max_growth_checks = growth_config.get("max_tables_to_check", 100)
                    growth_detection_timeout = growth_config.get("timeout_seconds", 300)
                    per_table_timeout = growth_config.get("per_table_timeout_seconds", 30)
                    
                    if not growth_detection_enabled:
                        # Growth detection disabled in config
                        self.logger.info("Growth detection is disabled in configuration (growth_detection.enabled: false)")
                        print("Growth detection disabled - skipping all processed tables")
                        # Don't process any previously-processed tables
                        tables = []
                    else:
                        # Detect tables that grew since last validation
                        # KEY: Only rescan a table if it hasn't already been rescanned in THIS invocation
                        # This prevents infinite loops when tables have continuous row insertions
                        grown_tables = []
                        unstable_tables = []  # Tables that keep growing - shouldn't be rescanned
                        max_rescans_per_table = 1  # Only rescan a table once per invocation
                        
                        growth_detection_start_time = time.time()
                        tables_checked = 0
                        tables_skipped_timeout = 0
                        
                        for idx, table in enumerate(processed):
                            # Check overall growth detection timeout
                            elapsed_time = time.time() - growth_detection_start_time
                            if growth_detection_timeout > 0 and elapsed_time > growth_detection_timeout:
                                remaining = len(processed) - idx
                                self.logger.warning(
                                    "Growth detection timeout exceeded (%.1f seconds). "
                                    "Checked %d tables, skipping %d remaining tables.",
                                    elapsed_time, tables_checked, remaining
                                )
                                print(f"⏱️  Growth detection timeout ({growth_detection_timeout}s) - skipping remaining {remaining} tables")
                                break
                            
                            # Check per-table limit
                            if max_growth_checks > 0 and idx >= max_growth_checks:
                                remaining = len(processed) - idx
                                self.logger.info(
                                    "Reached max tables to check (%d). Processed %d tables, skipping %d remaining.",
                                    max_growth_checks, idx, remaining
                                )
                                break
                            
                            # Check if this table has already been rescanned - if so, don't rescan again
                            # This prevents infinite loop when table has continuous growth
                            current_rescan_count = self.state_manager.get_table_rescan_count(schema_name, table)
                            if current_rescan_count >= max_rescans_per_table:
                                self.logger.debug(
                                    "Table %s.%s has reached max rescan limit (%d) - marking as unstable",
                                    schema_name, table, max_rescans_per_table
                                )
                                unstable_tables.append(table)
                                continue
                            
                            saved_row_count = self.state_manager.get_table_row_count_processed(schema_name, table)
                            if saved_row_count is not None:
                                try:
                                    table_check_start = time.time()
                                    
                                    # Use semaphore to limit concurrent connections
                                    with self.connection_semaphore:
                                        with OracleConnection(self.config, schema=schema_name) as temp_conn:
                                            # get_row_count is protected by callTimeout at connection level
                                            current_row_count = temp_conn.get_row_count(table)
                                    
                                    table_check_time = time.time() - table_check_start
                                    
                                    # Check per-table timeout
                                    if per_table_timeout > 0 and table_check_time > per_table_timeout:
                                        self.logger.warning(
                                            "Table %s.%s growth check took %.1f seconds (timeout: %d seconds) - marking for skipping",
                                            schema_name, table, table_check_time, per_table_timeout
                                        )
                                        tables_skipped_timeout += 1
                                        continue
                                    
                                    tables_checked += 1
                                    
                                    if current_row_count > saved_row_count:
                                        growth = current_row_count - saved_row_count
                                        growth_rate = (growth / saved_row_count * 100) if saved_row_count > 0 else 0
                                        
                                        # Table grew - add to rescan list, increment counter
                                        # On next resume, if it grew again, it won't be rescanned (prevents infinite loop)
                                        grown_tables.append(table)
                                        new_rescan_count = self.state_manager.increment_table_rescan_count(schema_name, table)
                                        
                                        self.logger.warning(
                                            "Table %s.%s grew from %d to %d rows (+%d rows, %.1f%% growth). "
                                            "Rescan #%d of max %d. Check time: %.2fs",
                                            schema_name, table, saved_row_count, current_row_count, growth, growth_rate, 
                                            new_rescan_count, max_rescans_per_table, table_check_time
                                        )
                                        print(f"⚠️  {schema_name}.{table} grew by {growth} rows ({growth_rate:.1f}%) - revalidating (rescan #{new_rescan_count}/{max_rescans_per_table})")
                                except Exception as e:
                                    # If growth detection fails for a table, skip it and continue
                                    # This prevents the entire resume from hanging on a single slow table
                                    self.logger.debug("Failed to check row count for %s.%s (continuing): %s", schema_name, table, e)
                        
                        # Log growth detection summary
                        total_check_time = time.time() - growth_detection_start_time
                        self.logger.info(
                            "Growth detection complete: checked %d tables in %.1f seconds (timeout: %ds, per-table timeout: %ds). "
                            "Found %d grown tables, %d unstable tables, %d skipped due to timeout.",
                            tables_checked, total_check_time, growth_detection_timeout, per_table_timeout,
                            len(grown_tables), len(unstable_tables), tables_skipped_timeout
                        )
                        
                        # Skip only tables that are truly complete (didn't grow and haven't been rescanned already)
                        truly_processed = set(processed) - set(grown_tables) - set(unstable_tables)
                        tables = [t for t in tables if t not in truly_processed]
                        
                        skipped = len(truly_processed)
                        self.logger.info(
                            "Resume mode: skipping %d truly-complete table(s), revalidating %d grown table(s), "
                            "skipping %d unstable table(s) (continuous growth), processing %d remaining from %d total",
                            len(truly_processed),
                            len(grown_tables),
                            len(unstable_tables),
                            len(tables),
                            original_count
                        )
                        
                        if unstable_tables:
                            self.logger.warning(
                                "STABILITY WARNING: %d table(s) in %s have continuous row insertions and won't be revalidated "
                                "to prevent infinite loops. Affected tables: %s",
                                len(unstable_tables), schema_name, ", ".join(unstable_tables[:10])
                            )
                            print(f"⚠️  STABILITY WARNING: {len(unstable_tables)} table(s) have continuous growth - not revalidating to prevent infinite loops")
                        
                        if tables:
                            if grown_tables:
                                print(f"Resuming: skipping {skipped} table(s), revalidating {len(grown_tables)} grown table(s), processing {len(tables)} remaining")
                            else:
                                print(f"Resuming from previous run: skipping {skipped} table(s), processing {len(tables)} remaining")
                        else:
                            if not unstable_tables:
                                print(f"All {original_count} tables in schema {schema_name} already processed - nothing to do")
                            return
                else:
                    # Resume mode but no previous validated tables found - validate all tables
                    self.logger.info(
                        "Resume mode enabled for %s but no previous validated tables found. "
                        "Will validate all %d tables from %s schema.",
                        schema_name, len(tables), schema_name
                    )
                    print(f"Resume mode: no previous validation data found for {schema_name} - will validate all tables as first-time run")
            # For dry-run: skip tables with existing YAML metadata files
            else:
                original_count = len(tables)
                tables_to_process = []
                for table in tables:
                    yaml_file = self.output_dir / schema_name / f"{table}.yaml"
                    if not yaml_file.exists():
                        tables_to_process.append(table)
                
                tables = tables_to_process
                skipped = original_count - len(tables)
                if skipped > 0:
                    self.logger.info(
                        "Dry-run resume: skipping %d table(s) with existing metadata, processing %d remaining from %d total",
                        skipped, len(tables), original_count
                    )
                    print(f"Resuming dry-run: skipping {skipped} table(s) with existing metadata, processing {len(tables)} remaining")
                
                if not tables:
                    print(f"All {original_count} tables in schema {schema_name} already processed in dry-run - nothing to do")
                    return
        
        total_tables = len(tables)
        self.logger.info(
            "Discovered %s tables in schema %s (filtered from %s total)",
            total_tables,
            schema_name,
            len(all_tables),
        )
        print(f"Discovered {total_tables} tables in schema {schema_name} (filtered from {len(all_tables)} total)")

        # Pre-fetch row counts for all tables to enable adaptive timeout calculation
        # This is O(n) but much faster than the actual validation
        table_row_counts: Dict[str, int] = {}
        try:
            self.logger.info("Pre-fetching row counts for %d tables...", total_tables)
            with self.connection_semaphore:
                with OracleConnection(self.config, schema=schema) as count_conn:
                    for idx, table_name in enumerate(tables, start=1):
                        if (idx - 1) % 50 == 0 and idx > 1:
                            self.logger.debug("Pre-fetched %d/%d row counts", idx - 1, total_tables)
                        try:
                            row_count = count_conn.get_row_count(table_name)
                            table_row_counts[table_name] = row_count
                            self.logger.debug("%s.%s: %d rows", schema_name, table_name, row_count)
                        except Exception as e:
                            # If row count fails, use 0 as default (timeout will use global default)
                            self.logger.warning(
                                "Failed to get row count for %s.%s: %s (using default timeout)",
                                schema_name, table_name, e
                            )
                            table_row_counts[table_name] = 0
            self.logger.info("Row count pre-fetch complete for %d tables", len(table_row_counts))
        except Exception as e:
            self.logger.warning("Failed to pre-fetch row counts: %s (will use default timeout for all tables)", e)
            # Fall back to using 0 row counts (will trigger global default timeout)
            table_row_counts = {table: 0 for table in tables}

        errors: List[str] = []
        # Ensure at least 1 worker for ThreadPoolExecutor
        num_workers = max(1, self.max_table_workers)
        
        # Track table processing for periodic hot-reload checks
        tables_submitted = 0
        hot_reload_check_interval = 1  # Check config every 1 table (after each table)
        
        try:
            with ThreadPoolExecutor(max_workers=num_workers) as executor:
                future_to_table = {}

                def _process_single_table(table_name: str) -> None:
                    # =============================================================
                    # PRE-EXECUTION FILTER CHECK (HOT-RELOAD SUPPORT)
                    # =============================================================
                    # Verify table still passes filters before processing.
                    # This handles the case where a table was queued for processing
                    # but then excluded via config hot-reload before it started.
                    # Uses current filtering_config which may have been updated via pub/sub.
                    filtered = FilterService.filter_tables(
                        [table_name],
                        self.filtering_config,  # Uses current config (may have been reloaded)
                        schema
                    )
                    
                    if not filtered:
                        # Table excluded via hot-reload - skip it
                        self.logger.info(
                            "Skipping %s.%s - excluded by hot-reload filter",
                            schema_name, table_name
                        )
                        # Clean up any partial artifacts from previous runs
                        self._cleanup_excluded_table(schema_name, table_name)
                        return
                    
                    # Each table gets its own connection to avoid sharing cursors across threads
                    with self.connection_semaphore:
                        with OracleConnection(self.config, schema=schema) as table_conn:
                            processor = TableProcessor(
                                table_conn,
                                self.config,
                                self.output_dir,
                                self.run_ts,
                                self.lock,
                                self.sample_rows,
                                self.sample_counts,
                                self.global_violations,
                                show_progress=True,
                                progress_position=0,
                                column_classifier=self.column_classifier,
                                type_pattern_builder=self.type_pattern_builder,
                                extraction_mode=self.extraction_mode,
                                classification_mode=self.classification_mode,
                                state_manager=self.state_manager,
                                schema_name=schema_name,
                                database_alias=table_conn.database_alias,
                                on_abort_cleanup=lambda: self._cleanup_excluded_table(schema_name, table_name),
                            )
                            processor.process(table_name)

                for position, table_name in enumerate(tables):
                    if self._shutdown_event.is_set():
                        self.logger.info("Shutdown requested, stopping schema processing")
                        break
                    
                    # Periodic hot-reload check every N tables
                    if position > 0 and position % hot_reload_check_interval == 0:
                        self._reload_config_if_changed_with_ordered_events()
                    
                    future = executor.submit(_process_single_table, table_name)
                    future_to_table[future] = table_name
                    tables_submitted += 1

                for idx, future in enumerate(as_completed(future_to_table), start=1):
                    table_name = future_to_table[future]
                    
                    # Periodic hot-reload check during result processing
                    if idx > 0 and idx % hot_reload_check_interval == 0:
                        self._reload_config_if_changed_with_ordered_events()
                    
                    # Calculate adaptive timeout for this table based on row count
                    row_count = table_row_counts.get(table_name, 0)
                    table_timeout = self.timeout_manager.get_timeout_for_table(
                        schema_name, table_name, row_count
                    )
                    
                    # Check if table should be processed in chunks
                    should_chunk = self.timeout_manager.should_process_in_chunks(
                        schema_name, table_name, row_count
                    )
                    
                    try:
                        future.result(timeout=table_timeout)
                        self.logger.info(
                            "Completed table %s/%s: %s.%s (rows: %d, timeout: %ds)",
                            idx, total_tables, schema_name, table_name, row_count, table_timeout
                        )
                        print(f"Completed table {idx}/{total_tables}: {schema_name}.{table_name}")
                    except TimeoutError:
                        message = f"Timeout processing table {schema_name}.{table_name} (rows: {row_count}, timeout: {table_timeout}s)"
                        if should_chunk:
                            message += " [CHUNKING ELIGIBLE - resumable with checkpoints]"
                        errors.append(message)
                        self.logger.error(message)
                    except Exception as exc:
                        # Catch all exceptions from futures to prevent one table failure
                        # from stopping processing of other tables
                        message = f"Failed table {schema_name}.{table_name}: {exc}"
                        errors.append(message)
                        self.logger.exception(message)
        except KeyboardInterrupt:
            self.logger.warning("Processing interrupted by user")
            self._shutdown_event.set()
            raise
        except Exception as exc:
            self.logger.exception("Unexpected error during thread pool execution: %s", exc)
            raise

        # Build schema rollup after processing tables in dry-run/extraction mode
        dry_run_enabled = bool(self.config.get("dry_run", {}).get("enabled", False))
        if self.metadata_manager and (dry_run_enabled or self.extraction_mode):
            try:
                tables_rollup = self.metadata_manager.build_schema_rollup(schema_name)
                self.metadata_manager.write_schema_rollup(schema_name, tables_rollup)
                self.logger.info(
                    "Schema rollup written for %s (%d tables)",
                    schema_name,
                    len(tables_rollup),
                )
            except Exception as e:
                self.logger.warning(
                    "Failed to write schema rollup for %s: %s",
                    schema_name,
                    e,
                )

        if errors:
            raise RuntimeError("; ".join(errors))

    def _check_disk_space(self, output_dir: Path, output_config: dict) -> None:
        """Check that sufficient disk space is available before processing.
        
        Args:
            output_dir: Output directory path
            output_config: Output configuration from config file
        
        Raises:
            RuntimeError: If disk space is below configured minimum
        """
        min_free_space_gb = float(output_config.get("min_free_space_gb", 1.0))
        check_path = output_dir if output_dir.exists() else output_dir.parent
        
        try:
            stat_result = shutil.disk_usage(check_path)
            free_space_gb = stat_result.free / (1024 ** 3)
            
            if free_space_gb < min_free_space_gb:
                raise RuntimeError(
                    f"Insufficient disk space: {free_space_gb:.2f} GB free, "
                    f"but {min_free_space_gb:.2f} GB required. "
                    f"Please free up space or adjust min_free_space_gb in config."
                )
            
            self.logger.info(
                "Disk space check passed: %.2f GB free (required: %.2f GB)",
                free_space_gb, min_free_space_gb
            )
        except OSError as e:
            self.logger.warning("Unable to check disk space: %s", e)
    
    def _register_signal_handlers(self) -> None:
        """Register signal handlers for graceful shutdown (SIGINT and SIGTERM).
        
        Both SIGINT (Ctrl+C) and SIGTERM (container/service termination) trigger
        graceful shutdown with the same handler.
        """
        def signal_handler(signum, frame):
            signal_name = "SIGINT" if signum == signal.SIGINT else "SIGTERM"
            if self._shutdown_event.is_set():
                # Already shutting down - force exit
                self.logger.warning("Force exit requested via %s", signal_name)
                print("\nForce exit requested...")
                sys.exit(1)
            
            self.logger.info("Graceful shutdown requested via %s", signal_name)
            print(f"\nShutdown requested via {signal_name} (Ctrl+C again or send SIGTERM again to force exit)...")
            self._shutdown_event.set()
        
        # Register both SIGINT and SIGTERM
        self._original_sigint_handler = signal.signal(signal.SIGINT, signal_handler)
        try:
            # SIGTERM is not available on Windows
            signal.signal(signal.SIGTERM, signal_handler)
        except AttributeError:
            self.logger.debug("SIGTERM not available on this platform")
    
    def _restore_signal_handlers(self) -> None:
        """Restore original signal handlers."""
        if self._original_sigint_handler is not None:
            signal.signal(signal.SIGINT, self._original_sigint_handler)

    def _cleanup_excluded_table(self, schema: str, table_name: str) -> None:
        """Clean up all validation artifacts for an excluded table.
        
        Removes CSV output files, YAML metadata, state records, and scheduled jobs
        when a table is excluded from validation (either during initialization or 
        via hot-reload abort).
        
        This is called automatically when:
        1. Table is in exclude_tables list at startup
        2. Table is added to exclude_tables via hot-reload while being processed
        
        Cleanup includes:
        - CSV validation result files (validation.csv, violations.csv, etc.)
        - YAML metadata files
        - State manager records (ProcessedTable, FailedTable, TableProgress, TableRescan)
        - Scheduled jobs for this table (if scheduler is running)
        
        When app resumes after restart:
        - Table will NOT be processed (state records deleted)
        - Scheduled jobs will NOT run (jobs deleted)
        - No stale data will appear in dashboard (files deleted)
        
        Args:
            schema: Schema name
            table_name: Table name to clean up
        """
        import copy
        
        self.logger.info("Cleaning up artifacts for excluded table %s.%s", schema, table_name)
        
        # Delete all result CSV files for this table
        csv_files = [
            f"{table_name}_validation.csv",      # Main validation results
            f"{table_name}_violations.csv",      # Legacy violations file
            f"{table_name}_primary_keys.csv",    # Primary key violations
            f"{table_name}_column_metrics.csv"   # Column-level metrics
        ]
        
        for filename in csv_files:
            file_path = self.output_dir / schema / filename
            try:
                if file_path.exists():
                    file_path.unlink()
                    self.logger.debug("Deleted CSV file: %s", file_path)
            except Exception as e:
                self.logger.warning("Failed to delete CSV file %s: %s", file_path, e)
        
        # Delete YAML metadata file
        yaml_file = self.output_dir / schema / f"{table_name}.yaml"
        try:
            if yaml_file.exists():
                yaml_file.unlink()
                self.logger.debug("Deleted YAML file: %s", yaml_file)
        except Exception as e:
            self.logger.warning("Failed to delete YAML file %s: %s", yaml_file, e)
        
        # Delete state records from database (prevents resume processing)
        try:
            if self.state_manager:
                self.state_manager.delete_table_state(schema, table_name)
                self.logger.debug("Deleted state records for %s.%s (table will not be resumed)", schema, table_name)
        except Exception as e:
            self.logger.warning("Failed to delete table state: %s", e)
        
        # Delete scheduled jobs for this table (prevents future scheduled runs)
        self._cleanup_scheduled_jobs_for_table(schema, table_name)
        
        self.logger.info("Cleaned up excluded table %s.%s - removed from disk, state database, and scheduler", schema, table_name)

    def _cleanup_scheduled_jobs_for_table(self, schema: str, table_name: str) -> None:
        """Delete any scheduled jobs for an excluded table.
        
        When a table is excluded, its scheduled validation jobs should not run.
        This removes:
        - Schema-level jobs (that include this table)
        - Table-specific jobs (if supported)
        
        The scheduler uses jobstore (SQLite) to persist jobs. This function
        accesses the jobstore directly to remove jobs for excluded tables.
        
        Args:
            schema: Schema name
            table_name: Table name (currently used for job identification)
        """
        jobstore_db = self.output_dir / "scheduler.db"
        if not jobstore_db.exists():
            # Scheduler not initialized, nothing to clean up
            return
        
        try:
            from sqlalchemy import create_engine, text
            from sqlalchemy.orm import sessionmaker
            
            db_url = f"sqlite:///{jobstore_db}"
            engine = create_engine(db_url, echo=False)
            Session = sessionmaker(bind=engine)
            session = Session()
            
            # Find jobs related to this schema/table
            # Job IDs typically follow pattern: {schema}_{table}_job or {schema}_job
            job_patterns = [
                f"{schema}_{table_name}_job",      # Table-specific job format
                f"table__{schema}_{table_name}",    # Alternative format
            ]
            
            deleted_count = 0
            for pattern in job_patterns:
                result = session.execute(
                    text("DELETE FROM apscheduler_jobs WHERE id = :job_id"),
                    {"job_id": pattern}
                )
                if result.rowcount > 0:
                    self.logger.debug("Deleted scheduled job: %s", pattern)
                    deleted_count += result.rowcount
            
            session.commit()
            
            if deleted_count > 0:
                self.logger.info("Deleted %d scheduled job(s) for %s.%s", deleted_count, schema, table_name)
            
            session.close()
            engine.dispose()
            
        except ImportError:
            # SQLAlchemy not available, skip job cleanup
            self.logger.debug("SQLAlchemy not available, skipping scheduler job cleanup")
        except Exception as e:
            self.logger.warning("Failed to clean up scheduled jobs for %s.%s: %s", schema, table_name, e)

    def run(self) -> None:
        """Execute validation across all configured schemas and generate reports.
        
        Uses ThreadPoolExecutor for all cases (both single and multiple schemas).
        Database I/O is blocking, so GIL contention is minimal.
        Supports graceful shutdown on Ctrl+C.
        """
        # Set up graceful shutdown
        self._register_signal_handlers()
        
        # Load fresh configuration at start of run to pick up any hot-reload changes
        self.config = ConfigLoader(self.project_root).load()
        self.logger.info("Fresh config loaded at start of validation run")
        
        # Initialize state tracking for this run
        run_mode = "dry-run" if self.config.get("dry_run", {}).get("enabled", False) else "regular"
        self.state_manager.initialize_run(self.schemas, run_mode=run_mode)
        
        # Initialize global metadata writer (pure pub/sub for file I/O)
        # Workers publish MetadataWriteEvents, single thread serializes writes
        pub_sub_config = self.config.get("pub_sub", {})
        metadata_queue_size = pub_sub_config.get("metadata_queue_size", 1000)
        init_global_metadata_writer(self.metadata_manager, queue_size=metadata_queue_size)
        self.logger.info("MetadataWriter initialized (queue_size=%d)", metadata_queue_size)
        
        try:
            schema_errors: Dict[str, str] = {}
            
            if len(self.schemas) > 1:
                # Use native threading with better lifecycle management
                # Create threads based on system capacity (CPU cores), not limited by schema count
                # Each thread terminates immediately after processing completes
                # Use full system capacity: max_schema_threads is determined by CPU cores
                effective_schema_threads = self.max_schema_threads
                self.logger.info("Processing %d schemas with adaptive threading: %d parallel threads (system capacity)", 
                                len(self.schemas), effective_schema_threads)
                print(f"Processing {len(self.schemas)} schemas with {effective_schema_threads} parallel threads (system capacity)")
                
                # Create semaphore to limit concurrent schema processing
                schema_semaphore = Semaphore(effective_schema_threads)
                schema_threads = []
                
                def _process_schema_with_semaphore(schema: str) -> None:
                    """Process schema with semaphore to limit concurrency."""
                    with schema_semaphore:
                        try:
                            self._process_schema(schema)
                        except Exception as e:
                            error_msg = f"Failed to process schema {schema}: {e}"
                            schema_errors[schema] = error_msg
                            self.logger.error(error_msg)
                            print(f"ERROR: {error_msg}")
                
                # Create and start one thread per schema
                for schema in self.schemas:
                    thread = Thread(
                        target=_process_schema_with_semaphore,
                        args=(schema,),
                        name=f"schema-{schema}"
                    )
                    thread.daemon = False  # Wait for completion
                    schema_threads.append(thread)
                    thread.start()
                
                # Wait for all schema threads to complete
                for thread in schema_threads:
                    if self._shutdown_event.is_set():
                        self.logger.info("Shutdown in progress, waiting for running schemas to complete")
                        break
                    thread.join()
            else:
                self.logger.info("Processing %d schema(s) sequentially", len(self.schemas))
                for schema in self.schemas:
                    # Check for shutdown
                    if self._shutdown_event.is_set():
                        self.logger.info("Shutdown requested, stopping processing")
                        break
                    
                    try:
                        self._process_schema(schema)
                    except Exception as e:
                        error_msg = f"Failed to process schema {schema}: {e}"
                        schema_errors[schema] = error_msg
                        self.logger.error(error_msg)
                        print(f"ERROR: {error_msg}")

            # Finalize state tracking
            if not self._shutdown_event.is_set():
                self.state_manager.finalize_run()
            
            dry_run_config = self.config.get("dry_run", {})
            if dry_run_config.get("enabled", False):
                # Samples are now written per-table during processing (no aggregated file)
                self.logger.info("Sample rows were written per-table in respective schema directories")

            # Generate summary report of all special characters found
            successful_schemas = len(self.schemas) - len(schema_errors)
            was_interrupted = self._shutdown_event.is_set()
            
            if self.global_violations and successful_schemas > 0:
                self._generate_summary_report()
            elif successful_schemas == 0 and not was_interrupted:
                self.logger.warning("All schemas failed to process - no validation results to report")
            elif not was_interrupted:
                self.logger.info("No special characters found in validation scan")

            files_created = len(list(self.output_dir.glob("**/*_validation.csv")))
            self.logger.info("Validation complete. %s CSV files in %s", files_created, self.output_dir)
            self.logger.debug("Global violations dict: %s", dict(self.global_violations))
            
            # Print results summary
            print("\n" + "="*50)
            if was_interrupted:
                print("⚠ Validation interrupted - partial results saved")
                print(f"  To resume this run, use: python special_characters.py --resume")
                # Print state summary
                state_summary = self.state_manager.get_summary()
                if state_summary.get("schemas"):
                    print(f"  Progress: {sum(s['processed_count'] for s in state_summary['schemas'].values())} tables processed so far")
            if dry_run_config.get("enabled", False) or self.extraction_mode:
                print("[OK] Dry-run completed (metadata-only). No data validation performed.")
                print(f"Per-table metadata: {self.output_dir}/<schema>/<table>.yaml")
                print(f"Schema rollups: {self.output_dir}/<schema>/rollup.yaml")
            elif self.global_violations:
                print("[OK] Validation complete.")
                print(f"{files_created} tables have violations and they can be found in: {self.output_dir}")
            elif not was_interrupted:
                print("[OK] No special characters found - all text data complies with allowed character set")
            print("="*50)

            if schema_errors:
                print("\n" + "="*50)
                print("[WARNING] SCHEMA PROCESSING ERRORS:")
                for schema, error in schema_errors.items():
                    print(f"  - {error}")
                print("="*50)

            if dry_run_config.get("enabled", False):
                print(f"Sample CSVs (dry-run): {self.output_dir}/<schema>/<table>_samples.csv")
            print(f"Log file: {self.log_file}")

            # Print location of classification files (per-table YAML files are written by table_processor)
            # These are now written for both dry-run and actual runs
            if self.metadata_manager:
                print(f"Per-table classifications written to: {self.output_dir}/<schema>/<table>.yaml")
                if dry_run_config.get("enabled", False) or self.extraction_mode:
                    print(f"Classification rollups written to: {self.output_dir}/<schema>/rollup.yaml")
        
        finally:
            # Shutdown metadata writer (wait for pending writes to complete)
            shutdown_global_metadata_writer(timeout=30.0)
            self.logger.info("MetadataWriter shutdown complete")
            
            # Stop watchdog file observer if running
            if self._watchdog_observer is not None:
                try:
                    self._watchdog_observer.stop()
                    self._watchdog_observer.join(timeout=5.0)
                    self.logger.info("[WATCHDOG] Config file watcher stopped")
                except Exception as e:
                    self.logger.warning("[WATCHDOG] Error stopping file watcher: %s", str(e))
            
            # Restore original signal handlers
            self._restore_signal_handlers()

    def _generate_summary_report(self) -> None:
        """Generate a summary CSV of all special characters found across all tables and schemas."""
        summary_file = self.project_root / "special_characters_summary.csv"
        
        # Safely read global_violations under lock to ensure consistency
        with self.lock:
            summary_data: List[Tuple[str, int, int, int]] = []
            
            for char, locations in sorted(self.global_violations.items()):
                total_count = sum(locations.values())
                affected_tables = len(locations)
                # Use rsplit to handle table names with dots (schema is first part before first dot)
                affected_schemas = len(set(schema_table.split(".", 1)[0] for schema_table in locations.keys()))
                summary_data.append((char, total_count, affected_tables, affected_schemas))
        
        # Sort by total occurrences (descending)
        summary_data.sort(key=lambda x: x[1], reverse=True)
        
        with summary_file.open("w", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            writer.writerow(["special_character", "unicode_codepoint", "total_occurrences", "affected_tables", "affected_schemas"])
            
            for char, total_count, affected_tables, affected_schemas in summary_data:
                codepoint = f"U+{ord(char):04X}"
                writer.writerow([char, codepoint, total_count, affected_tables, affected_schemas])
        
        self.logger.info("Special characters summary written to %s", summary_file)
        print(f"Special characters summary: {summary_file}")


def _validate_config_command(project_root: Path) -> bool:
    """Validate configuration without running full validation.
    
    Args:
        project_root: Root directory of the project
    
    Returns:
        True if all validation checks pass, False otherwise
    """
    print("Validating configuration...\n")
    passed = 0
    failed = 0
    
    try:
        print("[1/5] Checking YAML syntax...")
        loader = ConfigLoader(project_root)
        config = loader.load()
        print("  [OK] YAML syntax valid\n")
        passed += 1
    except Exception as e:
        if "Duplicate key" in str(e):
            print(f"  [FAIL] Duplicate keys in configuration: {e}\n")
        elif "validation" in str(e).lower():
            print(f"  [FAIL] Configuration validation failed: {e}\n")
        elif "Environment variable" in str(e):
            print(f"  [FAIL] Environment variable expansion failed: {e}\n")
        else:
            print(f"  [FAIL] Failed to load configuration: {e}\n")
        failed += 1
        return False
    
    try:
        print("[2/5] Checking database connectivity...")
        schemas = config.get("database", {}).get("schemas", [None])
        schema = schemas[0] if schemas else None
        with OracleConnection(config, schema=schema) as conn:
            # Connection test is successful if we reach here
            pass
        print("  [OK] Database connection successful\n")
        passed += 1
    except Exception as e:
        print(f"  [FAIL] Database connection failed: {e}\n")
        failed += 1
    
    try:
        print("[3/5] Checking pattern compilation...")
        column_types = config.get("column_types", {})
        if not column_types:
            raise ValueError("'column_types' section is required in configuration")
        pb = TypePatternBuilder(column_types)
        type_names = pb.get_type_names()
        print(f"  [OK] Successfully compiled {len(type_names)} column types: {', '.join(type_names)}\n")
        passed += 1
    except Exception as e:
        print(f"  [FAIL] Pattern compilation failed: {e}\n")
        failed += 1
    
    try:
        print("[4/5] Checking output directory...")
        output_dir = project_root / config.get("output", {}).get("output_dir", "validation_results")
        output_dir.mkdir(parents=True, exist_ok=True)
        
        # Test write permissions by creating and deleting a test file
        test_file = output_dir / ".test_write_permission"
        try:
            test_file.write_text("test")
            test_file.unlink()
            print(f"  [OK] Output directory accessible and writable: {output_dir}\n")
        except PermissionError:
            raise PermissionError(f"Output directory is not writable: {output_dir}")
        except OSError as e:
            raise OSError(f"Failed to write to output directory: {e}")
        
        passed += 1
    except Exception as e:
        print(f"  [FAIL] Output directory check failed: {e}\n")
        failed += 1
    
    try:
        print("[5/5] Checking disk space...")
        output_config = config.get("output", {})
        min_free_space_gb = float(output_config.get("min_free_space_gb", 1.0))
        output_dir = project_root / output_config.get("output_dir", "validation_results")
        
        # Get disk usage for output directory (or parent if doesn't exist yet)
        check_path = output_dir if output_dir.exists() else output_dir.parent
        stat_result = shutil.disk_usage(check_path)
        free_space_gb = stat_result.free / (1024 ** 3)
        
        if free_space_gb < min_free_space_gb:
            raise RuntimeError(
                f"Insufficient disk space: {free_space_gb:.2f} GB free, "
                f"but {min_free_space_gb:.2f} GB required"
            )
        
        print(f"  [OK] Disk space OK: {free_space_gb:.2f} GB free (required: {min_free_space_gb:.2f} GB)\n")
        passed += 1
    except Exception as e:
        print(f"  [FAIL] Disk space check failed: {e}\n")
        failed += 1
    
    print("="*50)
    print(f"Validation Summary: {passed} passed, {failed} failed")
    print("="*50)
    
    return failed == 0


def validate_schema() -> None:
    parser = argparse.ArgumentParser(
        description="Oracle Special Character Validator",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="Examples:\n"
               "  python special_characters.py              # Use config file settings\n"
               "  python special_characters.py --dry-run    # Force dry-run mode\n"
               "  python special_characters.py --validate-config  # Validate config and run\n"
               "  python special_characters.py --resume     # Resume incomplete run (skips processed tables)\n"
               "  python special_characters.py --dry-run --resume  # Resume dry-run\n"
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Force dry-run mode (overrides config file dry_run.enabled setting)"
    )
    parser.add_argument(
        "--resume",
        action="store_true",
        help="Resume from a previous incomplete run, skipping already-processed tables"
    )
    parser.add_argument(
        "--validate-config",
        action="store_true",
        help="Validate configuration before running validation (does not exit on success)"
    )
    parser.add_argument(
        "--classification-mode",
        choices=["merge", "overwrite"],
        default="overwrite",
        help="How to handle existing classifications during dry-run: merge adds/updates, overwrite replaces all (default)"
    )
    args = parser.parse_args()
    
    project_root = Path(__file__).resolve().parents[2]
    
    # Import here to use updated config loader with error handling
    from validator.error_handler import check_preflight_conditions
    
    if args.validate_config:
        success = _validate_config_command(project_root)
        if not success:
            sys.exit(1)
        # If validation passed, continue with validation run
        print("\nConfiguration validated successfully. Proceeding with validation...\n")
    else:
        # Always validate config on startup (silent mode - log warnings/errors only)
        print("Validating configuration on startup...")
        success = _validate_config_command(project_root)
        if not success:
            print("\nWARNING: Configuration validation failed. Attempting to continue, but errors may occur.\n")
        else:
            print("Configuration validation passed.\n")
    
    # Perform preflight checks before starting validation
    print("\nPerforming preflight checks...")
    try:
        config_loader = ConfigLoader(project_root)
        config = config_loader.load()
        
        db_config = config.get("database", {})
        db_host = db_config.get("host", "localhost")
        db_port = db_config.get("port", 1521)
        output_config = config.get("output", {})
        output_dir = project_root / output_config.get("output_dir", "validation_results")
        
        if not check_preflight_conditions(db_host, db_port, output_dir, show_user_message=True):
            print("\n[WARNING] Some preflight checks failed, but attempting to continue...\n")
    except Exception as e:
        print(f"\n[WARNING] Could not perform preflight checks: {e}\n")
    
    # Check database authentication BEFORE starting validation
    # This prevents account lockout from repeated failed login attempts
    # CRITICAL: Must be done AFTER preflight checks but BEFORE ValidatorApp initialization
    try:
        from validator.error_handler import check_database_authentication
        print("\nChecking database authentication...")
        config_loader = ConfigLoader(project_root)
        config = config_loader.load()
        
        if not check_database_authentication(config, show_user_message=True):
            print("\n[ERROR] Database authentication failed. Cannot proceed with validation.")
            print("[SOLUTION] Please verify your database credentials in db_config.yaml")
            sys.exit(1)
        print()  # Blank line for readability
    except SystemExit:
        # Re-raise sys.exit() calls (from check_database_authentication)
        raise
    except Exception as e:
        print(f"\n[ERROR] Authentication check failed: {e}\n")
        sys.exit(1)
    
    try:
        app = ValidatorApp(
            project_root,
            dry_run_override=args.dry_run,
            classification_mode=args.classification_mode,
            resume=args.resume
        )
    except ValueError as e:
        # Configuration validation error - show user-friendly message
        print("\n" + "="*80)
        print("[CONFIGURATION ERROR]")
        print("="*80)
        print(f"\n{str(e)}")
        print("\n[SOLUTION]")
        print("Please fix the configuration issue above in db_config.yaml and restart.")
        print("="*80 + "\n")
        sys.exit(1)
    except Exception as e:
        # Other startup errors
        print("\n" + "="*80)
        print("[STARTUP ERROR]")
        print("="*80)
        print(f"\n{type(e).__name__}: {str(e)}")
        print("\n[SOLUTION]")
        print("Check the application logs for more details: validation.log")
        print("="*80 + "\n")
        sys.exit(1)
    
    try:
        app.run()
    except KeyboardInterrupt:
        print("\nValidation interrupted by user. Exiting...")
        sys.exit(1)


if __name__ == "__main__":
    validate_schema()
