"""
Pub/Sub system for event-driven exclusion notifications.

Provides thread-safe publish-subscribe messaging for notifying validation
threads when tables are excluded from configuration during runtime.

Hot-Reload Events:
    - FilteringReloadEvent: Published when filtering configuration changes
    - ColumnTypesReloadEvent: Published when column type patterns change
    - PerformanceReloadEvent: Published when performance tuning settings change

Metadata Events (Pure Pub/Sub):
    - MetadataWriteEvent: Published by workers to request metadata writes
    - MetadataWriter: Single-threaded subscriber that serializes all writes

Event Publication Order (Best-Effort with Exception Safety):
    1. FilteringReloadEvent - Update exclude/include tables first
    2. ColumnTypesReloadEvent - Update column type patterns second
    3. PerformanceReloadEvent - Update performance tuning settings last

Thread Safety Guarantees:
    - Atomic dict assignment: self.config = new_dict is GIL-protected
    - Ordered event publication: filtering -> column_types -> performance
    - Exception safety: Callback exceptions logged, program continues
    - Advisory timeouts: Measured but not enforced (Python limitation)
    - Metadata writes serialized via message queue (no locks needed)
"""

import logging
import queue
import threading
import time
from datetime import datetime
from fnmatch import fnmatch
from typing import Any, Callable, Dict, List, Optional


# =============================================================================
# HOT-RELOAD EVENT CLASSES
# =============================================================================

class FilteringReloadEvent:
    """Event published when filtering configuration changes.
    
    Thread Safety:
        Immutable frozensets ensure event data cannot be modified after creation.
        Safe to pass between threads without synchronization.
    
    Attributes:
        exclude_tables: Frozenset of table exclusion patterns (fnmatch style)
        include_tables: Frozenset of table inclusion patterns (fnmatch style)
        include_columns: Dict mapping table names to list of column inclusion patterns
        exclude_columns: Dict mapping table names to list of column exclusion patterns
        schema: Schema name this event applies to (for multi-schema support)
        timestamp: Time event was created
    """
    
    def __init__(
        self,
        exclude_tables: frozenset,
        include_tables: frozenset,
        include_columns: Optional[Dict[str, List[str]]] = None,
        exclude_columns: Optional[Dict[str, List[str]]] = None,
        schema: str = None
    ):
        self.exclude_tables = exclude_tables
        self.include_tables = include_tables
        self.include_columns = include_columns or {}  # {table_name: [column_patterns]}
        self.exclude_columns = exclude_columns or {}  # {table_name: [column_patterns]}
        self.schema = schema  # None = apply to all schemas, specific schema = apply to that schema only
        self.timestamp = time.time()
    
    def __repr__(self) -> str:
        schema_str = f", schema={self.schema}" if self.schema else ""
        col_str = f", inc_cols={len(self.include_columns)} tables, exc_cols={len(self.exclude_columns)} tables"
        return (f"FilteringReloadEvent(exclude={len(self.exclude_tables)} patterns, "
                f"include={len(self.include_tables)} patterns{col_str}{schema_str}, ts={self.timestamp})")


class ColumnTypesReloadEvent:
    """Event published when column type configuration changes.
    
    Carries updated TypePatternBuilder for column type classification.
    
    Attributes:
        type_pattern_builder: New TypePatternBuilder instance with updated patterns
        timestamp: Time event was created
    """
    
    def __init__(self, type_pattern_builder):
        self.type_pattern_builder = type_pattern_builder
        self.timestamp = time.time()
    
    def __repr__(self) -> str:
        return f"ColumnTypesReloadEvent(ts={self.timestamp})"


class PerformanceReloadEvent:
    """Event published when performance tuning configuration changes.
    
    Only abort_check_frequency is hot-reloadable. Other parameters like batch_size
    require application restart (ThreadPoolExecutor is immutable).
    
    Attributes:
        abort_check_frequency: How often to check for abort during row processing (HOT-RELOADABLE)
        timestamp: Time event was created
    """
    
    def __init__(self, abort_check_frequency: int):
        self.abort_check_frequency = abort_check_frequency
        self.timestamp = time.time()
    
    def __repr__(self) -> str:
        return f"PerformanceReloadEvent(abort_freq={self.abort_check_frequency})"


class DatabaseReloadEvent:
    """Event published when database configuration changes.
    
    Signals that database connection pool configuration may have changed.
    Schema threads should pause at safe points to allow pool reconfiguration.
    
    Attributes:
        databases: Dict of database configurations (db_alias -> config)
        timestamp: Time event was created
    """
    
    def __init__(self, databases: Dict[str, Dict[str, Any]]):
        self.databases = databases
        self.timestamp = time.time()
    
    def __repr__(self) -> str:
        return f"DatabaseReloadEvent(databases={list(self.databases.keys())}, ts={self.timestamp})"


class SchedulingReloadEvent:
    """Event published when scheduling configuration changes.
    
    Signals that validation scheduling intervals or enabled flags changed.
    Schema threads should pause to allow job schedule updates.
    
    Attributes:
        scheduling: Updated scheduling configuration section
        timestamp: Time event was created
    """
    
    def __init__(self, scheduling: Dict[str, Any]):
        self.scheduling = scheduling
        self.timestamp = time.time()
    
    def __repr__(self) -> str:
        return f"SchedulingReloadEvent(ts={self.timestamp})"


class TableValidationCompleteEvent:
    """Event published when a table completes its initial validation.
    
    Signals to the scheduler that a table has finished its first full validation
    and is now ready to be scheduled for periodic re-validation.
    
    Attributes:
        database_alias: Database alias (e.g., 'default_database' or custom name)
        schema: Schema name of the completed table
        table: Table name that completed validation
        total_rows: Total rows processed in the table
        timestamp: Time event was created
    """
    
    def __init__(self, database_alias: str, schema: str, table: str, total_rows: int):
        self.database_alias = database_alias
        self.schema = schema
        self.table = table
        self.total_rows = total_rows
        self.timestamp = time.time()
    
    def __repr__(self) -> str:
        return f"TableValidationCompleteEvent(db={self.database_alias}, schema={self.schema}, table={self.table}, rows={self.total_rows})"


class ConfigSubscriber:
    """Subscribes to configuration reload events.
    
    Each subscriber maintains its own callbacks for different event types.
    Callbacks are invoked with timeout measurement (advisory, not enforced).
    
    Thread Safety:
        - Uses RLock to protect callback registration
        - Callbacks executed within lock to prevent concurrent modification
        - Timeout is advisory only (cannot interrupt Python threads)
    
    Example:
        subscriber = ConfigSubscriber()
        subscriber.on_filtering_reload(lambda e: print(f"Filtering changed: {e}"))
        subscriber.on_performance_reload(lambda e: print(f"Performance changed: {e}"))
    """
    
    def __init__(self, callback_timeout_seconds: float = 5.0):
        """Initialize subscriber with optional callback timeout.
        
        Args:
            callback_timeout_seconds: Advisory timeout for callbacks (logs warning if exceeded)
        """
        self._filtering_callback = None
        self._column_types_callback = None
        self._performance_callback = None
        self._database_callback = None
        self._scheduling_callback = None
        self._lock = threading.RLock()
        self._callback_timeout = callback_timeout_seconds
        self.logger = logging.getLogger(__name__)
    
    def on_filtering_reload(self, callback: Callable[[FilteringReloadEvent], None]) -> None:
        """Register callback for filtering reload events.
        
        Args:
            callback: Function called when filtering config changes
        """
        with self._lock:
            self._filtering_callback = callback
        get_global_publisher().subscribe_filtering_reload(self)
    
    def on_column_types_reload(self, callback: Callable[[ColumnTypesReloadEvent], None]) -> None:
        """Register callback for column types reload events.
        
        Args:
            callback: Function called when column types config changes
        """
        with self._lock:
            self._column_types_callback = callback
        get_global_publisher().subscribe_column_types_reload(self)
    
    def on_performance_reload(self, callback: Callable[[PerformanceReloadEvent], None]) -> None:
        """Register callback for performance reload events.
        
        Args:
            callback: Function called when performance config changes
        """
        with self._lock:
            self._performance_callback = callback
        get_global_publisher().subscribe_performance_reload(self)
    
    def on_database_reload(self, callback: Callable[[DatabaseReloadEvent], None]) -> None:
        """Register callback for database reload events.
        
        Args:
            callback: Function called when database config changes
        """
        with self._lock:
            self._database_callback = callback
        get_global_publisher().subscribe_database_reload(self)
    
    def on_scheduling_reload(self, callback: Callable[[SchedulingReloadEvent], None]) -> None:
        """Register callback for scheduling reload events.
        
        Args:
            callback: Function called when scheduling config changes
        """
        with self._lock:
            self._scheduling_callback = callback
        get_global_publisher().subscribe_scheduling_reload(self)
    
    def handle_filtering_reload(self, event: FilteringReloadEvent) -> None:
        """Handle filtering reload event with timeout measurement.
        
        Args:
            event: FilteringReloadEvent to process
        
        Note:
            Timeout is advisory - callback continues even if exceeded.
            Python cannot safely interrupt threads mid-execution.
        """
        with self._lock:
            if self._filtering_callback:
                start = time.time()
                try:
                    self._filtering_callback(event)
                except Exception as e:
                    self.logger.error(
                        "Exception in filtering reload callback: %s",
                        str(e),
                        exc_info=True
                    )
                elapsed = time.time() - start
                if elapsed > self._callback_timeout:
                    self.logger.warning(
                        "Filtering reload callback took %.2fs (advisory timeout: %.2fs)",
                        elapsed,
                        self._callback_timeout
                    )
    
    def handle_column_types_reload(self, event: ColumnTypesReloadEvent) -> None:
        """Handle column types reload event with timeout measurement.
        
        Args:
            event: ColumnTypesReloadEvent to process
        """
        with self._lock:
            if self._column_types_callback:
                start = time.time()
                try:
                    self._column_types_callback(event)
                except Exception as e:
                    self.logger.error(
                        "Exception in column types reload callback: %s",
                        str(e),
                        exc_info=True
                    )
                elapsed = time.time() - start
                if elapsed > self._callback_timeout:
                    self.logger.warning(
                        "Column types reload callback took %.2fs (advisory timeout: %.2fs)",
                        elapsed,
                        self._callback_timeout
                    )
    
    def handle_performance_reload(self, event: PerformanceReloadEvent) -> None:
        """Handle performance reload event with timeout measurement.
        
        Args:
            event: PerformanceReloadEvent to process
        """
        with self._lock:
            if self._performance_callback:
                start = time.time()
                try:
                    self._performance_callback(event)
                except Exception as e:
                    self.logger.error(
                        "Exception in performance reload callback: %s",
                        str(e),
                        exc_info=True
                    )
                elapsed = time.time() - start
                if elapsed > self._callback_timeout:
                    self.logger.warning(
                        "Performance reload callback took %.2fs (advisory timeout: %.2fs)",
                        elapsed,
                        self._callback_timeout
                    )
    
    def handle_database_reload(self, event: DatabaseReloadEvent) -> None:
        """Handle database reload event with timeout measurement.
        
        Args:
            event: DatabaseReloadEvent to process
        """
        with self._lock:
            if self._database_callback:
                start = time.time()
                try:
                    self._database_callback(event)
                except Exception as e:
                    self.logger.error(
                        "Exception in database reload callback: %s",
                        str(e),
                        exc_info=True
                    )
                elapsed = time.time() - start
                if elapsed > self._callback_timeout:
                    self.logger.warning(
                        "Database reload callback took %.2fs (advisory timeout: %.2fs)",
                        elapsed,
                        self._callback_timeout
                    )
    
    def handle_scheduling_reload(self, event: SchedulingReloadEvent) -> None:
        """Handle scheduling reload event with timeout measurement.
        
        Args:
            event: SchedulingReloadEvent to process
        """
        with self._lock:
            if self._scheduling_callback:
                start = time.time()
                try:
                    self._scheduling_callback(event)
                except Exception as e:
                    self.logger.error(
                        "Exception in scheduling reload callback: %s",
                        str(e),
                        exc_info=True
                    )
                elapsed = time.time() - start
                if elapsed > self._callback_timeout:
                    self.logger.warning(
                        "Scheduling reload callback took %.2fs (advisory timeout: %.2fs)",
                        elapsed,
                        self._callback_timeout
                    )


# =============================================================================
# METADATA WRITE EVENT (PURE PUB/SUB FOR FILE I/O)
# =============================================================================

class MetadataWriteEvent:
    """Event published when a worker wants to write metadata.
    
    Pure pub/sub model: Workers publish events, single MetadataWriter
    subscriber serializes all writes (no locks needed).
    
    Attributes:
        schema: Database schema name
        table: Table name
        metadata: Metadata dictionary to write
        validation_start_time: Optional ISO format timestamp when validation started
        validation_end_time: Optional ISO format timestamp when validation completed
        last_validation_timestamp: Optional ISO format timestamp of latest validation attempt
        timestamp: Time event was created
    """
    
    def __init__(
        self,
        schema: str,
        table: str,
        metadata: Dict[str, Any],
        validation_start_time: Optional[str] = None,
        validation_end_time: Optional[str] = None,
        last_validation_timestamp: Optional[str] = None,
    ):
        self.schema = schema
        self.table = table
        self.metadata = metadata
        self.validation_start_time = validation_start_time
        self.validation_end_time = validation_end_time
        self.last_validation_timestamp = last_validation_timestamp
        self.timestamp = time.time()
    
    def __repr__(self) -> str:
        return f"MetadataWriteEvent(schema={self.schema}, table={self.table}, ts={self.timestamp})"


class MetadataWriter:
    """Single-threaded metadata writer that subscribes to MetadataWriteEvents.
    
    Pure pub/sub design: All metadata writes are serialized through a message queue.
    No locks required - the queue naturally serializes concurrent write requests.
    
    Thread Safety:
        - Worker threads publish MetadataWriteEvents to a thread-safe queue
        - Single daemon writer thread consumes events and writes sequentially
        - No locks needed - queue provides natural serialization
    
    Example:
        writer = MetadataWriter(metadata_manager)
        writer.start()
        
        # Workers publish events (from any thread)
        writer.publish(MetadataWriteEvent("HR", "EMPLOYEES", {...}))
        
        # On shutdown
        writer.stop()
    """
    
    def __init__(self, metadata_manager, queue_size: int = 1000):
        """Initialize metadata writer.
        
        Args:
            metadata_manager: MetadataManager instance for actual file I/O
            queue_size: Maximum pending write requests (0 = unlimited)
        """
        self._metadata_manager = metadata_manager
        self._queue: queue.Queue = queue.Queue(maxsize=queue_size)
        self._shutdown_event = threading.Event()
        self._writer_thread: Optional[threading.Thread] = None
        self.logger = logging.getLogger(__name__)
        self._writes_completed = 0
        self._writes_failed = 0
    
    def start(self) -> None:
        """Start the background writer thread."""
        if self._writer_thread is not None and self._writer_thread.is_alive():
            self.logger.warning("MetadataWriter already running")
            return
        
        self._shutdown_event.clear()
        self._writer_thread = threading.Thread(
            target=self._writer_loop,
            name="MetadataWriter",
            daemon=True
        )
        self._writer_thread.start()
        self.logger.info("MetadataWriter started")
    
    def stop(self, timeout: float = 10.0) -> None:
        """Stop the writer thread, waiting for pending writes to complete.
        
        Args:
            timeout: Maximum seconds to wait for pending writes
        """
        self._shutdown_event.set()
        
        if self._writer_thread is not None:
            self._writer_thread.join(timeout=timeout)
            if self._writer_thread.is_alive():
                self.logger.warning(
                    "MetadataWriter did not stop cleanly after %.1fs (pending writes may be lost)",
                    timeout
                )
            else:
                self.logger.info(
                    "MetadataWriter stopped: %d writes completed, %d failed",
                    self._writes_completed,
                    self._writes_failed
                )
    
    def publish(self, event: MetadataWriteEvent) -> bool:
        """Publish a metadata write event to the queue.
        
        Args:
            event: MetadataWriteEvent to queue for writing
        
        Returns:
            True if event was queued, False if queue is full
        """
        try:
            self._queue.put_nowait(event)
            return True
        except queue.Full:
            self.logger.error(
                "MetadataWriter queue full, dropping write for %s.%s",
                event.schema,
                event.table
            )
            return False
    
    def _writer_loop(self) -> None:
        """Background loop that processes write events sequentially."""
        while not self._shutdown_event.is_set():
            try:
                # Wait for event with timeout to allow shutdown checks
                event = self._queue.get(timeout=0.5)
                self._process_write(event)
                self._queue.task_done()
            except queue.Empty:
                continue
            except Exception as e:
                self.logger.error(
                    "Unexpected error in MetadataWriter loop: %s",
                    str(e),
                    exc_info=True
                )
        
        # Drain remaining events on shutdown
        self._drain_queue()
    
    def _drain_queue(self) -> None:
        """Process remaining events in queue during shutdown."""
        remaining = 0
        while True:
            try:
                event = self._queue.get_nowait()
                self._process_write(event)
                self._queue.task_done()
                remaining += 1
            except queue.Empty:
                break
        
        if remaining > 0:
            self.logger.info("MetadataWriter drained %d pending writes on shutdown", remaining)
    
    def _process_write(self, event: MetadataWriteEvent) -> None:
        """Process a single write event.
        
        Args:
            event: MetadataWriteEvent to process
        """
        try:
            self._metadata_manager.write_metadata_direct(
                schema=event.schema,
                table=event.table,
                metadata=event.metadata,
                validation_start_time=event.validation_start_time,
                validation_end_time=event.validation_end_time,
                last_validation_timestamp=event.last_validation_timestamp,
            )
            self._writes_completed += 1
        except Exception as e:
            self._writes_failed += 1
            self.logger.error(
                "Failed to write metadata for %s.%s: %s",
                event.schema,
                event.table,
                str(e),
                exc_info=True
            )
    
    def get_stats(self) -> Dict[str, int]:
        """Get writer statistics.
        
        Returns:
            Dict with 'completed', 'failed', 'pending' counts
        """
        return {
            "completed": self._writes_completed,
            "failed": self._writes_failed,
            "pending": self._queue.qsize(),
        }


# Global metadata writer singleton
_global_metadata_writer: Optional[MetadataWriter] = None


def get_global_metadata_writer() -> Optional[MetadataWriter]:
    """Get global metadata writer singleton (if initialized).
    
    Returns:
        Global MetadataWriter instance or None if not initialized
    """
    return _global_metadata_writer


def init_global_metadata_writer(metadata_manager, queue_size: int = 1000) -> MetadataWriter:
    """Initialize and start global metadata writer singleton.
    
    Args:
        metadata_manager: MetadataManager instance
        queue_size: Maximum pending write requests
    
    Returns:
        Initialized MetadataWriter instance
    """
    global _global_metadata_writer
    
    if _global_metadata_writer is None:
        _global_metadata_writer = MetadataWriter(metadata_manager, queue_size)
        _global_metadata_writer.start()
    return _global_metadata_writer


def shutdown_global_metadata_writer(timeout: float = 10.0) -> None:
    """Shutdown global metadata writer, waiting for pending writes.
    
    Args:
        timeout: Maximum seconds to wait for pending writes
    """
    global _global_metadata_writer
    
    if _global_metadata_writer is not None:
        _global_metadata_writer.stop(timeout)
        _global_metadata_writer = None


# =============================================================================
# EXCLUSION EVENT CLASSES (EXISTING)
# =============================================================================

class ExclusionEvent:
    """Represents a table exclusion event."""
    
    def __init__(self, schema: str, table_name: str, reason: str = "EXCLUDED"):
        """Initialize exclusion event.
        
        Args:
            schema: Schema name (e.g., "VBMSUI")
            table_name: Table name to exclude
            reason: Reason for exclusion (e.g., "EXCLUDED", "CONFIG_RELOAD")
        """
        self.schema = schema
        self.table_name = table_name
        self.reason = reason
        self.timestamp = datetime.now().isoformat()
    
    def __repr__(self) -> str:
        return f"ExclusionEvent(schema={self.schema}, table={self.table_name}, reason={self.reason}, ts={self.timestamp})"
    
    def to_dict(self) -> Dict:
        """Convert event to dictionary."""
        return {
            "schema": self.schema,
            "table": self.table_name,
            "reason": self.reason,
            "timestamp": self.timestamp,
        }


class ExclusionPublisher:
    """Publishes table exclusion events to all subscribers.
    
    Thread-safe broadcast messaging system for notifying validation threads
    when tables are excluded during runtime (config reload).
    
    Hot-Reload Support:
        Supports configuration hot-reload via section-specific events.
        Events are published in strict order: filtering -> column_types -> performance
        to ensure dependencies are resolved correctly.
    
    Thread Safety:
        - Uses RLock for each subscriber list
        - Subscribers are copied before iteration to prevent modification issues
        - Callbacks executed outside locks to prevent deadlock
        - Exception in one callback doesn't prevent others from executing
    """
    
    def __init__(self):
        """Initialize publisher with empty subscriber lists."""
        self._subscribers: List[ExclusionSubscriber] = []
        self._lock = threading.RLock()
        self._performance_subscribers: List[Callable] = []  # Performance event subscribers
        self._performance_lock = threading.RLock()  # Separate lock for performance subscribers
        
        # Hot-reload config subscribers
        self._filtering_subscribers: List[ConfigSubscriber] = []
        self._column_types_subscribers: List[ConfigSubscriber] = []
        self._performance_reload_subscribers: List[ConfigSubscriber] = []
        self._database_reload_subscribers: List[ConfigSubscriber] = []
        self._scheduling_reload_subscribers: List[ConfigSubscriber] = []
        self._validation_complete_subscribers: List[Callable] = []  # Validation complete callbacks
        self._config_lock = threading.RLock()  # Lock for config reload subscribers
        
        self.logger = logging.getLogger(__name__)
    
    def subscribe(self, subscriber: 'ExclusionSubscriber') -> None:
        """Register a subscriber to receive exclusion events.
        
        Args:
            subscriber: ExclusionSubscriber instance to register
        """
        with self._lock:
            if subscriber not in self._subscribers:
                self._subscribers.append(subscriber)
                self.logger.debug("Subscriber registered for exclusion events: %s", subscriber)
    
    def unsubscribe(self, subscriber: 'ExclusionSubscriber') -> None:
        """Unregister a subscriber.
        
        Args:
            subscriber: ExclusionSubscriber instance to unregister
        """
        with self._lock:
            if subscriber in self._subscribers:
                self._subscribers.remove(subscriber)
                self.logger.debug("Subscriber unregistered: %s", subscriber)
    
    def publish(self, schema: str, table_name: str, reason: str = "EXCLUDED") -> None:
        """Publish exclusion event to all subscribers.
        
        Broadcasts the event to all registered subscribers with thread-safe
        notification. Each subscriber's on_excluded callback is invoked
        immediately in the caller's thread context.
        
        Args:
            schema: Schema name (e.g., "VBMSUI")
            table_name: Table name being excluded
            reason: Reason for exclusion
        """
        event = ExclusionEvent(schema, table_name, reason)
        
        with self._lock:
            # Copy list to avoid iteration issues if subscribers change during notification
            subscribers_copy = list(self._subscribers)
        
        self.logger.info(
            "Publishing exclusion event: schema=%s, table=%s, reason=%s, subscribers=%d",
            schema, table_name, reason, len(subscribers_copy)
        )
        
        # Notify all subscribers (outside lock to prevent deadlock)
        for subscriber in subscribers_copy:
            try:
                subscriber._notify_exclusion(event)
            except Exception as e:
                self.logger.error(
                    "Error notifying subscriber %s of exclusion %s: %s",
                    subscriber, event, str(e)
                )
    
    def get_subscriber_count(self) -> int:
        """Get current number of registered subscribers."""
        with self._lock:
            return len(self._subscribers)
    
    def subscribe_to_performance(self, callback: Callable) -> None:
        """Subscribe to performance change events.
        
        Args:
            callback: Callable that receives PerformanceChangeEvent
        """
        with self._performance_lock:
            if callback not in self._performance_subscribers:
                self._performance_subscribers.append(callback)
        self.logger.debug("Subscribed to performance changes")
    
    def publish_performance(self, event: 'PerformanceChangeEvent') -> None:
        """Publish performance change event to all subscribers.
        
        Args:
            event: PerformanceChangeEvent to broadcast
        """
        with self._performance_lock:
            # Copy list to avoid iteration issues if subscribers change during notification
            subscribers_copy = list(self._performance_subscribers)
        
        # Notify all subscribers (outside lock to prevent deadlock)
        for subscriber in subscribers_copy:
            try:
                subscriber(event)
            except Exception as e:
                self.logger.error(f"Error notifying performance subscriber: {e}")

    # =========================================================================
    # HOT-RELOAD CONFIG SUBSCRIPTION METHODS
    # =========================================================================
    
    def subscribe_filtering_reload(self, subscriber: 'ConfigSubscriber') -> None:
        """Register subscriber for filtering reload events.
        
        Args:
            subscriber: ConfigSubscriber instance to register
        """
        with self._config_lock:
            if subscriber not in self._filtering_subscribers:
                self._filtering_subscribers.append(subscriber)
        self.logger.debug("Subscriber registered for filtering reload events")
    
    def subscribe_column_types_reload(self, subscriber: 'ConfigSubscriber') -> None:
        """Register subscriber for column types reload events.
        
        Args:
            subscriber: ConfigSubscriber instance to register
        """
        with self._config_lock:
            if subscriber not in self._column_types_subscribers:
                self._column_types_subscribers.append(subscriber)
        self.logger.debug("Subscriber registered for column types reload events")
    
    def subscribe_performance_reload(self, subscriber: 'ConfigSubscriber') -> None:
        """Register subscriber for performance reload events.
        
        Args:
            subscriber: ConfigSubscriber instance to register
        """
        with self._config_lock:
            if subscriber not in self._performance_reload_subscribers:
                self._performance_reload_subscribers.append(subscriber)
        self.logger.debug("Subscriber registered for performance reload events")
    
    def subscribe_database_reload(self, subscriber: 'ConfigSubscriber') -> None:
        """Register subscriber for database reload events.
        
        Args:
            subscriber: ConfigSubscriber instance to register
        """
        with self._config_lock:
            if subscriber not in getattr(self, '_database_reload_subscribers', []):
                if not hasattr(self, '_database_reload_subscribers'):
                    self._database_reload_subscribers = []
                self._database_reload_subscribers.append(subscriber)
        self.logger.debug("Subscriber registered for database reload events")
    
    def subscribe_scheduling_reload(self, subscriber: 'ConfigSubscriber') -> None:
        """Register subscriber for scheduling reload events.
        
        Args:
            subscriber: ConfigSubscriber instance to register
        """
        with self._config_lock:
            if subscriber not in getattr(self, '_scheduling_reload_subscribers', []):
                if not hasattr(self, '_scheduling_reload_subscribers'):
                    self._scheduling_reload_subscribers = []
                self._scheduling_reload_subscribers.append(subscriber)
        self.logger.debug("Subscriber registered for scheduling reload events")
    
    def subscribe_validation_complete(self, callback: Callable[['TableValidationCompleteEvent'], None]) -> None:
        """Register callback for table validation complete events.
        
        Used by scheduler to be notified when tables complete their initial validation,
        allowing them to be added to the periodic schedule without polling.
        
        Args:
            callback: Function to call when a table completes validation.
                      Receives TableValidationCompleteEvent as argument.
        """
        with self._config_lock:
            if callback not in self._validation_complete_subscribers:
                self._validation_complete_subscribers.append(callback)
        self.logger.debug("Callback registered for validation complete events")
    
    def publish_validation_complete(self, database_alias: str, schema: str, table: str, total_rows: int) -> None:
        """Publish that a table has completed its initial validation.
        
        This notifies the scheduler (and any other subscribers) that a table
        is now ready to be scheduled for periodic re-validation.
        
        Args:
            database_alias: Database alias (e.g., 'default_database' or custom name)
            schema: Schema name of the completed table
            table: Table name that completed validation
            total_rows: Total rows processed in the table
        """
        event = TableValidationCompleteEvent(database_alias, schema, table, total_rows)
        
        with self._config_lock:
            subscribers_copy = list(self._validation_complete_subscribers)
        
        if subscribers_copy:
            self.logger.info(
                "Publishing TableValidationCompleteEvent: %s.%s.%s (%d rows), %d subscribers",
                database_alias, schema, table, total_rows, len(subscribers_copy)
            )
            
            for callback in subscribers_copy:
                try:
                    callback(event)
                except Exception as e:
                    self.logger.error(
                        "Exception in validation complete subscriber: %s",
                        str(e),
                        exc_info=True
                    )
    
    def _validate_column_filtering(
        self,
        include_tables: frozenset,
        exclude_tables: frozenset,
        include_columns: Dict[str, List[str]],
        exclude_columns: Dict[str, List[str]],
        schema: Optional[str] = None
    ) -> List[str]:
        """Validate column filtering configuration for consistency.
        
        Checks that tables referenced in include_columns/exclude_columns:
        1. Are in include_tables (if include_tables is specified and not "*")
        2. Do NOT match any exclude_tables patterns
        
        Args:
            include_tables: Frozenset of table inclusion patterns
            exclude_tables: Frozenset of table exclusion patterns
            include_columns: Dict of table -> column inclusion patterns
            exclude_columns: Dict of table -> column exclusion patterns
            schema: Optional schema name for error messages
        
        Returns:
            List of validation error messages (empty if valid)
        """
        errors = []
        schema_prefix = f"[{schema}] " if schema else ""
        
        # Combine all tables referenced in column filtering
        column_filter_tables = set(include_columns.keys()) | set(exclude_columns.keys())
        
        for table_name in column_filter_tables:
            table_upper = table_name.upper()
            
            # Check 1: Table should be in include_tables (if specified and not "*")
            if include_tables and '*' not in include_tables:
                table_in_include = False
                for pattern in include_tables:
                    if fnmatch(table_upper, pattern.upper()):
                        table_in_include = True
                        break
                
                if not table_in_include:
                    filter_type = "include_columns" if table_name in include_columns else "exclude_columns"
                    errors.append(
                        f"{schema_prefix}Table '{table_name}' has {filter_type} defined but is not in include_tables. "
                        f"Column filtering will have no effect."
                    )
            
            # Check 2: Table should NOT match any exclude_tables pattern
            for pattern in exclude_tables:
                if fnmatch(table_upper, pattern.upper()):
                    filter_type = "include_columns" if table_name in include_columns else "exclude_columns"
                    errors.append(
                        f"{schema_prefix}Table '{table_name}' has {filter_type} defined but matches "
                        f"exclude_tables pattern '{pattern}'. Column filtering will have no effect."
                    )
                    break
        
        return errors

    def publish_config_changes(
        self,
        changed_sections: set,
        filtering_config: dict,
        column_types_config: dict,
        performance_config: dict,
        performance_section_config: dict = None,
        type_pattern_builder_class=None
    ) -> None:
        """Publish configuration changes in strict order: filtering -> column_types -> performance.
        
        This ensures that dependencies are resolved correctly:
        - Filtering must update first (determines which tables to process)
        - Column types second (determines column filtering rules)
        - Performance last (determines abort checks and worker counts)
        
        Thread Safety:
        - Publishers are called only from main thread
        - Subscribers are called from main thread context
        - Each subscriber updates its own reference atomically via dict assignment
        - Order is best-effort: if callback fails, next callback still runs
        - Callback timeout is advisory (not enforced)
        
        Args:
            changed_sections: set of section names that changed (e.g., {'filtering', 'column_types'})
            filtering_config: new filtering configuration dict
            column_types_config: new column types configuration dict
            performance_config: new performance tuning configuration dict (performance_tuning section)
            performance_section_config: new performance section configuration dict (for max_table_workers, etc.)
            type_pattern_builder_class: Optional TypePatternBuilder class for creating new builder
        """
        # Phase 1: Filtering reload (highest priority - affects table selection)
        if 'filtering' in changed_sections:
            # Publish filtering events for ALL configured schemas, not just VBMSUI
            # This ensures TableProcessor workers get their own schema's exclusions
            with self._config_lock:
                subscribers_copy = list(self._filtering_subscribers)
            
            # Collect all schemas that have filtering config
            schemas_with_config = {}
            for schema_name, schema_config in filtering_config.items():
                if isinstance(schema_config, dict):
                    schemas_with_config[schema_name] = schema_config
            
            # If no nested schemas found, use flat format (apply to all schemas)
            if not schemas_with_config:
                # Flat format - single set of patterns for all schemas
                exclude_tables = frozenset(filtering_config.get('exclude_tables', []))
                include_tables = frozenset(filtering_config.get('include_tables', ['*']))
                include_columns = filtering_config.get('include_columns', {})
                exclude_columns = filtering_config.get('exclude_columns', {})
                
                # Validate column filtering config
                validation_errors = self._validate_column_filtering(
                    include_tables, exclude_tables, include_columns, exclude_columns, schema=None
                )
                if validation_errors:
                    for err in validation_errors:
                        self.logger.error("[CONFIG ERROR] %s", err)
                    self.logger.error(
                        "Filtering config rejected due to validation errors - keeping previous config"
                    )
                    return  # Don't publish invalid config
                
                event = FilteringReloadEvent(
                    exclude_tables, include_tables, include_columns, exclude_columns, schema=None
                )
                
                self.logger.debug(
                    "Publishing FilteringReloadEvent (flat format): %d exclude patterns, %d include patterns, "
                    "%d include_columns tables, %d exclude_columns tables, %d subscribers",
                    len(exclude_tables), len(include_tables),
                    len(include_columns), len(exclude_columns), len(subscribers_copy)
                )
                
                for subscriber in subscribers_copy:
                    try:
                        subscriber.handle_filtering_reload(event)
                    except Exception as e:
                        # Graceful degradation - log error and continue
                        self.logger.error(
                            "Exception in filtering reload subscriber: %s",
                            str(e),
                            exc_info=True
                        )
            else:
                # Nested format - publish per-schema events
                for schema_name, schema_config in schemas_with_config.items():
                    exclude_tables = frozenset(schema_config.get('exclude_tables', []))
                    include_tables = frozenset(schema_config.get('include_tables', ['*']))
                    include_columns = schema_config.get('include_columns', {})
                    exclude_columns = schema_config.get('exclude_columns', {})
                    
                    # Validate column filtering config for this schema
                    validation_errors = self._validate_column_filtering(
                        include_tables, exclude_tables, include_columns, exclude_columns, schema=schema_name
                    )
                    if validation_errors:
                        for err in validation_errors:
                            self.logger.error("[CONFIG ERROR] Schema %s: %s", schema_name, err)
                        self.logger.error(
                            "Filtering config for schema %s rejected - keeping previous config",
                            schema_name
                        )
                        continue  # Skip this schema, continue with others
                    
                    event = FilteringReloadEvent(
                        exclude_tables, include_tables, include_columns, exclude_columns, schema=schema_name
                    )
                    
                    self.logger.debug(
                        "Publishing FilteringReloadEvent for schema %s: %d exclude patterns, %d include patterns, "
                        "%d include_columns tables, %d exclude_columns tables, %d subscribers",
                        schema_name, len(exclude_tables), len(include_tables),
                        len(include_columns), len(exclude_columns), len(subscribers_copy)
                    )
                    
                    for subscriber in subscribers_copy:
                        try:
                            subscriber.handle_filtering_reload(event)
                        except Exception as e:
                            # Graceful degradation - log error and continue
                            self.logger.error(
                                "Exception in filtering reload subscriber (schema=%s): %s",
                                schema_name, str(e),
                                exc_info=True
                            )
        
        # Phase 2: Column types reload (medium priority - affects column filtering)
        if 'column_types' in changed_sections:
            # Create new type pattern builder if class provided
            type_pattern_builder = None
            if type_pattern_builder_class and column_types_config:
                try:
                    type_pattern_builder = type_pattern_builder_class(column_types_config)
                except Exception as e:
                    self.logger.error("Failed to create TypePatternBuilder: %s", str(e))
            
            event = ColumnTypesReloadEvent(type_pattern_builder)
            
            with self._config_lock:
                subscribers_copy = list(self._column_types_subscribers)
            
            self.logger.info(
                "Publishing ColumnTypesReloadEvent: %d subscribers",
                len(subscribers_copy)
            )
            
            for subscriber in subscribers_copy:
                try:
                    subscriber.handle_column_types_reload(event)
                except Exception as e:
                    # Graceful degradation - log error and continue
                    self.logger.error(
                        "Exception in column types reload subscriber: %s",
                        str(e),
                        exc_info=True
                    )
        
        # Phase 3: Performance reload (lowest priority - only abort_check_frequency is hot-reloadable)
        # Note: batch_size, threading, and other parameters require restart (immutable objects)
        if 'performance_tuning' in changed_sections or 'performance' in changed_sections:
            perf_tuning_cfg = performance_config if isinstance(performance_config, dict) else {}
            
            # Only reload abort_check_frequency - all else requires restart
            abort_check_frequency = perf_tuning_cfg.get('abort_check_frequency', 500)
            event = PerformanceReloadEvent(abort_check_frequency)
            
            with self._config_lock:
                subscribers_copy = list(self._performance_reload_subscribers)
            
            self.logger.debug(
                "Publishing PerformanceReloadEvent: abort_freq=%d, %d subscribers",
                abort_check_frequency, len(subscribers_copy)
            )
            
            for subscriber in subscribers_copy:
                try:
                    subscriber.handle_performance_reload(event)
                except Exception as e:
                    # Graceful degradation - log error and continue
                    self.logger.error(
                        "Exception in performance reload subscriber: %s",
                        str(e),
                        exc_info=True
                    )


class ExclusionSubscriber:
    """Subscribes to table exclusion events.
    
    Receives notifications when tables are excluded during runtime.
    Each subscriber maintains its own flag state for exclusion events.
    """
    
    def __init__(
        self,
        schema: str,
        callback: Optional[Callable[[ExclusionEvent], None]] = None
    ):
        """Initialize subscriber for a specific schema.
        
        Args:
            schema: Schema name this subscriber monitors
            callback: Optional callback function called on exclusion event
        """
        self.schema = schema
        self.callback = callback
        self.exclusion_received = False
        self.current_event: Optional[ExclusionEvent] = None
        self._lock = threading.Lock()
        self.logger = logging.getLogger(__name__)
    
    def _notify_exclusion(self, event: ExclusionEvent) -> None:
        """Internal method called by publisher to notify of exclusion.
        
        Sets the exclusion_received flag for this subscriber if the event
        matches this subscriber's schema.
        
        Args:
            event: ExclusionEvent to process
        """
        # Only notify if schema matches
        if event.schema != self.schema:
            return
        
        with self._lock:
            self.exclusion_received = True
            self.current_event = event
            self.logger.info(
                "Exclusion event received for %s.%s (reason: %s)",
                event.schema, event.table_name, event.reason
            )
        
        # Call optional callback outside lock
        if self.callback:
            try:
                self.callback(event)
            except Exception as e:
                self.logger.error(
                    "Error in exclusion callback: %s",
                    str(e)
                )
    
    def check_exclusion_received(self) -> bool:
        """Non-blocking check if exclusion event was received.
        
        Returns:
            True if exclusion event received, False otherwise
        """
        with self._lock:
            return self.exclusion_received
    
    def get_current_event(self) -> Optional[ExclusionEvent]:
        """Get current exclusion event without clearing flag.
        
        Returns:
            Current ExclusionEvent or None if none received
        """
        with self._lock:
            return self.current_event
    
    def clear_flag(self) -> None:
        """Clear the exclusion_received flag.
        
        Called after handling the exclusion event to reset for next event.
        """
        with self._lock:
            self.exclusion_received = False
            self.current_event = None
    
    def __repr__(self) -> str:
        return f"ExclusionSubscriber(schema={self.schema}, flag={self.exclusion_received})"


class PerformanceChangeEvent:
    """Event for performance setting changes during validation."""
    
    def __init__(self, setting_name: str, old_value: Any, new_value: Any):
        """Initialize performance change event.
        
        Args:
            setting_name: Name of setting that changed (e.g., 'max_clob_read_size_mb')
            old_value: Previous value
            new_value: New value
        """
        self.setting_name = setting_name
        self.old_value = old_value
        self.new_value = new_value
        self.timestamp = datetime.now()
    
    def __repr__(self) -> str:
        return (f"PerformanceChangeEvent(setting={self.setting_name}, "
                f"{self.old_value} -> {self.new_value}, ts={self.timestamp})")


# Global singleton publisher instance
_global_publisher: Optional[ExclusionPublisher] = None


def get_global_publisher() -> ExclusionPublisher:
    """Get or create global exclusion publisher singleton.
    
    Returns:
        Global ExclusionPublisher instance
    """
    global _global_publisher
    
    if _global_publisher is None:
        _global_publisher = ExclusionPublisher()
    
    return _global_publisher
