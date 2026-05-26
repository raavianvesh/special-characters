"""Multi-database connection pool manager for adaptive threading.

Manages connection pools for multiple databases, with per-database schema thread spawning.
Enables database-aware validation where different databases have separate thread pools.

Architecture:
    Process
    ├── DatabasePoolManager
    │   ├── Database 1 (prod_db)
    │   │   └── Connection Pool (max_db_connections)
    │   │       └── Schema Threads (max_schema_threads per db)
    │   │           └── Table Workers (max_table_workers per schema)
    │   │
    │   ├── Database 2 (dev_db)
    │   │   └── Connection Pool (max_db_connections)
    │   │       └── Schema Threads (max_schema_threads per db)
    │   │           └── Table Workers (max_table_workers per schema)
    │   │
    │   └── Default Database
    │       └── Connection Pool (max_db_connections)
    │           └── Schema Threads (max_schema_threads per db)
    │               └── Table Workers (max_table_workers per schema)

Features:
    - Per-database connection pooling with separate semaphores
    - Database-aware schema thread assignment
    - Configuration reload support (hot-reload compatible)
    - Graceful connection cleanup on shutdown
"""

import logging
import threading
import time
from contextlib import contextmanager
from threading import Lock, Semaphore
from typing import Any, Dict, Optional

from validator.idle_resource_manager import get_idle_resource_manager
from validator.oracle_connection import OracleConnection


class DatabasePool:
    """Connection pool for a single database.
    
    Attributes:
        db_alias: Unique identifier for the database (e.g., 'prod_db', 'default_database')
        db_config: Database configuration dict (host, port, sid, username, password, timeout)
        max_connections: Maximum concurrent connections for this database
        connection_semaphore: Semaphore limiting concurrent connections
        max_schema_threads: Maximum concurrent schema threads for this database
        max_table_workers: Maximum concurrent table workers per schema
        _thread_activity_times: Dict tracking semaphore acquisition timestamps per thread
    """
    
    def __init__(
        self,
        db_alias: str,
        db_config: Dict[str, Any],
        max_connections: int,
        max_schema_threads: int,
        max_table_workers: int,
        idle_connection_timeout: int = 45,
        idle_semaphore_timeout: int = 60,
    ):
        """Initialize a database pool.
        
        Args:
            db_alias: Unique database identifier (e.g., 'prod_db')
            db_config: Database configuration with connection parameters
            max_connections: Max concurrent connections for this database
            max_schema_threads: Max concurrent schema threads
            max_table_workers: Max concurrent table workers per schema
            idle_connection_timeout: Timeout for idle connections (seconds, 0=disabled)
            idle_semaphore_timeout: Timeout for idle semaphore holders (seconds, 0=disabled)
        """
        self.db_alias = db_alias
        self.db_config = db_config
        self.max_connections = max_connections
        self.connection_semaphore = Semaphore(max_connections)
        self.max_schema_threads = max_schema_threads
        self.max_table_workers = max_table_workers
        
        # Idle resource management
        self.idle_manager = get_idle_resource_manager(
            idle_connection_timeout=idle_connection_timeout,
            idle_semaphore_timeout=idle_semaphore_timeout,
        )
        
        # Track thread activity for idle semaphore detection
        self._thread_activity_times: Dict[int, float] = {}
        self._activity_lock = Lock()
        
        self.logger = logging.getLogger(__name__)
    
    @contextmanager
    def acquire_connection(self, schema: str):
        """Context manager for acquiring a connection from the pool.
        
        Usage:
            with db_pool.acquire_connection(schema) as conn:
                tables = conn.get_tables()
        
        Args:
            schema: Schema name to connect to
        
        Yields:
            OracleConnection instance
        
        Note:
            Semaphore slot is held until the with block exits, ensuring proper cleanup
            even if the connection creation fails or the with block raises an exception.
            Idle connections are checked and cleaned before acquiring new slots.
        """
        current_thread_id = threading.get_ident()
        
        # Record acquisition time for idle semaphore detection
        with self._activity_lock:
            self._thread_activity_times[current_thread_id] = time.time()
        
        # Acquire semaphore slot
        acquired = self.connection_semaphore.acquire(blocking=True)
        if not acquired:
            raise RuntimeError(f"Failed to acquire connection slot for database {self.db_alias}")
        
        try:
            # Create connection with this database's config
            conn = OracleConnection(self.db_config, schema=schema)
            try:
                # Check for idle connections and clean if needed (optional reuse check)
                self.idle_manager.check_and_cleanup_idle_connection(
                    conn, 
                    thread_id=current_thread_id,
                    db_alias=self.db_alias,
                )
                yield conn
            finally:
                # Close connection
                conn.close()
        finally:
            # Always release semaphore slot after connection is closed
            self.connection_semaphore.release()
            
            # Update activity time on release
            with self._activity_lock:
                if current_thread_id in self._thread_activity_times:
                    del self._thread_activity_times[current_thread_id]
    
    def cleanup_idle_resources(self) -> None:
        """Clean up idle semaphore holders that haven't made progress.
        
        Checks all threads holding semaphore slots and reports those that
        are idle beyond the configured timeout. This is useful for detecting
        stalled threads without forcefully terminating them.
        """
        with self._activity_lock:
            idle_threads = []
            for thread_id, acquisition_time in list(self._thread_activity_times.items()):
                if self.idle_manager.check_idle_semaphore_holder(
                    thread_id,
                    acquisition_time,
                    db_alias=self.db_alias,
                ):
                    idle_threads.append((thread_id, acquisition_time))
            
            if idle_threads:
                idle_count = len(idle_threads)
                self.idle_manager.metrics.increment_semaphores_freed(idle_count)
                self.logger.warning(
                    "Detected %d idle semaphore holder(s) in database pool '%s'",
                    idle_count,
                    self.db_alias,
                )
    
    def get_idle_metrics(self) -> Dict[str, int]:
        """Get idle cleanup metrics for this pool.
        
        Returns:
            Dictionary with idle cleanup counters
        """
        return self.idle_manager.get_metrics()


class DatabasePoolManager:
    """Manages connection pools for multiple databases.
    
    Provides database-aware connection pooling and thread management.
    Handles both single-database and multi-database configurations.
    
    Attributes:
        config: Full configuration dictionary
        pools: Dict[db_alias] -> DatabasePool
        max_schema_threads: Default max schema threads per database
        max_table_workers: Default max table workers per schema
    """
    
    def __init__(self, config: Dict[str, Any], max_schema_threads: int, max_table_workers: int):
        """Initialize the database pool manager.
        
        Args:
            config: Configuration dictionary with database section
            max_schema_threads: Default max schema threads per database
            max_table_workers: Default max table workers per schema
        """
        self.config = config
        self.max_schema_threads = max_schema_threads
        self.max_table_workers = max_table_workers
        self.pools: Dict[str, DatabasePool] = {}
        self.logger = logging.getLogger(__name__)
        
        # Extract idle timeout configuration from performance config
        perf_tuning_config = config.get("performance_tuning", {})
        self.idle_connection_timeout = perf_tuning_config.get("idle_connection_timeout_seconds", 45)
        self.idle_semaphore_timeout = perf_tuning_config.get("idle_semaphore_timeout_seconds", 60)
        
        # Initialize pools from configuration
        self._initialize_pools()
    
    def _initialize_pools(self) -> None:
        """Initialize database pools from configuration.
        
        Handles both multi-database (databases section) and single-database (legacy) formats.
        """
        database_config = self.config.get("database", {})
        
        # Check if using multi-database format
        if "databases" in database_config and database_config["databases"]:
            # Multi-database configuration
            databases = database_config["databases"]
            for db_alias, db_cfg in databases.items():
                self._create_pool(db_alias, db_cfg)
            self.logger.info(
                "Initialized %d database pool(s) for multi-database mode: %s",
                len(self.pools),
                list(self.pools.keys()),
            )
        else:
            # Single-database configuration (legacy format)
            # Extract single database config and create pool under 'default_database'
            default_config = {
                k: v for k, v in database_config.items()
                if k not in ["databases", "schemas", "schema"]
            }
            self._create_pool("default_database", default_config)
            self.logger.info("Initialized single database pool (default_database)")
    
    def _create_pool(self, db_alias: str, db_config: Dict[str, Any]) -> None:
        """Create a connection pool for a database.
        
        Args:
            db_alias: Unique database identifier
            db_config: Database configuration dict
        """
        # Calculate max connections for this database
        # Default: max_schema_threads + 1 (reserve one for metadata queries)
        max_connections = max(self.max_schema_threads + 1, 2)
        
        pool = DatabasePool(
            db_alias=db_alias,
            db_config=db_config,
            max_connections=max_connections,
            max_schema_threads=self.max_schema_threads,
            max_table_workers=self.max_table_workers,
            idle_connection_timeout=self.idle_connection_timeout,
            idle_semaphore_timeout=self.idle_semaphore_timeout,
        )
        
        self.pools[db_alias] = pool
        self.logger.debug(
            "Created pool for database '%s': max_connections=%d, max_schema_threads=%d, max_table_workers=%d, idle_conn_timeout=%ds, idle_sem_timeout=%ds",
            db_alias,
            max_connections,
            self.max_schema_threads,
            self.max_table_workers,
            self.idle_connection_timeout,
            self.idle_semaphore_timeout,
        )
    
    def get_pool(self, db_alias: str) -> Optional[DatabasePool]:
        """Get the pool for a database alias.
        
        Args:
            db_alias: Database identifier
        
        Returns:
            DatabasePool if found, None otherwise
        """
        return self.pools.get(db_alias)
    
    def get_pool_for_schema(self, schema: str) -> DatabasePool:
        """Get the appropriate pool for a schema.
        
        Looks up which database the schema belongs to based on filtering config.
        Falls back to default_database if schema has no database mapping.
        
        Args:
            schema: Schema name
        
        Returns:
            DatabasePool for the schema's database
        
        Raises:
            ValueError: If schema's database pool not found
        """
        filtering = self.config.get("filtering", {})
        schema_config = filtering.get(schema)
        
        if not schema_config:
            # Schema not in filtering - use default database
            db_alias = "default_database"
        else:
            # Check if schema has explicit database mapping
            db_alias = schema_config.get("database")
            
            # If no explicit mapping, use default_database
            if not db_alias:
                db_alias = "default_database"
        
        pool = self.get_pool(db_alias)
        if not pool:
            available = list(self.pools.keys())
            raise ValueError(
                f"No database pool found for schema '{schema}' (database: '{db_alias}'). "
                f"Available databases: {available}"
            )
        
        return pool
    
    def get_all_pools(self) -> Dict[str, DatabasePool]:
        """Get all database pools.
        
        Returns:
            Dict mapping db_alias to DatabasePool
        """
        return self.pools.copy()
    
    def get_schemas_for_database(self, db_alias: str) -> list:
        """Get all schemas configured for a database.
        
        Args:
            db_alias: Database identifier
        
        Returns:
            List of schema names belonging to this database
        """
        filtering = self.config.get("filtering", {})
        schemas = []
        
        for schema_name, schema_config in filtering.items():
            # Skip non-dict entries (e.g., flat include_tables/exclude_tables)
            if not isinstance(schema_config, dict):
                continue
            
            schema_db = schema_config.get("database", "default_database")
            if schema_db == db_alias:
                schemas.append(schema_name)
        
        # Also include schemas without explicit database mapping when checking default_database
        if db_alias == "default_database":
            for schema_name, schema_config in filtering.items():
                if not isinstance(schema_config, dict):
                    continue
                if "database" not in schema_config and schema_name not in schemas:
                    schemas.append(schema_name)
        
        return schemas
    
    def update_config(self, new_config: Dict[str, Any]) -> None:
        """Update configuration and reinitialize pools if database config changed.
        
        This is called when config is hot-reloaded. If database configuration changed,
        reinitialize pools. Otherwise, no action needed.
        
        Args:
            new_config: New configuration dictionary
        """
        old_databases = set(self.pools.keys())
        
        # Update config reference
        self.config = new_config
        
        # Reinitialize pools (clears old ones and creates new ones)
        self.pools.clear()
        self._initialize_pools()
        
        new_databases = set(self.pools.keys())
        
        # Log changes
        added = new_databases - old_databases
        removed = old_databases - new_databases
        
        if added or removed:
            self.logger.info(
                "Database configuration changed. Added: %s, Removed: %s",
                list(added) if added else "none",
                list(removed) if removed else "none",
            )
            if removed:
                self.logger.warning(
                    "Removed database pool(s): %s. Any in-flight connections will complete normally.",
                    list(removed),
                )
