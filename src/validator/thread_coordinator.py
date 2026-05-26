"""Thread coordination for schema processors with config change awareness.

Manages schema thread lifecycle and enables graceful pause/resume when configuration changes.
Coordinates with pub/sub system to detect database/scheduling config changes.

Design:
    - SchemaThreadCoordinator: Manages per-schema thread state
    - Threading Model: One coordinator per (database, schema) pair
    - Event Notification: Listens to pub/sub events for config changes
    - Graceful Pause/Resume: Allows schema threads to pause at safe points
    - Idle Cleanup: Detects and reports idle resources during pause points
"""

import logging
from threading import Event, Lock
from typing import Any, Dict, Optional


class SchemaThreadCoordinator:
    """Coordinates state for a single schema thread processing.
    
    Manages pause/resume states and detects when schema configuration changes.
    Used by schema threads to check if they should pause between table processing.
    
    Thread Safety:
        - All state changes protected by lock
        - Events used for efficient sleep/wakeup
        - Safe to call from multiple threads
    
    Attributes:
        db_alias: Database alias this schema belongs to
        schema: Schema name
        should_pause: Event that's set if thread should pause
        should_shutdown: Event that's set if thread should shutdown
        is_paused: Event that's set when thread is actually paused
        pool: Optional database pool for idle resource cleanup
    """
    
    def __init__(self, db_alias: str, schema: str):
        """Initialize schema thread coordinator.
        
        Args:
            db_alias: Database identifier (e.g., 'prod_db')
            schema: Schema name (e.g., 'VBMSUI')
        """
        self.db_alias = db_alias
        self.schema = schema
        self.should_pause = Event()
        self.should_shutdown = Event()
        self.is_paused = Event()
        self._lock = Lock()
        self.pool = None  # Optional pool reference for idle cleanup
        self.logger = logging.getLogger(f"{__name__}.{db_alias}.{schema}")
    
    def request_pause(self) -> None:
        """Request that the schema thread pause at the next safe point.
        
        Called by config change handler when database/scheduling config changes.
        Thread will pause and wait for resume signal.
        """
        with self._lock:
            if not self.should_pause.is_set():
                self.should_pause.set()
                self.logger.debug("Pause requested")
    
    def request_resume(self) -> None:
        """Signal paused thread to resume processing.
        
        Called after configuration has been updated.
        """
        with self._lock:
            if self.should_pause.is_set():
                self.should_pause.clear()
                self.is_paused.clear()
                self.logger.debug("Resume requested")
    
    def request_shutdown(self) -> None:
        """Request immediate shutdown of schema thread.
        
        Called during application shutdown.
        """
        with self._lock:
            if not self.should_shutdown.is_set():
                self.should_shutdown.set()
                self.should_pause.clear()  # Clear pause so thread wakes up
                self.logger.debug("Shutdown requested")
    
    def should_abort_processing(self) -> bool:
        """Check if thread should abort (shutdown requested).
        
        Returns:
            True if shutdown has been requested
        """
        return self.should_shutdown.is_set()
    
    def check_pause_and_wait(self) -> None:
        """Check if pause is requested and wait if so.
        
        Call this method at safe points during table processing (between tables).
        If pause has been requested, blocks until resume is requested.
        Also checks for idle resources if pool is available (before pausing).
        
        Safe points:
            - Between tables (not during row scanning)
            - Between batches of rows
            - During schema enumeration
        
        NOT safe during:
            - Active row processing
            - During transaction
            - While holding database locks
        """
        # Check for idle resources at safe point (before pausing)
        if self.pool:
            try:
                self.pool.cleanup_idle_resources()
            except Exception as e:
                self.logger.debug("Error during idle cleanup check: %s", e)
        
        if not self.should_pause.is_set():
            return
        
        # Pause requested - signal that we're paused and wait for resume
        with self._lock:
            if self.should_pause.is_set():
                self.is_paused.set()
                self.logger.info("Thread paused at safe point")
        
        # Wait for either resume or shutdown signal
        # Timeout allows periodic checks for shutdown
        while self.should_pause.is_set() and not self.should_shutdown.is_set():
            self.should_pause.wait(timeout=1.0)
        
        # Clear paused flag when resuming
        with self._lock:
            self.is_paused.clear()
            self.logger.info("Thread resumed")


class ThreadCoordinationManager:
    """Manages SchemaThreadCoordinator instances for all active schema threads.
    
    Central registry for schema thread coordinators.
    Enables coordinated pause/resume across multiple database/schema combinations.
    
    Attributes:
        coordinators: Dict[(db_alias, schema)] -> SchemaThreadCoordinator
    """
    
    def __init__(self):
        """Initialize the coordination manager."""
        self.coordinators: Dict[tuple, SchemaThreadCoordinator] = {}
        self._lock = Lock()
        self.logger = logging.getLogger(__name__)
    
    def get_coordinator(self, db_alias: str, schema: str) -> SchemaThreadCoordinator:
        """Get or create a coordinator for a schema thread.
        
        Args:
            db_alias: Database identifier
            schema: Schema name
        
        Returns:
            SchemaThreadCoordinator for this (database, schema) pair
        """
        key = (db_alias, schema)
        
        with self._lock:
            if key not in self.coordinators:
                self.coordinators[key] = SchemaThreadCoordinator(db_alias, schema)
            return self.coordinators[key]
    
    def pause_all(self) -> None:
        """Request all active schema threads to pause.
        
        Used when configuration changes require all threads to pause.
        """
        with self._lock:
            for coordinator in self.coordinators.values():
                coordinator.request_pause()
        
        self.logger.info("Pause requested for %d schema thread(s)", len(self.coordinators))
    
    def resume_all(self) -> None:
        """Request all paused schema threads to resume.
        
        Called after configuration has been updated.
        """
        with self._lock:
            for coordinator in self.coordinators.values():
                coordinator.request_resume()
        
        self.logger.info("Resume requested for %d schema thread(s)", len(self.coordinators))
    
    def shutdown_all(self) -> None:
        """Request shutdown of all active schema threads.
        
        Called during application shutdown.
        """
        with self._lock:
            for coordinator in self.coordinators.values():
                coordinator.request_shutdown()
        
        self.logger.info("Shutdown requested for %d schema thread(s)", len(self.coordinators))
    
    def wait_all_paused(self, timeout: float = 30.0) -> bool:
        """Wait for all schema threads to reach pause point.
        
        Used after requesting pause to ensure all threads have paused.
        
        Args:
            timeout: Maximum time to wait in seconds
        
        Returns:
            True if all threads paused, False if timeout exceeded
        """
        import time
        start = time.time()
        
        while time.time() - start < timeout:
            with self._lock:
                if all(c.is_paused.is_set() for c in self.coordinators.values()):
                    return True
            
            time.sleep(0.1)
        
        self.logger.warning("Timeout waiting for all threads to pause")
        return False
    
    def cleanup(self) -> None:
        """Clean up completed coordinators.
        
        Removes coordinators for threads that have finished.
        """
        with self._lock:
            active = {k: v for k, v in self.coordinators.items() if not v.should_shutdown.is_set()}
            removed = len(self.coordinators) - len(active)
            self.coordinators = active
        
        if removed > 0:
            self.logger.debug("Cleaned up %d finished coordinator(s)", removed)


# Global instance for thread coordination
_thread_coordinator_manager: Optional[ThreadCoordinationManager] = None


def get_thread_coordinator_manager() -> ThreadCoordinationManager:
    """Get or create the global thread coordination manager.
    
    Returns:
        ThreadCoordinationManager singleton
    """
    global _thread_coordinator_manager
    if _thread_coordinator_manager is None:
        _thread_coordinator_manager = ThreadCoordinationManager()
    return _thread_coordinator_manager


def reset_thread_coordinator_manager() -> None:
    """Reset the global thread coordination manager.
    
    Used during testing and shutdown.
    """
    global _thread_coordinator_manager
    _thread_coordinator_manager = None
