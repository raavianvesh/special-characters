"""Idle resource detection and cleanup manager.

Passively tracks idle database connections and semaphore holders,
detecting and cleaning up resources that exceed configured timeout thresholds.

Design:
    - On-demand cleanup: Check for idle resources when acquiring new ones
    - Thread-safe: Uses locks to protect shared state
    - Metrics tracking: Counters for idle connections/semaphores cleaned
    - Graceful cleanup: Closes connections and releases semaphores without force-killing threads
    
Key Concepts:
    - Idle connection: No queries executed for timeout_seconds
    - Idle semaphore holder: Thread that acquired semaphore but finished without proper cleanup
    - Passive detection: Cleanup triggered on acquire_connection() calls, not background threads
"""

import logging
import time
from threading import Lock
from typing import Dict, Optional, Tuple

from validator.oracle_connection import OracleConnection


class IdleResourceMetrics:
    """Tracks metrics for idle resource cleanup."""
    
    def __init__(self):
        """Initialize metrics counters."""
        self.idle_connections_cleaned = 0
        self.idle_semaphores_freed = 0
        self.cleanup_errors = 0
        self._lock = Lock()
    
    def increment_connections_cleaned(self, count: int = 1) -> None:
        """Increment idle connections cleaned counter."""
        with self._lock:
            self.idle_connections_cleaned += count
    
    def increment_semaphores_freed(self, count: int = 1) -> None:
        """Increment idle semaphores freed counter."""
        with self._lock:
            self.idle_semaphores_freed += count
    
    def increment_cleanup_errors(self, count: int = 1) -> None:
        """Increment cleanup errors counter."""
        with self._lock:
            self.cleanup_errors += count
    
    def get_metrics(self) -> Dict[str, int]:
        """Get current metrics snapshot."""
        with self._lock:
            return {
                'idle_connections_cleaned': self.idle_connections_cleaned,
                'idle_semaphores_freed': self.idle_semaphores_freed,
                'cleanup_errors': self.cleanup_errors,
            }


class IdleResourceManager:
    """Manages detection and cleanup of idle database resources.
    
    Passively checks for idle resources on-demand (during acquire operations
    or periodic coordinator checks). Never spawns background threads.
    
    Attributes:
        idle_connection_timeout: Timeout for idle connections (seconds, 0=disabled)
        idle_semaphore_timeout: Timeout for idle semaphore holders (seconds, 0=disabled)
        metrics: Counters for idle cleanup events
    """
    
    def __init__(
        self,
        idle_connection_timeout: int = 45,
        idle_semaphore_timeout: int = 60,
    ):
        """Initialize idle resource manager.
        
        Args:
            idle_connection_timeout: Max idle time for connections in seconds (0=disabled)
            idle_semaphore_timeout: Max idle time for semaphore holders in seconds (0=disabled)
        """
        self.idle_connection_timeout = max(0, idle_connection_timeout)
        self.idle_semaphore_timeout = max(0, idle_semaphore_timeout)
        self.metrics = IdleResourceMetrics()
        self.logger = logging.getLogger(__name__)
        
        self.logger.debug(
            "IdleResourceManager initialized (conn_timeout=%ds, sem_timeout=%ds)",
            self.idle_connection_timeout,
            self.idle_semaphore_timeout,
        )
    
    def check_and_cleanup_idle_connection(
        self,
        connection: Optional[OracleConnection],
        thread_id: Optional[int] = None,
        db_alias: str = "default_database",
    ) -> bool:
        """Check if connection is idle and cleanup if so.
        
        Args:
            connection: OracleConnection instance to check
            thread_id: Thread ID holding the connection (for logging)
            db_alias: Database alias (for logging)
        
        Returns:
            True if connection was idle and cleaned up, False if kept open
        """
        if not connection or self.idle_connection_timeout <= 0:
            return False
        
        try:
            if not connection.is_idle(self.idle_connection_timeout):
                return False
            
            # Connection is idle - close it
            idle_duration = connection.get_idle_duration()
            connection.close()
            
            self.metrics.increment_connections_cleaned()
            self.logger.info(
                "Idle connection closed: thread_id=%s, idle_for=%.1fs, db_alias=%s",
                thread_id or "unknown",
                idle_duration,
                db_alias,
            )
            return True
        
        except Exception as e:
            self.metrics.increment_cleanup_errors()
            self.logger.warning(
                "Error during idle connection cleanup (thread_id=%s, db_alias=%s): %s",
                thread_id or "unknown",
                db_alias,
                e,
            )
            return False
    
    def check_idle_semaphore_holder(
        self,
        thread_id: int,
        acquisition_time: float,
        db_alias: str = "default_database",
    ) -> bool:
        """Check if semaphore holder is idle and should be freed.
        
        This is useful for detecting orphaned semaphore acquisitions where
        a thread acquired the semaphore but hasn't made progress.
        
        Args:
            thread_id: Thread ID that holds the semaphore
            acquisition_time: Unix timestamp when semaphore was acquired
            db_alias: Database alias (for logging)
        
        Returns:
            True if holder is idle (should be freed), False otherwise
        """
        if self.idle_semaphore_timeout <= 0:
            return False
        
        idle_duration = time.time() - acquisition_time
        if idle_duration >= self.idle_semaphore_timeout:
            self.logger.warning(
                "Idle semaphore holder detected: thread_id=%s, idle_for=%.1fs, db_alias=%s",
                thread_id,
                idle_duration,
                db_alias,
            )
            return True
        
        return False
    
    def get_metrics(self) -> Dict[str, int]:
        """Get current idle cleanup metrics.
        
        Returns:
            Dictionary with counters for idle connections cleaned,
            semaphores freed, and cleanup errors
        """
        return self.metrics.get_metrics()
    
    def reset_metrics(self) -> None:
        """Reset all idle cleanup metrics to zero."""
        with self.metrics._lock:
            self.metrics.idle_connections_cleaned = 0
            self.metrics.idle_semaphores_freed = 0
            self.metrics.cleanup_errors = 0
        self.logger.debug("Idle resource manager metrics reset")


# Global instance for idle resource management
_idle_resource_manager: Optional[IdleResourceManager] = None
_manager_lock = Lock()


def get_idle_resource_manager(
    idle_connection_timeout: int = 45,
    idle_semaphore_timeout: int = 60,
) -> IdleResourceManager:
    """Get or create the global idle resource manager singleton.
    
    Args:
        idle_connection_timeout: Idle timeout for connections (seconds)
        idle_semaphore_timeout: Idle timeout for semaphores (seconds)
    
    Returns:
        IdleResourceManager singleton
    """
    global _idle_resource_manager
    
    with _manager_lock:
        if _idle_resource_manager is None:
            _idle_resource_manager = IdleResourceManager(
                idle_connection_timeout=idle_connection_timeout,
                idle_semaphore_timeout=idle_semaphore_timeout,
            )
        return _idle_resource_manager


def reset_idle_resource_manager() -> None:
    """Reset the global idle resource manager.
    
    Used during testing and shutdown.
    """
    global _idle_resource_manager
    
    with _manager_lock:
        _idle_resource_manager = None
