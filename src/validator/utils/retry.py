"""
Retry Utilities Module.

ACTIVE: Retry logic is applied to transient database failures.

Current Usage:
    - Database connection establishment: retries on transient failures
    - Query execution (get_tables, query_batched): retries on transient failures
    - Authentication errors are NOT retried to prevent account lockout
    
Implementation:
    - Exponential backoff with jitter to prevent thundering herd
    - Distinguishes between authentication errors (fail-fast) and transient errors (retry)
    - Configurable via retry_policy in db_config.yaml

Provides retry logic with exponential backoff for handling transient
failures in database connections and file operations.

Features:
    - Configurable max attempts and delays
    - Exponential backoff with optional jitter
    - Specific exception filtering
    - Logging of retry attempts
    - Configuration-driven defaults from retry_policy config

Usage:
    from validator.utils.retry import retry_with_backoff, get_retry_config
    
    # Basic usage with defaults
    result = retry_with_backoff(
        lambda: database.query(sql),
        max_attempts=3,
        exceptions=(oracledb.Error,)
    )
    
    # Using configuration from config dict/object
    retry_config = get_retry_config(app_config)
    result = retry_with_backoff(
        lambda: database.query(sql),
        base_delay=retry_config["base_delay"],
        max_delay=retry_config["max_delay"],
        max_attempts=3,
        exceptions=(oracledb.Error,)
    )
"""

import logging
import random
import time
from typing import Any, Callable, Dict, Optional, Tuple, Type, TypeVar, Union

logger = logging.getLogger(__name__)

T = TypeVar("T")


def retry_with_backoff(
    func: Callable[[], T],
    max_attempts: int = 3,
    base_delay: float = 1.0,
    max_delay: float = 30.0,
    exceptions: Tuple[Type[Exception], ...] = (Exception,),
    jitter: bool = True,
) -> T:
    """Execute function with retry and exponential backoff.
    
    Retries the given function on failure with exponentially increasing
    delays between attempts. Useful for handling transient failures in
    network operations, database connections, and file I/O.
    
    Args:
        func: Zero-argument callable to execute. Use lambda or functools.partial
            to wrap functions with arguments.
        max_attempts: Maximum number of attempts (default 3). Must be >= 1.
        base_delay: Initial delay in seconds between retries (default 1.0).
        max_delay: Maximum delay cap in seconds (default 30.0).
        exceptions: Tuple of exception types to catch and retry on.
            Other exceptions will propagate immediately.
        jitter: If True, add random jitter (0-25%) to delay to prevent
            thundering herd problem (default True).
    
    Returns:
        The return value of func() on success.
    
    Raises:
        The last exception raised by func() if all attempts fail.
        ValueError: If max_attempts < 1.
    
    Examples:
        >>> # Simple retry
        >>> result = retry_with_backoff(lambda: unstable_api_call())
        
        >>> # With specific exceptions and custom settings
        >>> import oracledb
        >>> result = retry_with_backoff(
        ...     lambda: connection.execute(sql),
        ...     max_attempts=5,
        ...     base_delay=2.0,
        ...     exceptions=(oracledb.Error, ConnectionError),
        ... )
    """
    if max_attempts < 1:
        raise ValueError(f"max_attempts must be >= 1, got {max_attempts}")
    
    last_exception: Optional[Exception] = None
    
    for attempt in range(max_attempts):
        try:
            return func()
        except exceptions as e:
            last_exception = e
            
            # Don't sleep after the last attempt
            if attempt < max_attempts - 1:
                # Calculate delay with exponential backoff
                delay = min(base_delay * (2 ** attempt), max_delay)
                
                # Add jitter to prevent thundering herd
                if jitter:
                    delay = delay * (1 + random.uniform(0, 0.25))
                
                logger.warning(
                    "Attempt %d/%d failed: %s. Retrying in %.1fs...",
                    attempt + 1,
                    max_attempts,
                    str(e),
                    delay,
                )
                time.sleep(delay)
            else:
                logger.error(
                    "All %d attempts failed. Last error: %s",
                    max_attempts,
                    str(e),
                )
    
    # Re-raise the last exception
    raise last_exception


class RetryableOperation:
    """Context manager for retryable operations with cleanup.
    
    Provides a cleaner interface for operations that need both retry
    logic and cleanup on failure.
    
    Args:
        max_attempts: Maximum number of attempts.
        base_delay: Initial delay between retries.
        max_delay: Maximum delay cap.
        exceptions: Exception types to retry on.
        cleanup: Optional cleanup function to call on failure.
    
    Example:
        >>> with RetryableOperation(max_attempts=3) as op:
        ...     result = op.execute(lambda: risky_operation())
    """
    
    def __init__(
        self,
        max_attempts: int = 3,
        base_delay: float = 1.0,
        max_delay: float = 30.0,
        exceptions: Tuple[Type[Exception], ...] = (Exception,),
        cleanup: Optional[Callable[[], None]] = None,
    ) -> None:
        """Initialize retryable operation context."""
        self.max_attempts = max_attempts
        self.base_delay = base_delay
        self.max_delay = max_delay
        self.exceptions = exceptions
        self.cleanup = cleanup
        self._success = False
    
    def __enter__(self) -> "RetryableOperation":
        """Enter context manager."""
        return self
    
    def __exit__(self, exc_type, exc_val, exc_tb) -> bool:
        """Exit context manager, running cleanup if operation failed."""
        if not self._success and self.cleanup:
            try:
                self.cleanup()
            except Exception as e:
                logger.warning("Cleanup failed: %s", e)
        return False  # Don't suppress exceptions
    
    def execute(self, func: Callable[[], T]) -> T:
        """Execute function with retry logic.
        
        Args:
            func: Function to execute.
        
        Returns:
            Return value of func on success.
        
        Raises:
            Last exception if all retries fail.
        """
        result = retry_with_backoff(
            func,
            max_attempts=self.max_attempts,
            base_delay=self.base_delay,
            max_delay=self.max_delay,
            exceptions=self.exceptions,
        )
        self._success = True
        return result

def get_retry_config(config: Union[Dict[str, Any], Any]) -> Dict[str, float]:
    """Extract retry configuration from app config.
    
    Supports both dict format (backwards compatibility) and Pydantic model format.
    
    Args:
        config: Application configuration (dict or Pydantic AppConfig model).
    
    Returns:
        Dictionary with keys: base_delay, max_delay, jitter_factor
    """
    # Handle dict format (backwards compatibility)
    if isinstance(config, dict):
        retry_policy = config.get("retry_policy", {})
        if isinstance(retry_policy, dict):
            return {
                "base_delay": retry_policy.get("base_delay", 1.0),
                "max_delay": retry_policy.get("max_delay", 30.0),
                "jitter_factor": retry_policy.get("jitter_factor", 0.25),
            }
    
    # Handle Pydantic model format
    if hasattr(config, "retry_policy"):
        retry_policy = config.retry_policy
        if hasattr(retry_policy, "base_delay"):
            return {
                "base_delay": retry_policy.base_delay,
                "max_delay": retry_policy.max_delay,
                "jitter_factor": retry_policy.jitter_factor,
            }
    
    # Fallback to defaults
    return {
        "base_delay": 1.0,
        "max_delay": 30.0,
        "jitter_factor": 0.25,
    }