"""Centralized error handling with graceful degradation.

Provides consistent error handling patterns across the application with:
- Retry logic with exponential backoff
- User-friendly error messages
- Graceful degradation for non-critical failures
- Detailed logging for debugging
"""

import logging
import sys
import time
from pathlib import Path
from typing import Any, Callable, Optional, Type, TypeVar

logger = logging.getLogger(__name__)
T = TypeVar('T')


class ErrorHandler:
    """Centralized error handling with retry logic and user feedback."""
    
    @staticmethod
    def handle_configuration_error(
        error: Exception,
        section: str,
        default_value: Any = None,
        show_user_message: bool = True
    ) -> Any:
        """Handle configuration validation errors gracefully.
        
        Args:
            error: The exception that occurred
            section: Configuration section name
            default_value: Default value to use if loading fails
            show_user_message: Whether to show message to user (not just log)
        
        Returns:
            Default value on error, or raises exception if no default
        
        Example:
            >>> try:
            ...     config = load_config()
            ... except ValidationError as e:
            ...     config = ErrorHandler.handle_configuration_error(
            ...         e, "scheduling", default_value={}, show_user_message=True
            ...     )
        """
        error_msg = f"Configuration error in '{section}': {str(error)}"
        # Log full exception with traceback for debugging
        logger.error(error_msg, exc_info=True)
        
        if show_user_message:
            # Show user-friendly message without traceback
            print("\n" + "="*80)
            print("[CONFIGURATION ERROR]")
            print("="*80)
            print(f"\n{error_msg}")
            print("\n[SOLUTION]")
            print("Please fix the configuration issue above and restart the application.")
            print("="*80 + "\n")
            
            if default_value is not None:
                print(f"[INFO] Using default values for '{section}' section\n")
            else:
                print(f"[ERROR] No default value available - application cannot continue\n")
        
        if default_value is not None:
            return default_value
        raise
    
    @staticmethod
    def handle_database_error(
        error: Exception,
        operation: str,
        retry_count: int = 0,
        max_retries: int = 3,
        show_user_message: bool = True
    ) -> bool:
        """Handle database operation errors with retry information.
        
        Args:
            error: The database exception
            operation: Description of operation (e.g., "connection", "query")
            retry_count: Current attempt number
            max_retries: Maximum retry attempts
            show_user_message: Whether to show message to user
        
        Returns:
            True if retry should continue, False otherwise
        
        Example:
            >>> for attempt in range(3):
            ...     try:
            ...         db.connect()
            ...         break
            ...     except Exception as e:
            ...         should_retry = ErrorHandler.handle_database_error(
            ...             e, "database connection", attempt, 3
            ...         )
            ...         if not should_retry:
            ...             raise
        """
        should_retry = retry_count < max_retries - 1
        error_msg = f"Database {operation} failed (attempt {retry_count + 1}/{max_retries}): {str(error)}"
        
        if should_retry:
            logger.warning(error_msg)
            if show_user_message:
                print(f"[WARNING] {error_msg} - Retrying...")
        else:
            logger.error(error_msg, exc_info=True)
            if show_user_message:
                print(f"[ERROR] {error_msg} - Max retries exceeded")
        
        return should_retry
    
    @staticmethod
    def handle_file_operation_error(
        error: Exception,
        file_path: Path,
        operation: str,
        show_user_message: bool = True
    ) -> None:
        """Handle file operation errors with helpful context.
        
        Args:
            error: The exception that occurred
            file_path: The file path involved
            operation: Operation that failed (e.g., "read", "write", "create")
            show_user_message: Whether to show message to user
        
        Example:
            >>> try:
            ...     output_dir.mkdir(parents=True)
            ... except Exception as e:
            ...     ErrorHandler.handle_file_operation_error(
            ...         e, output_dir, "create output directory"
            ...     )
        """
        error_msg = f"File operation failed: cannot {operation} '{file_path}'"
        logger.error(error_msg + f" - {str(error)}", exc_info=True)
        
        if show_user_message:
            print(f"\n[ERROR] {error_msg}")
            
            # Provide helpful context based on error type
            if isinstance(error, PermissionError):
                print(f"[INFO] Check file/directory permissions for: {file_path}")
            elif isinstance(error, FileNotFoundError):
                print(f"[INFO] Path does not exist: {file_path}")
                if operation == "read":
                    print(f"[INFO] Ensure the file exists and is readable")
            elif isinstance(error, OSError):
                print(f"[INFO] Operating system error - disk space or lock issues?")


class RetryableOperation:
    """Decorator for retryable operations with user feedback.
    
    Example:
        >>> @RetryableOperation(
        ...     max_attempts=3,
        ...     operation_name="validate schema",
        ...     show_user_message=True
        ... )
        ... def validate_schema(schema_name):
        ...     # Operation code here
        ...     pass
    """
    
    def __init__(
        self,
        max_attempts: int = 3,
        operation_name: str = "operation",
        base_delay: float = 1.0,
        show_user_message: bool = True,
        exception_types: tuple = (Exception,)
    ):
        """Initialize retry configuration.
        
        Args:
            max_attempts: Number of retry attempts
            operation_name: Human-readable operation name for messages
            base_delay: Initial delay between retries in seconds
            show_user_message: Whether to show messages to user
            exception_types: Exception types to catch and retry on
        """
        self.max_attempts = max_attempts
        self.operation_name = operation_name
        self.base_delay = base_delay
        self.show_user_message = show_user_message
        self.exception_types = exception_types
    
    def __call__(self, func: Callable[..., T]) -> Callable[..., T]:
        """Make this callable as a decorator."""
        def wrapper(*args, **kwargs) -> T:
            last_exception: Optional[Exception] = None
            
            for attempt in range(self.max_attempts):
                try:
                    return func(*args, **kwargs)
                except self.exception_types as e:
                    last_exception = e
                    
                    if attempt < self.max_attempts - 1:
                        delay = min(self.base_delay * (2 ** attempt), 30)
                        msg = f"{self.operation_name}: attempt {attempt + 1}/{self.max_attempts} failed, retrying in {delay:.1f}s"
                        logger.warning(msg)
                        if self.show_user_message:
                            print(f"[WARNING] {msg}")
                        time.sleep(delay)
                    else:
                        msg = f"{self.operation_name}: all {self.max_attempts} attempts failed"
                        logger.error(msg, exc_info=True)
                        if self.show_user_message:
                            print(f"[ERROR] {msg}")
            
            raise last_exception or RuntimeError(f"Failed to complete {self.operation_name}")
        
        return wrapper


def check_preflight_conditions(
    db_host: str,
    db_port: int,
    output_dir: Path,
    show_user_message: bool = True
) -> bool:
    """Verify critical conditions before starting validation.
    
    Checks:
    - Database connectivity
    - Output directory writable
    - Sufficient disk space
    
    Args:
        db_host: Database hostname
        db_port: Database port
        output_dir: Output directory path
        show_user_message: Whether to show messages to user
    
    Returns:
        True if all checks pass, False otherwise
    
    Example:
        >>> if not check_preflight_conditions("localhost", 1521, Path("./output")):
        ...     sys.exit(1)
    """
    all_passed = True
    
    # Check database connectivity
    try:
        import socket
        sock = socket.create_connection((db_host, db_port), timeout=5)
        sock.close()
        msg = f"[OK] Database connectivity check passed ({db_host}:{db_port})"
        logger.info(msg)
        if show_user_message:
            print(msg)
    except Exception as e:
        msg = f"[ERROR] Cannot connect to database {db_host}:{db_port}"
        logger.error(msg + f" - {str(e)}")
        if show_user_message:
            print(msg)
            print("[INFO] Verify database host, port, and network connectivity")
        all_passed = False
    
    # Check output directory
    try:
        output_dir.mkdir(parents=True, exist_ok=True)
        test_file = output_dir / ".writetest"
        test_file.write_text("test")
        test_file.unlink()
        msg = f"[OK] Output directory writable ({output_dir})"
        logger.info(msg)
        if show_user_message:
            print(msg)
    except Exception as e:
        msg = f"[ERROR] Cannot write to output directory ({output_dir})"
        logger.error(msg + f" - {str(e)}")
        if show_user_message:
            print(msg)
            print("[INFO] Check directory permissions and disk space")
        all_passed = False
    
    # Check disk space
    try:
        import shutil
        disk_usage = shutil.disk_usage(output_dir)
        free_gb = disk_usage.free / (1024 ** 3)
        if free_gb < 1.0:
            msg = f"[WARNING] Low disk space: only {free_gb:.1f} GB available"
            logger.warning(msg)
            if show_user_message:
                print(msg)
            all_passed = False
        else:
            msg = f"[OK] Disk space check passed ({free_gb:.1f} GB available)"
            logger.info(msg)
            if show_user_message:
                print(msg)
    except Exception as e:
        msg = f"[WARNING] Could not check disk space"
        logger.warning(msg + f" - {str(e)}")
        if show_user_message:
            print(msg)
    
    return all_passed


def check_database_authentication(config: dict, show_user_message: bool = True) -> bool:
    """Verify database credentials work before starting validation.
    
    Attempts a single connection to the database using configured credentials.
    This prevents account lockout from repeated failed login attempts during
    the full validation run.
    
    CRITICAL: This function makes exactly ONE attempt with NO retries on authentication errors.
    This is intentional to prevent account lockout from invalid credentials.
    
    Args:
        config: Full configuration dictionary with 'database' section
        show_user_message: Whether to show messages to user
    
    Returns:
        True if authentication succeeds, False otherwise (no retry on failure)
    
    Example:
        >>> config = ConfigLoader(project_root).load()
        >>> if not check_database_authentication(config):
        ...     sys.exit(1)  # Fail immediately - no retries on auth errors
    """
    try:
        from validator.oracle_connection import OracleConnection
        
        db_cfg = config.get("database", {})
        schemas = db_cfg.get("schemas", [])  # Note: "schemas" (plural), not "schema"
        
        if not schemas:
            msg = "[ERROR] No schemas configured in database.schemas section"
            logger.error(msg)
            if show_user_message:
                print(msg)
            return False
        
        # Test with the first schema
        test_schema = schemas[0]
        
        msg = f"[INFO] Testing database authentication with schema {test_schema}..."
        logger.info(msg)
        if show_user_message:
            print(msg)
        
        try:
            # Create a single connection to test credentials (ONE ATTEMPT ONLY - NO RETRIES)
            conn = OracleConnection(config, schema=test_schema)
            conn.connect()
            conn.close()
            
            msg = f"[OK] Database authentication check passed for schema {test_schema}"
            logger.info(msg)
            if show_user_message:
                print(msg)
            return True
            
        except Exception as auth_error:
            error_msg = str(auth_error)
            
            # Check for common authentication errors
            if "ORA-01017" in error_msg or "invalid username" in error_msg.lower():
                msg = "[ERROR] Invalid username or password"
                if show_user_message:
                    print(msg)
                    print("[INFO] Check database credentials in db_config.yaml")
            elif "ORA-00028" in error_msg or "locked" in error_msg.lower():
                msg = "[ERROR] Database account is locked"
                if show_user_message:
                    print(msg)
                    print("[INFO] Contact your DBA to unlock the account")
            else:
                msg = f"[ERROR] Database authentication failed: {auth_error}"
                if show_user_message:
                    print(msg)
            
            logger.error(msg)
            return False  # FAIL IMMEDIATELY - NO RETRY LOGIC FOR AUTH ERRORS
            
    except ImportError as e:
        msg = f"[ERROR] Failed to import database module: {e}"
        logger.error(msg)
        if show_user_message:
            print(msg)
        return False
    except Exception as e:
        msg = f"[ERROR] Unexpected error during authentication check: {e}"
        logger.error(msg, exc_info=True)
        if show_user_message:
            print(msg)
        return False

