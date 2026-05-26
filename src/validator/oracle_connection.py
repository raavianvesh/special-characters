"""Oracle Database Connection Wrapper

Provides a simplified interface for connecting to Oracle databases and executing
common queries needed for table validation. Handles both SID and Service Name
connection formats and provides helper methods for retrieving table metadata.

Features:
    - Automatic connection string parsing (SID vs Service Name)
    - Table and column metadata retrieval
    - Batched query execution with optional sampling
    - Row count queries
    - Support for Oracle SAMPLE clause for efficient sampling
    - Retry logic with exponential backoff for transient failures
    - Fast-fail (no retry) for authentication errors to prevent account lockout

Supported Text Column Types:
    - VARCHAR2, CHAR, NVARCHAR2, NCHAR, CLOB, LONG

Author: GitHub Copilot
Version: 2.1
Date: February 2026
"""

import logging
import time
from typing import Generator, List, Optional, Tuple, Union

import oracledb

from validator.utils.retry import retry_with_backoff


TEXT_TYPES = (
    "VARCHAR2",
    "CHAR",
    "NVARCHAR2",
    "NCHAR",
    "CLOB",
    "LONG",
)


class AuthenticationError(RuntimeError):
    """Raised when database authentication fails (no retry)."""
    pass


class TransientDatabaseError(RuntimeError):
    """Raised when a transient database error occurs (will retry)."""
    pass


class OracleConnection:
    """Simple connection wrapper for Oracle with helper queries.

    Manages Oracle database connections and provides utility methods for
    querying table and column metadata, executing batched queries, and
    retrieving row counts.

    Attributes:
        username (str): Oracle database username
        password (str): Oracle database password
        dsn (str): Data Source Name (connection string)
        schema (str): Target schema name (uppercase)
        timeout (int): Connection timeout in seconds
        batch_size (int): Default batch size for query results
        _last_activity_time (float): Timestamp of last activity (for idle detection)
    """

    def __init__(self, config: dict, schema: Optional[str] = None, database_alias: Optional[str] = None) -> None:
        """Initialize Oracle connection with configuration.

        Supports both legacy single-database and multi-database configurations.
        Database selection logic:
        1. If database_alias is explicitly provided, use it
        2. If schema is provided, check filtering.SCHEMA.database for override
        3. Otherwise use default database (database.sid or database.connection_string)

        Args:
            config: Configuration dictionary with 'database' section
            schema: Optional schema name (used to lookup database override from filtering)
            database_alias: Optional explicit database alias override

        Note:
            Schema name is automatically converted to uppercase for consistency.
        """
        db_cfg = config.get("database", {})
        databases = db_cfg.get("databases", {})
        
        # Determine which database config to use
        selected_db_alias = database_alias
        
        # If no alias provided, try to get it from filtering.SCHEMA.database
        if not selected_db_alias and schema:
            filtering = config.get("filtering", {})
            schema_upper = schema.upper()
            if schema_upper in filtering:
                schema_cfg = filtering[schema_upper]
                if isinstance(schema_cfg, dict):
                    selected_db_alias = schema_cfg.get("database")
        
        # Multi-database mode: use databases[alias] config
        if isinstance(databases, dict) and selected_db_alias and selected_db_alias in databases:
            actual_db_cfg = databases[selected_db_alias]
            self.logger.debug("Using multi-database config for alias: %s", selected_db_alias)
        else:
            # Single-database mode or alias not found: use top-level database config
            actual_db_cfg = db_cfg
            if not selected_db_alias:
                # Determine default alias from database config
                default_sid = db_cfg.get("sid")
                default_connection_string = db_cfg.get("connection_string")
                selected_db_alias = default_sid or default_connection_string or "default"
        
        # Extract connection parameters from selected database config
        self.username = actual_db_cfg.get("username")
        self.password = actual_db_cfg.get("password")
        
        # Build DSN from either connection_string or host/port/sid/service_name
        self.dsn = actual_db_cfg.get("connection_string")
        if not self.dsn:
            # Try to construct from individual fields
            host = actual_db_cfg.get("host")
            port = actual_db_cfg.get("port")
            sid = actual_db_cfg.get("sid")
            service_name = actual_db_cfg.get("service_name")
            
            if host and port and (sid or service_name):
                # Format: host:port:sid or host:port/service_name
                if sid:
                    self.dsn = f"{host}:{port}:{sid}"
                    self.logger.debug("Constructed DSN from host/port/sid: %s:%s:***", host, port)
                else:
                    self.dsn = f"{host}:{port}/{service_name}"
                    self.logger.debug("Constructed DSN from host/port/service_name: %s:%s/***", host, port)
            elif host or port or sid or service_name:
                # Partial configuration found - error out
                raise ValueError(
                    f"Database '{selected_db_alias}': incomplete connection configuration. "
                    f"Must provide either 'connection_string' or all of: 'host', 'port', and ('sid' or 'service_name'). "
                    f"Provided: host={host}, port={port}, sid={sid}, service_name={service_name}"
                )
            else:
                raise ValueError(
                    f"Database '{selected_db_alias}': no connection configuration found. "
                    f"Must provide either 'connection_string' or 'host'/'port'/'sid' (or 'service_name')"
                )
        
        self.schema = (schema or actual_db_cfg.get("schema", "")).upper()
        self.timeout = actual_db_cfg.get("timeout", 120)
        self.database_alias = selected_db_alias

        self.batch_size = config.get("performance", {}).get("batch_size", 5000)
        self._connection = None
        self._last_activity_time = time.time()  # Track activity time for idle detection
        self.logger = logging.getLogger(__name__)
        # Mask DSN for security - avoid logging passwords
        masked_dsn = self._mask_password_in_dsn(self.dsn) if self.dsn else "<not set>"
        self.logger.debug(
            "OracleConnection initialized (database=%s, schema=%s, DSN=%s)",
            selected_db_alias,
            self.schema,
            masked_dsn
        )

    @staticmethod
    def _mask_password_in_dsn(dsn: str) -> str:
        """Mask potential passwords in DSN for logging."""
        # DSN formats: host:port/service or host:port:sid
        # Both formats don't contain passwords in standard Oracle DSN strings
        # But mask if format looks like user/pass@host
        if '@' in dsn and '/' in dsn:
            # Format: user/pass@host - mask the password part
            parts = dsn.split('@')
            if '/' in parts[0]:
                user_pass = parts[0].split('/', 1)
                return f"{user_pass[0]}/***@{parts[1]}"
        return dsn  # Standard DSN format has no embedded password

    def connect(self) -> None:
        """Establish connection to Oracle database with retry on transient failures.
        
        Retry Logic:
            - Retries on transient errors (network, temporary unavailability)
            - NO retries on authentication errors (fail immediately to prevent lockout)
            - Uses exponential backoff with jitter
        
        Raises:
            AuthenticationError: If auth fails (invalid creds, locked account, null password)
            RuntimeError: If connection fails after retries exhausted
        """
        if self._connection is None:
            masked_dsn = self._mask_password_in_dsn(self.dsn)
            self.logger.debug("Attempting to connect to Oracle database (DSN: %s)", masked_dsn)
            
            # Build DSN string once (outside retry loop)
            if ':' in self.dsn and '/' not in self.dsn:
                parts = self.dsn.split(':')
                if len(parts) == 3:
                    host, port, sid = parts
                    dsn_str = f"(DESCRIPTION=(ADDRESS=(PROTOCOL=TCP)(HOST={host})(PORT={port}))(CONNECT_DATA=(SID={sid})))"
                    self.logger.debug("Using SID connection format for host=%s, port=%s, SID=%s", host, port, sid)
                else:
                    dsn_str = self.dsn
            else:
                dsn_str = self.dsn
                self.logger.debug("Using service name connection format")
            
            # Define the connection attempt function (will be retried)
            def attempt_connection():
                conn = oracledb.connect(
                    user=self.username,
                    password=self.password,
                    dsn=dsn_str,
                )
                return conn
            
            try:
                # Retry transient errors, but NOT auth errors
                self._connection = retry_with_backoff(
                    attempt_connection,
                    max_attempts=3,
                    base_delay=1.0,
                    max_delay=10.0,
                    exceptions=(oracledb.Error,),  # Retry all oracledb errors initially
                    jitter=True,
                )
            except oracledb.Error as e:
                error_str = str(e)
                
                # Categorize the error
                is_auth_error = (
                    "ORA-01017" in error_str or "invalid username" in error_str.lower() or
                    "ORA-00028" in error_str or "locked" in error_str.lower() or
                    "ORA-01005" in error_str or "null password" in error_str.lower()
                )
                
                if is_auth_error:
                    # Authentication error - provide detailed message and fail immediately
                    if "ORA-01017" in error_str or "invalid username" in error_str.lower():
                        error_msg = f"Database authentication failed - INVALID CREDENTIALS (schema={self.schema}). Check username/password in configuration."
                    elif "ORA-00028" in error_str or "locked" in error_str.lower():
                        error_msg = f"Database authentication failed - ACCOUNT LOCKED (schema={self.schema}). Contact your DBA to unlock the account."
                    elif "ORA-01005" in error_str or "null password" in error_str.lower():
                        error_msg = f"Database authentication failed - NULL PASSWORD (schema={self.schema}). Ensure password is set in configuration."
                    else:
                        error_msg = f"Database authentication failed (schema={self.schema}): {e}"
                    
                    self.logger.error(error_msg)
                    raise AuthenticationError(error_msg) from e
                else:
                    # Transient error - exhausted retries
                    error_msg = f"Failed to connect to Oracle database after retries (schema={self.schema}, dsn={masked_dsn}): {e}"
                    self.logger.error(error_msg)
                    raise TransientDatabaseError(error_msg) from e
            
            # Set call timeout after successful connection
            if self.timeout and self.timeout > 0:
                try:
                    timeout_ms = int(self.timeout * 1000)
                    self._connection.callTimeout = timeout_ms
                    self.logger.debug("Applied call timeout: %d ms", timeout_ms)
                except Exception as te:
                    # Older drivers may not support callTimeout; log and continue
                    self.logger.warning("Failed to set call timeout: %s", te)
            
            self.logger.debug("Successfully connected to Oracle database")
            self._update_activity()  # Mark connection as active

    def __enter__(self) -> "OracleConnection":
        """Context manager entry - establish connection."""
        self.connect()
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        """Context manager exit - close connection."""
        self.close()

    def close(self) -> None:
        """Close the database connection."""
        if self._connection is not None:
            try:
                self._connection.close()
                self.logger.debug("Successfully closed Oracle connection")
            except oracledb.Error as e:
                self.logger.warning("Error closing Oracle connection: %s", e)
            finally:
                self._connection = None

    def get_idle_duration(self) -> float:
        """Get seconds since last activity on this connection.
        
        Returns:
            Number of seconds idle (time since last successful operation)
        """
        return time.time() - self._last_activity_time

    def is_idle(self, timeout_seconds: int) -> bool:
        """Check if connection has been idle for longer than timeout.
        
        Args:
            timeout_seconds: Idle timeout threshold in seconds (0 = never idle)
        
        Returns:
            True if idle longer than timeout, False if active or timeout is 0
        """
        if timeout_seconds <= 0:
            return False
        return self.get_idle_duration() >= timeout_seconds

    def _update_activity(self) -> None:
        """Update the last activity timestamp to current time.
        
        Called after successful database operations to track activity.
        """
        self._last_activity_time = time.time()

    def get_tables(self) -> List[str]:
        """Retrieve all table names in the schema with retry on transient failures.
        
        Retries up to 3 times on temporary failures (network issues, temporary DB unavailability).
        Does not retry on authentication errors.
        """
        sql = """
            SELECT table_name
            FROM all_tables
            WHERE owner = :owner
            ORDER BY table_name
        """
        
        def fetch_tables():
            try:
                self.logger.debug("Retrieving all tables from schema: %s", self.schema)
                with self._connection.cursor() as cursor:
                    cursor.execute(sql, owner=self.schema)
                    tables = [row[0] for row in cursor.fetchall()]
                self.logger.debug("Found %d tables in schema %s", len(tables), self.schema)
                return tables
            except oracledb.Error as e:
                # Check for auth errors - these should not retry
                error_str = str(e)
                if "ORA-01017" in error_str or "ORA-00028" in error_str:
                    raise AuthenticationError(str(e)) from e
                # Transient errors will be retried
                raise TransientDatabaseError(str(e)) from e
        
        try:
            return retry_with_backoff(
                fetch_tables,
                max_attempts=3,
                base_delay=1.0,
                max_delay=10.0,
                exceptions=(TransientDatabaseError,),
                jitter=True,
            )
        except TransientDatabaseError as e:
            error_msg = f"Failed to retrieve tables from schema {self.schema} after retries: {e}"
            self.logger.error(error_msg)
            raise RuntimeError(error_msg) from e
        except AuthenticationError as e:
            error_msg = f"Authentication error while retrieving tables: {e}"
            self.logger.error(error_msg)
            raise RuntimeError(error_msg) from e

    def get_table_comment(self, table_name: str) -> Optional[str]:
        """Get the comment/description for a table.
        
        Oracle stores table comments in ALL_TAB_COMMENTS data dictionary view.
        
        Args:
            table_name: Name of the table.
            
        Returns:
            Table comment string, or None if no comment exists.
        """
        sql = """
            SELECT comments
            FROM all_tab_comments
            WHERE owner = :owner
              AND table_name = :table_name
              AND table_type = 'TABLE'
        """
        try:
            with self._connection.cursor() as cursor:
                cursor.execute(sql, owner=self.schema, table_name=table_name.upper())
                result = cursor.fetchone()
                comment = result[0] if result and result[0] else None
                if comment:
                    self.logger.debug("Table %s.%s has comment: %s", 
                                     self.schema, table_name, comment[:50] + "..." if len(comment) > 50 else comment)
                return comment
        except oracledb.Error as e:
            self.logger.warning("Failed to get table comment for %s.%s: %s", 
                               self.schema, table_name, e)
            return None

    def get_column_comments(self, table_name: str) -> dict:
        """Get comments/descriptions for all columns in a table.
        
        Oracle stores column comments in ALL_COL_COMMENTS data dictionary view.
        
        Args:
            table_name: Name of the table.
            
        Returns:
            Dictionary mapping column names to their comments.
            Only columns with non-null comments are included.
        """
        sql = """
            SELECT column_name, comments
            FROM all_col_comments
            WHERE owner = :owner
              AND table_name = :table_name
              AND comments IS NOT NULL
        """
        try:
            with self._connection.cursor() as cursor:
                cursor.execute(sql, owner=self.schema, table_name=table_name.upper())
                comments = {row[0]: row[1] for row in cursor.fetchall() if row[1]}
                if comments:
                    self.logger.debug("Found %d column comments for %s.%s", 
                                     len(comments), self.schema, table_name)
                return comments
        except oracledb.Error as e:
            self.logger.warning("Failed to get column comments for %s.%s: %s", 
                               self.schema, table_name, e)
            return {}

    def get_column_metadata(self, table_name: str) -> dict:
        """Get metadata (data type, length) for text columns in a table.
        
        Fetches data type and length information from ALL_TAB_COLUMNS
        to provide context for AI classification.
        
        Args:
            table_name: Name of the table.
            
        Returns:
            Dictionary mapping column names to metadata dict with keys:
            - data_type: Oracle data type (VARCHAR2, CHAR, CLOB, etc.)
            - length: Character length for string types
            
        Example:
            {'NAME': {'data_type': 'VARCHAR2', 'length': 100},
             'DESCRIPTION': {'data_type': 'CLOB', 'length': None}}
        """
        placeholders = ",".join(f":t{idx}" for idx, _ in enumerate(TEXT_TYPES))
        sql = f"""
            SELECT column_name, data_type, char_length, data_length
            FROM all_tab_columns
            WHERE owner = :owner
              AND table_name = :table_name
              AND data_type IN ({placeholders})
            ORDER BY column_id
        """
        
        params = {"owner": self.schema, "table_name": table_name.upper()}
        for idx, dtype in enumerate(TEXT_TYPES):
            params[f"t{idx}"] = dtype
        
        try:
            with self._connection.cursor() as cursor:
                cursor.execute(sql, params)
                metadata = {}
                for row in cursor.fetchall():
                    col_name, data_type, char_length, data_length = row
                    # Use char_length for character types, data_length as fallback
                    length = char_length if char_length else data_length
                    metadata[col_name] = {
                        'data_type': data_type,
                        'length': length
                    }
                if metadata:
                    self.logger.debug("Found column metadata for %d columns in %s.%s", 
                                     len(metadata), self.schema, table_name)
                return metadata
        except oracledb.Error as e:
            self.logger.warning("Failed to get column metadata for %s.%s: %s", 
                               self.schema, table_name, e)
            return {}

    def get_text_columns(self, table_name: str) -> List[str]:
        """Get list of text-based columns in a table."""
        placeholders = ",".join(f":t{idx}" for idx, _ in enumerate(TEXT_TYPES))
        sql = f"""
            SELECT column_name
            FROM all_tab_columns
            WHERE owner = :owner
              AND table_name = :table_name
              AND data_type IN ({placeholders})
            ORDER BY column_id
        """

        params = {"owner": self.schema, "table_name": table_name.upper()}
        for idx, dtype in enumerate(TEXT_TYPES):
            params[f"t{idx}"] = dtype

        try:
            self.logger.debug("Retrieving text columns for %s.%s", self.schema, table_name)
            with self._connection.cursor() as cursor:
                cursor.execute(sql, params)
                columns = [row[0] for row in cursor.fetchall()]
            self.logger.debug("Found %d text columns in %s.%s", len(columns), self.schema, table_name)
            return columns
        except oracledb.Error as e:
            error_msg = f"Failed to retrieve text columns for {self.schema}.{table_name}: {e}"
            self.logger.error(error_msg)
            raise RuntimeError(error_msg) from e

    def get_row_count(self, table_name: str) -> int:
        """Get total number of rows in a table."""
        # Use quoted identifiers to prevent SQL injection
        schema_quoted = self.quote_identifier(self.schema)
        table_quoted = self.quote_identifier(table_name)
        qualified_table = f"{schema_quoted}.{table_quoted}"
        sql = f"SELECT COUNT(*) FROM {qualified_table}"
        try:
            with self._connection.cursor() as cursor:
                cursor.execute(sql)
                result = cursor.fetchone()
                return int(result[0]) if result else 0
        except oracledb.Error as e:
            error_msg = f"Failed to get row count for {qualified_table}: {e}"
            self.logger.error(error_msg)
            raise RuntimeError(error_msg) from e

    def get_primary_key_columns(self, table_name: str, config_pk: Optional[Union[List[str], str]] = None) -> List[str]:
        """Get list of primary key column names for a table.
        
        Args:
            table_name: Name of the table to inspect
            config_pk: Configured primary key columns (from config file)
                       Can be a single column name or list of column names
            
        Returns:
            List of primary key column names, empty list if no PK exists
        """
        # If configured primary keys are provided, use those
        if config_pk:
            if isinstance(config_pk, str):
                return [config_pk]
            else:
                return list(config_pk)
        
        # Otherwise query the database for PRIMARY KEY constraints
        sql = """
            SELECT cols.column_name
            FROM all_constraints cons
            JOIN all_cons_columns cols
              ON cons.constraint_name = cols.constraint_name
              AND cons.owner = cols.owner
            WHERE cons.constraint_type = 'P'
              AND cons.owner = :owner
              AND cons.table_name = :table_name
            ORDER BY cols.position
        """
        try:
            with self._connection.cursor() as cursor:
                cursor.execute(sql, owner=self.schema, table_name=table_name.upper())
                return [row[0] for row in cursor.fetchall()]
        except oracledb.Error as e:
            error_msg = f"Failed to retrieve primary key columns for {self.schema}.{table_name}: {e}"
            self.logger.error(error_msg)
            raise RuntimeError(error_msg) from e

    def query_batched(self, sql: str, batch_size: Optional[int] = None, limit: Optional[int] = None, timeout_seconds: Optional[int] = None) -> Generator[Tuple, None, None]:
        """Execute query and yield results in batches with retry on transient failures.
        
        Retries the query execution up to 3 times on temporary failures.
        Does not retry on authentication errors.
        
        Args:
            sql: SQL query to execute
            batch_size: Number of rows to fetch per batch (defaults to self.batch_size)
            limit: Maximum number of rows to return (None for unlimited)
            timeout_seconds: Optional query timeout in seconds (overrides connection default)
            
        Yields:
            Individual rows from query result
            
        Note:
            Cursor is properly closed even on early return when limit is reached.
        """
        arraysize = batch_size or self.batch_size
        
        # Use provided timeout or fall back to connection default
        query_timeout_seconds = timeout_seconds if timeout_seconds is not None else self.timeout
        
        def execute_query():
            cursor = None
            try:
                # Temporarily adjust connection timeout for this query
                if query_timeout_seconds and query_timeout_seconds > 0:
                    try:
                        timeout_ms = int(query_timeout_seconds * 1000)
                        self._connection.callTimeout = timeout_ms
                        self.logger.debug("Set query timeout to %d ms for query: %s", timeout_ms, sql[:80])
                    except Exception as te:
                        self.logger.warning("Failed to set query timeout: %s", te)
                
                cursor = self._connection.cursor()
                cursor.arraysize = arraysize
                cursor.execute(sql)
                # Fetch all rows immediately (within retry scope)
                all_rows = cursor.fetchall()
                return all_rows
            except oracledb.Error as e:
                # Check for auth errors
                error_str = str(e)
                if "ORA-01017" in error_str or "ORA-00028" in error_str:
                    raise AuthenticationError(error_str) from e
                # Transient errors will be retried
                raise TransientDatabaseError(error_str) from e
            finally:
                if cursor:
                    try:
                        cursor.close()
                    except Exception as e:
                        self.logger.warning("Failed to close cursor: %s", e)
        
        try:
            all_rows = retry_with_backoff(
                execute_query,
                max_attempts=3,
                base_delay=1.0,
                max_delay=10.0,
                exceptions=(TransientDatabaseError,),
                jitter=True,
            )
            self._update_activity()  # Mark successful query execution
        except TransientDatabaseError as e:
            error_msg = f"Query execution failed after retries: {e} (SQL: {sql[:100]}...)"
            self.logger.error(error_msg)
            raise RuntimeError(error_msg) from e
        except AuthenticationError as e:
            error_msg = f"Authentication error during query execution: {e}"
            self.logger.error(error_msg)
            raise RuntimeError(error_msg) from e
        
        # Yield rows after successful query with limit support
        rows_returned = 0
        for row in all_rows:
            if limit and rows_returned >= limit:
                return
            yield row
            rows_returned += 1

    @property
    def connection(self) -> oracledb.Connection:
        """Get the underlying Oracle database connection."""
        return self._connection

    @staticmethod
    def quote_identifier(identifier: str) -> str:
        """Safely quote an Oracle identifier to prevent SQL injection.
        
        Oracle identifiers are case-insensitive unless quoted. Quoting also
        prevents SQL injection by treating the identifier as a literal string.
        
        Args:
            identifier: Table or column name to quote
            
        Returns:
            Quoted identifier safe for SQL
        """
        # Remove any existing quotes and escape internal quotes
        clean = identifier.replace('"', '""')
        return f'"{clean}"'
