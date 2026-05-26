"""Table timeout management with adaptive calculation and chunk-based streaming.

Provides intelligent timeout handling for large tables through:
1. Explicit per-table configuration (highest priority)
2. Adaptive calculation based on row count (middle tier)
3. Chunk-based streaming with checkpoint recovery (fallback for timeout)

This three-tier approach ensures:
- User retains explicit control over known problematic tables
- Unknown large tables benefit from automatic timeout scaling
- Tables exceeding even adaptive timeout can resume from checkpoints
"""

import logging
from typing import Dict, Optional, Tuple
from threading import Lock


class TimeoutCalculator:
    """Calculates adaptive timeout based on table characteristics.
    
    Uses row count to estimate processing time and applies configurable
    per-row and minimum/maximum bounds to prevent unreasonable values.
    
    Formula:
        estimated_time = (row_count / rows_per_second) * safety_margin
        timeout = max(min_timeout, min(max_timeout, estimated_time))
    
    Configuration is read from performance section of db_config.yaml:
        performance:
            adaptive_timeout_rows_per_second: 100    (default: 100)
            adaptive_timeout_safety_margin: 1.5      (default: 1.5)
            adaptive_timeout_min_seconds: 60         (default: 60)
            adaptive_timeout_max_seconds: 3600       (default: 3600)
            chunking_row_threshold: 500000           (default: 500000)
    """
    
    def __init__(
        self,
        rows_per_second: int = 100,
        safety_margin: float = 1.5,
        min_timeout: int = 60,
        max_timeout: int = 3600,
        chunk_size_rows: int = 50000,
    ):
        """Initialize timeout calculator with performance parameters.
        
        Args:
            rows_per_second: Estimated rows processed per second in worst case (sorting)
            safety_margin: Multiplier for safety buffer (1.5 = 50% extra time)
            min_timeout: Minimum timeout in seconds
            max_timeout: Maximum timeout in seconds
            chunk_size_rows: Number of rows to process in each chunk before checkpoint
        """
        self.rows_per_second = rows_per_second
        self.safety_margin = safety_margin
        self.min_timeout = min_timeout
        self.max_timeout = max_timeout
        self.chunk_size_rows = chunk_size_rows
        self.logger = logging.getLogger(__name__)
    
    @classmethod
    def from_config(cls, config: dict) -> "TimeoutCalculator":
        """Create TimeoutCalculator from configuration dictionary.
        
        Reads from performance section of config with sensible defaults.
        
        Args:
            config: Configuration dict (typically from performance section)
        
        Returns:
            TimeoutCalculator instance with config-based parameters
        """
        return cls(
            rows_per_second=int(config.get("adaptive_timeout_rows_per_second", 100)),
            safety_margin=float(config.get("adaptive_timeout_safety_margin", 1.5)),
            min_timeout=int(config.get("adaptive_timeout_min_seconds", 60)),
            max_timeout=int(config.get("adaptive_timeout_max_seconds", 3600)),
            chunk_size_rows=int(config.get("chunking_row_threshold", 500000)),
        )
    
    def calculate_timeout(self, row_count: int) -> int:
        """Calculate adaptive timeout based on row count.
        
        Accounts for worst-case scenario (chronological sorting) where processing
        time scales linearly with row count.
        
        Args:
            row_count: Total rows in table
        
        Returns:
            Timeout in seconds, bounded by [min_timeout, max_timeout]
        
        Example:
            calculator = TimeoutCalculator(rows_per_second=100, safety_margin=1.5)
            timeout = calculator.calculate_timeout(10_000_000)
            # 10M rows ÷ 100 rows/sec × 1.5 margin = 150,000 sec → capped at 3600
        """
        if row_count <= 0:
            return self.min_timeout
        
        # Estimate processing time based on row count
        estimated_seconds = (row_count / self.rows_per_second) * self.safety_margin
        
        # Bound within configured limits
        timeout = max(self.min_timeout, min(self.max_timeout, int(estimated_seconds)))
        
        self.logger.debug(
            "Calculated timeout for %d rows: %d seconds "
            "(estimated: %.1f, safety_margin: %.1f)",
            row_count, timeout, estimated_seconds, self.safety_margin
        )
        
        return timeout
    
    def get_chunk_size(self, row_count: int, target_chunk_seconds: int = 30) -> int:
        """Determine appropriate chunk size for streaming large tables.
        
        Chunks are sized so each processes in approximately target_chunk_seconds.
        This allows resumption with minimal wasted work if timeout occurs mid-chunk.
        
        Args:
            row_count: Total rows in table
            target_chunk_seconds: Target processing time per chunk
        
        Returns:
            Number of rows per chunk
        """
        if row_count <= self.chunk_size_rows:
            return row_count
        
        # Calculate chunk size to reach target duration
        chunk_from_time = int(self.rows_per_second * target_chunk_seconds)
        chunk_size = max(self.chunk_size_rows, chunk_from_time)
        
        self.logger.debug(
            "Calculated chunk size for %d rows: %d rows/chunk "
            "(target: %d sec at %d rows/sec)",
            row_count, chunk_size, target_chunk_seconds, self.rows_per_second
        )
        
        return chunk_size


class ChunkProcessor:
    """Determines whether and how to chunk large tables.
    
    Decides if a table should be processed in chunks based on:
    1. Row count vs chunk threshold
    2. Available timeout vs adaptive requirement
    3. Explicit chunking configuration
    
    Configuration is read from performance section of db_config.yaml:
        performance:
            chunking_row_threshold: 500000            (default: 500000)
            chunking_timeout_threshold: 600           (default: 600)
    """
    
    def __init__(
        self,
        timeout_calculator: TimeoutCalculator,
        chunk_threshold_rows: int = 500000,
        chunk_timeout_threshold: int = 600,
    ):
        """Initialize chunk processor.
        
        Args:
            timeout_calculator: Calculator for adaptive timeouts
            chunk_threshold_rows: Row count threshold for automatic chunking
            chunk_timeout_threshold: Timeout threshold (seconds) above which chunking recommended
        """
        self.calculator = timeout_calculator
        self.chunk_threshold_rows = chunk_threshold_rows
        self.chunk_timeout_threshold = chunk_timeout_threshold
        self.logger = logging.getLogger(__name__)
    
    @classmethod
    def from_config(cls, timeout_calculator: TimeoutCalculator, config: dict) -> "ChunkProcessor":
        """Create ChunkProcessor from configuration dictionary.
        
        Reads from performance section of config with sensible defaults.
        
        Args:
            timeout_calculator: TimeoutCalculator instance
            config: Configuration dict (typically from performance section)
        
        Returns:
            ChunkProcessor instance with config-based parameters
        """
        return cls(
            timeout_calculator,
            chunk_threshold_rows=int(config.get("chunking_row_threshold", 500000)),
            chunk_timeout_threshold=int(config.get("chunking_timeout_threshold", 600)),
        )
    
    def should_chunk_table(
        self,
        row_count: int,
        adaptive_timeout: int,
        explicit_chunk: bool = False,
    ) -> bool:
        """Determine if table should be processed in chunks.
        
        Args:
            row_count: Total rows in table
            adaptive_timeout: Adaptive timeout calculated for this table
            explicit_chunk: Whether user explicitly requested chunking
        
        Returns:
            True if chunking recommended
        """
        if explicit_chunk:
            self.logger.info("Chunking table: explicit request")
            return True
        
        if row_count > self.chunk_threshold_rows:
            self.logger.info(
                "Chunking table: row_count (%d) > threshold (%d)",
                row_count, self.chunk_threshold_rows
            )
            return True
        
        if adaptive_timeout > self.chunk_timeout_threshold:
            self.logger.info(
                "Chunking table: adaptive_timeout (%d) > threshold (%d)",
                adaptive_timeout, self.chunk_timeout_threshold
            )
            return True
        
        return False
    
    def get_chunks(
        self,
        row_count: int,
        chunk_size: Optional[int] = None,
        start_row: int = 0,
    ) -> list:
        """Generate chunk specifications for table processing.
        
        Args:
            row_count: Total rows in table
            chunk_size: Custom chunk size (None = use calculator default)
            start_row: Starting row offset (for resumption)
        
        Returns:
            List of (start_row, end_row) tuples defining chunks
        
        Example:
            chunks = processor.get_chunks(1_000_000, chunk_size=50_000)
            # [(0, 50000), (50000, 100000), ..., (950000, 1000000)]
        """
        if chunk_size is None:
            chunk_size = self.calculator.chunk_size_rows
        
        chunks = []
        current_row = start_row
        
        while current_row < row_count:
            end_row = min(current_row + chunk_size, row_count)
            chunks.append((current_row, end_row))
            current_row = end_row
        
        self.logger.debug(
            "Generated %d chunks of ~%d rows each (total: %d, start: %d)",
            len(chunks), chunk_size, row_count, start_row
        )
        
        return chunks
    
    def get_resumption_point(
        self,
        state_manager,
        schema_name: str,
        table_name: str,
    ) -> Tuple[int, bool]:
        """Get starting row for resumption from checkpoint.
        
        Args:
            state_manager: StateManager instance with table progress
            schema_name: Schema name
            table_name: Table name
        
        Returns:
            (start_row, is_partial) - starting row and whether table was partial
        """
        if state_manager is None:
            return 0, False
        
        try:
            progress = state_manager.get_table_progress(schema_name, table_name)
            if progress and progress.get('is_partial'):
                start_row = progress.get('last_row_offset', 0)
                self.logger.info(
                    "Resuming %s.%s from row %d (was partial)",
                    schema_name, table_name, start_row
                )
                return start_row, True
        except Exception as e:
            self.logger.warning("Failed to get resumption point: %s", e)
        
        return 0, False
    
    def mark_chunk_complete(
        self,
        state_manager,
        schema_name: str,
        table_name: str,
        last_row_offset: int,
        row_count: int,
    ) -> None:
        """Mark chunk completion in state for resumption capability.
        
        Args:
            state_manager: StateManager instance
            schema_name: Schema name
            table_name: Table name
            last_row_offset: Last row processed in this chunk
            row_count: Total rows in table
        """
        if state_manager is None:
            return
        
        try:
            is_partial = (last_row_offset < row_count)
            state_manager.update_table_progress(
                schema_name,
                table_name,
                status="in_progress" if is_partial else "complete",
                last_row_offset=last_row_offset,
                is_partial=1 if is_partial else 0,
            )
            self.logger.debug(
                "Checkpoint: %s.%s row %d/%d",
                schema_name, table_name, last_row_offset, row_count
            )
        except Exception as e:
            self.logger.warning("Failed to mark chunk complete: %s", e)


class TableTimeoutManager:
    """Central timeout manager combining three-tier strategy.
    
    Lookup order (highest to lowest priority):
    1. Explicit per-table configuration (user override)
    2. Adaptive calculation (based on row count)
    3. Global default (fallback)
    
    Also determines if chunking is needed when timeout is insufficient.
    """
    
    def __init__(
        self,
        global_timeout: int = 300,
        timeout_overrides: Optional[Dict[str, Dict[str, int]]] = None,
        timeout_calculator: Optional[TimeoutCalculator] = None,
        chunk_processor: Optional[ChunkProcessor] = None,
    ):
        """Initialize table timeout manager.
        
        Args:
            global_timeout: Default timeout in seconds (applied to all tables)
            timeout_overrides: Dict of {schema_name: {table_name: timeout_seconds}}
            timeout_calculator: Calculator for adaptive timeouts (creates default if None)
            chunk_processor: Processor for chunk determination (creates default if None)
        """
        self.global_timeout = global_timeout
        self.timeout_overrides = timeout_overrides or {}
        self.calculator = timeout_calculator or TimeoutCalculator()
        self.chunk_processor = chunk_processor or ChunkProcessor(self.calculator)
        self.logger = logging.getLogger(__name__)
        self._lock = Lock()
    
    @classmethod
    def from_config(
        cls,
        global_timeout: int,
        timeout_overrides: Optional[Dict[str, Dict[str, int]]],
        performance_config: dict,
    ) -> "TableTimeoutManager":
        """Create TableTimeoutManager from configuration dictionaries.
        
        Args:
            global_timeout: Global timeout in seconds
            timeout_overrides: Dict of schema-level and table-level timeout overrides
            performance_config: Performance configuration dict with adaptive timeout settings
        
        Returns:
            TableTimeoutManager instance configured from YAML settings
        """
        timeout_calc = TimeoutCalculator.from_config(performance_config)
        chunk_proc = ChunkProcessor.from_config(timeout_calc, performance_config)
        
        return cls(
            global_timeout=global_timeout,
            timeout_overrides=timeout_overrides,
            timeout_calculator=timeout_calc,
            chunk_processor=chunk_proc,
        )
    
    def get_timeout_for_table(
        self,
        schema_name: str,
        table_name: str,
        row_count: int,
    ) -> int:
        """Get timeout for table using three-tier lookup strategy.
        
        Args:
            schema_name: Schema name
            table_name: Table name
            row_count: Number of rows in table
        
        Returns:
            Timeout in seconds
        
        Example:
            manager = TableTimeoutManager(global_timeout=300)
            timeout = manager.get_timeout_for_table('SCHEMA1', 'BIG_TABLE', 10_000_000)
            # Returns explicit config if set, else adaptive, else global default
        """
        with self._lock:
            # Tier 1: Explicit per-table configuration
            if schema_name in self.timeout_overrides:
                schema_overrides = self.timeout_overrides[schema_name]
                if table_name in schema_overrides:
                    timeout = schema_overrides[table_name]
                    self.logger.debug(
                        "Timeout for %s.%s: %d (explicit config)",
                        schema_name, table_name, timeout
                    )
                    return timeout
            
            # Tier 2: Adaptive calculation based on row count
            adaptive_timeout = self.calculator.calculate_timeout(row_count)
            if adaptive_timeout > self.global_timeout:
                self.logger.debug(
                    "Timeout for %s.%s: %d (adaptive, %d rows)",
                    schema_name, table_name, adaptive_timeout, row_count
                )
                return adaptive_timeout
            
            # Tier 3: Global default
            self.logger.debug(
                "Timeout for %s.%s: %d (global default)",
                schema_name, table_name, self.global_timeout
            )
            return self.global_timeout
    
    def should_process_in_chunks(
        self,
        schema_name: str,
        table_name: str,
        row_count: int,
        explicit_chunk: bool = False,
    ) -> bool:
        """Determine if table should be processed in chunks.
        
        Args:
            schema_name: Schema name
            table_name: Table name
            row_count: Number of rows in table
            explicit_chunk: Whether user requested chunking
        
        Returns:
            True if chunking recommended
        """
        adaptive_timeout = self.calculator.calculate_timeout(row_count)
        should_chunk = self.chunk_processor.should_chunk_table(
            row_count, adaptive_timeout, explicit_chunk
        )
        
        if should_chunk:
            self.logger.info(
                "Will process %s.%s in chunks (rows: %d, timeout: %d)",
                schema_name, table_name, row_count, adaptive_timeout
            )
        
        return should_chunk


# Global singleton instance
_timeout_manager: Optional[TableTimeoutManager] = None
_manager_lock = Lock()


def get_table_timeout_manager() -> TableTimeoutManager:
    """Get or create global timeout manager singleton."""
    global _timeout_manager
    if _timeout_manager is None:
        with _manager_lock:
            if _timeout_manager is None:
                _timeout_manager = TableTimeoutManager()
    return _timeout_manager


def initialize_table_timeout_manager_from_config(
    global_timeout: int,
    timeout_overrides: Optional[Dict[str, Dict[str, int]]],
    performance_config: dict,
) -> TableTimeoutManager:
    """Initialize global timeout manager singleton from configuration.
    
    Call this during application startup to configure the timeout manager
    with settings from db_config.yaml.
    
    Args:
        global_timeout: Global timeout in seconds (from future_timeout_seconds)
        timeout_overrides: Dict of {schema_name: {table_name: timeout_seconds}}
        performance_config: Performance section of config with adaptive timeout settings
    
    Returns:
        The configured TableTimeoutManager singleton
    """
    global _timeout_manager
    with _manager_lock:
        _timeout_manager = TableTimeoutManager.from_config(
            global_timeout=global_timeout,
            timeout_overrides=timeout_overrides,
            performance_config=performance_config,
        )
    return _timeout_manager


def set_table_timeout_manager(manager: TableTimeoutManager) -> None:
    """Set global timeout manager (used during initialization or testing)."""
    global _timeout_manager
    with _manager_lock:
        _timeout_manager = manager


def reset_table_timeout_manager() -> None:
    """Reset global timeout manager to None (used in testing)."""
    global _timeout_manager
    with _manager_lock:
        _timeout_manager = None
