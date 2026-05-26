from pydantic import BaseModel, field_validator
import os


class PerformanceConfig(BaseModel):
    """Configuration for performance tuning and adaptive threading."""
    
    # Adaptive threading (new multi-database model)
    max_schema_threads: int = 0          # 0 = auto-detect
    max_table_workers: int = 0           # 0 = auto-detect
    max_db_connections: int = 0          # 0 = auto-detect
    
    batch_size: int = 5000
    max_violations_per_table: int = 0  # 0 = scan entire table
    skip_tables_under_rows: int = 0
    max_tables_per_schema: int = 0
    max_clob_size_mb: float = 10.0
    clob_chunk_size_kb: int = 64
    max_clob_read_iterations: int = 10000
    future_timeout_seconds: int = 300
    max_sample_rows_global: int = 100000
    idle_connection_timeout_seconds: int = 45  # Idle connection cleanup timeout (0=disabled)
    idle_semaphore_timeout_seconds: int = 60   # Idle semaphore holder cleanup timeout (0=disabled)
    
    # Adaptive timeout calculation parameters
    adaptive_timeout_rows_per_second: int = 100  # Conservative estimate: 100 rows/sec in worst case
    adaptive_timeout_safety_margin: float = 1.5  # 50% buffer for sorting/validation
    adaptive_timeout_min_seconds: int = 60       # Minimum timeout (seconds)
    adaptive_timeout_max_seconds: int = 3600     # Maximum timeout - cap at 1 hour
    chunking_timeout_threshold: int = 600        # Timeout threshold: activate chunking if exceeds this (seconds)
    chunking_row_threshold: int = 500000         # Row count threshold: activate chunking if exceeds this

    @field_validator('batch_size', 'max_table_workers', 'max_violations_per_table', 
                     'skip_tables_under_rows', 'max_tables_per_schema', 'clob_chunk_size_kb', 
                     'max_clob_read_iterations', 'future_timeout_seconds', 'max_sample_rows_global',
                     'max_schema_threads', 'max_db_connections',
                     'adaptive_timeout_rows_per_second', 'adaptive_timeout_min_seconds',
                     'adaptive_timeout_max_seconds', 'chunking_timeout_threshold',
                     'chunking_row_threshold', 'idle_connection_timeout_seconds',
                     'idle_semaphore_timeout_seconds')
    @classmethod
    def validate_non_negative(cls, v: int, info) -> int:
        if v < 0:
            raise ValueError(f"{info.field_name} must be non-negative, got {v}")
        return v

    @field_validator('max_clob_size_mb')
    @classmethod
    def validate_clob_size(cls, v: float) -> float:
        if v < 0:
            raise ValueError(f"max_clob_size_mb must be non-negative, got {v}")
        return v

    def get_effective_schema_threads(self, num_schemas: int) -> int:
        """Get effective schema threads: auto-detect if config is 0."""
        if self.max_schema_threads > 0:
            return self.max_schema_threads
        
        cpu_count = os.cpu_count() or 4
        return min(num_schemas, max(1, cpu_count // 2))
    
    def get_effective_table_workers(self) -> int:
        """Get effective table workers: auto-detect if config is 0."""
        if self.max_table_workers > 0:
            return self.max_table_workers
        
        cpu_count = os.cpu_count() or 4
        return max(1, cpu_count // 2)
    
    def get_effective_db_connections(self, max_schema_threads: int) -> int:
        """Get effective DB connections: auto-detect if config is 0."""
        if self.max_db_connections > 0:
            return self.max_db_connections
        
        # Reserve one connection for metadata queries
        return max_schema_threads + 1