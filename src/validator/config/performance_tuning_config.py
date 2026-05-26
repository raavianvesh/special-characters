"""Performance tuning configuration model.

Defines Pydantic model for database query and processing parameters.
"""

from pydantic import BaseModel, Field


class PerformanceTuningConfig(BaseModel):
    """Configuration for performance-related database processing parameters.
    
    Attributes:
        batch_size: Batch size for database queries in rows (default: 5000)
        max_clob_size_mb: Maximum CLOB size to read in MB (default: 10.0)
        clob_chunk_size_kb: Chunk size for CLOB streaming in KB (default: 64)
        max_clob_read_iterations: Maximum iterations for CLOB reading (default: 10000)
        max_sample_rows_global: Maximum global sample rows across all tables (default: 100000)
        state_update_frequency: Frequency of state updates during processing (default: 1000)
        idle_connection_timeout_seconds: Timeout for idle database connections (default: 45)
        idle_semaphore_timeout_seconds: Timeout for idle semaphore holders (default: 60)
    """
    
    batch_size: int = Field(default=5000, ge=100, le=50000, description="Database query batch size in rows")
    max_clob_size_mb: float = Field(default=10.0, ge=1.0, le=1000.0, description="Maximum CLOB size to read in MB")
    clob_chunk_size_kb: int = Field(default=64, ge=8, le=512, description="Chunk size for CLOB streaming in KB")
    max_clob_read_iterations: int = Field(default=10000, ge=1000, le=100000, description="Maximum CLOB read iterations")
    max_sample_rows_global: int = Field(default=100000, ge=1000, le=1000000, description="Maximum global sample rows")
    state_update_frequency: int = Field(default=1000, ge=100, le=10000, description="State update frequency in rows")
    idle_connection_timeout_seconds: int = Field(default=45, ge=0, le=600, description="Timeout for idle database connections in seconds (0=disabled)")
    idle_semaphore_timeout_seconds: int = Field(default=60, ge=0, le=600, description="Timeout for idle semaphore holders in seconds (0=disabled)")
