"""Retry policy configuration model.

Defines Pydantic model for exponential backoff retry settings.
"""

from pydantic import BaseModel, Field


class RetryPolicyConfig(BaseModel):
    """Configuration for retry logic with exponential backoff.
    
    Attributes:
        base_delay: Initial delay in seconds between retries (default: 1.0)
        max_delay: Maximum delay in seconds between retries (default: 30.0)
        jitter_factor: Jitter factor to randomize delays (default: 0.25)
    """
    
    base_delay: float = Field(default=1.0, ge=0.1, le=10.0, description="Initial delay in seconds")
    max_delay: float = Field(default=30.0, ge=1.0, le=300.0, description="Maximum delay in seconds")
    jitter_factor: float = Field(default=0.25, ge=0.0, le=1.0, description="Jitter factor for randomization")
