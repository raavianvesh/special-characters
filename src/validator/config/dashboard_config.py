"""Dashboard configuration model.

Defines Pydantic model for dashboard settings with validation.
"""

from pydantic import BaseModel, Field, field_validator


class DashboardConfig(BaseModel):
    """Configuration for the validation results dashboard.
    
    Attributes:
        host: Host to bind dashboard server to (default: "0.0.0.0" for all interfaces)
        port: Port to run dashboard server on (default: 5000, valid range: 1-65535)
        csv_polling_interval: Interval in seconds to poll CSV files for updates (default: 30s, max: 300s)
    """
    
    host: str = Field(default="0.0.0.0", description="Dashboard server host")
    port: int = Field(default=5000, ge=1, le=65535, description="Dashboard server port (1-65535)")
    csv_polling_interval: int = Field(
        default=30,
        ge=1,
        le=300,
        description="CSV polling interval in seconds (1-300, default: 30)"
    )
    
    @field_validator('host')
    @classmethod
    def validate_host(cls, v: str) -> str:
        """Validate host is not empty."""
        if not v or not isinstance(v, str):
            raise ValueError("Host must be a non-empty string")
        return v
