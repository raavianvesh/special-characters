"""Display and formatting configuration model.

Defines Pydantic model for progress bar, logging, and output formatting.
"""

from pydantic import BaseModel, Field


class DisplayConfig(BaseModel):
    """Configuration for display, progress bars, and formatting options.
    
    Attributes:
        tqdm_mininterval: Progress bar minimum update interval (default: 0.1)
        tqdm_smoothing: Progress bar smoothing factor (default: 0.1)
        max_sample_violation_chars: Maximum unique violation characters to collect (default: 20)
        max_filename_length: Maximum filename length in characters (default: 200)
        max_file_extension_length: Maximum file extension length (default: 10)
        max_log_output_length: Maximum log output length (default: 500)
    """
    
    tqdm_mininterval: float = Field(default=0.1, ge=0.01, le=1.0, description="Progress bar update interval in seconds")
    tqdm_smoothing: float = Field(default=0.1, ge=0.0, le=1.0, description="Progress bar smoothing factor")
    max_sample_violation_chars: int = Field(default=20, ge=5, le=100, description="Max unique violation chars per column")
    max_filename_length: int = Field(default=200, ge=50, le=255, description="Maximum filename length in characters")
    max_file_extension_length: int = Field(default=10, ge=3, le=20, description="Maximum file extension length")
    max_log_output_length: int = Field(default=500, ge=100, le=5000, description="Maximum log output length")
