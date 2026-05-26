from pydantic import BaseModel, field_validator


class OutputConfig(BaseModel):
    output_dir: str = "validation_results"
    log_file: str = "validation.log"
    timezone: str = "local"
    min_free_space_gb: float = 1.0

    @field_validator('min_free_space_gb')
    @classmethod
    def validate_min_free_space(cls, v: float) -> float:
        """Validate min_free_space_gb is non-negative."""
        if v < 0:
            raise ValueError(f"min_free_space_gb must be non-negative, got {v}")
        return v