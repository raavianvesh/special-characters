from typing import Any, Optional

from pydantic import BaseModel, model_validator, field_validator


class SamplingConfig(BaseModel):
    enabled: bool = True
    sample_percentage: int = 5
    sample_size: int = 100000

    @field_validator('sample_percentage')
    @classmethod
    def validate_sample_percentage(cls, v: int) -> int:
        """Validate sample_percentage is in valid Oracle SAMPLE() range."""
        if not 0 <= v <= 100:
            raise ValueError(f"sample_percentage must be between 0 and 100, got {v}")
        return v

    @field_validator('sample_size')
    @classmethod
    def validate_sample_size(cls, v: int) -> int:
        """Validate sample_size is non-negative."""
        if v < 0:
            raise ValueError(f"sample_size must be non-negative, got {v}")
        return v


class DryRunConfig(BaseModel):
    enabled: bool = True
    snippet_length: int = 3
    sample_limit_per_column: int = 5
    sampling: Optional[SamplingConfig] = SamplingConfig()
    classification_validation_sample_percentage: int = 1

    @field_validator('snippet_length', 'sample_limit_per_column', 'classification_validation_sample_percentage')
    @classmethod
    def validate_non_negative(cls, v: int, info) -> int:
        """Validate integer fields are non-negative."""
        if v < 0:
            raise ValueError(f"{info.field_name} must be non-negative, got {v}")
        return v
    
    @field_validator('classification_validation_sample_percentage')
    @classmethod
    def validate_classification_sample_percentage(cls, v: int) -> int:
        """Validate classification_validation_sample_percentage is in valid range (0-100)."""
        if not 0 <= v <= 100:
            raise ValueError(f"classification_validation_sample_percentage must be between 0 and 100, got {v}")
        return v

    @model_validator(mode="before")
    @classmethod
    def normalize_sampling_config(cls, data: Any) -> Any:  # type: ignore[override]
        if not isinstance(data, dict):
            return data
        
        # Get the dry_run enabled status (default to True if not specified)
        dry_run_enabled = data.get("enabled", True)
        
        # Handle flat format (old-style config)
        if "enable_sampling" in data or "sample_percentage" in data or "sample_size" in data:
            sampling_dict = {
                "enabled": dry_run_enabled,  # Force to match dry_run.enabled
                "sample_percentage": data.pop("sample_percentage", 5),
                "sample_size": data.pop("sample_size", 100000),
            }
            data.pop("enable_sampling", None)  # Remove if present
            data["sampling"] = sampling_dict
        
        # Handle nested format - ensure sampling.enabled matches dry_run.enabled
        elif "sampling" in data and isinstance(data["sampling"], dict):
            data["sampling"]["enabled"] = dry_run_enabled  # Force to match dry_run.enabled
        
        return data