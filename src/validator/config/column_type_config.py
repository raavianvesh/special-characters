"""
Column Type Configuration Module.

This module defines Pydantic models for validating column type configurations
used in special character validation. Each column type specifies a set of
allowed characters that determine valid content for that field type.

Example:
    config = ColumnTypeConfig(
        allowed_chars="ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789 -/"
    )

See Also:
    - db_config.yaml: Configuration file where column types are defined
    - ColumnClassifier: Uses these configs to validate column data
"""

import re
from typing import Any, Dict, List, Optional

from pydantic import BaseModel, Field, field_validator, model_validator


class PatternDefinition(BaseModel):
    """Definition of a single regex pattern with pattern_id.
    
    Attributes:
        pattern: Regular expression pattern for validation.
        pattern_id: User-defined identifier for this pattern.
    """
    
    pattern: str = Field(
        ...,
        min_length=1,
        description="Regular expression pattern for validation",
    )
    
    pattern_id: str = Field(
        ...,
        min_length=1,
        description="User-defined identifier for this pattern",
    )
    
    @field_validator("pattern")
    @classmethod
    def validate_pattern(cls, v: str) -> str:
        """Ensure pattern is a valid regex."""
        if not v or not v.strip():
            raise ValueError("pattern cannot be empty")
        try:
            re.compile(v)
        except re.error as e:
            raise ValueError(f"Invalid regex pattern: {e}")
        return v
    
    @field_validator("pattern_id")
    @classmethod
    def validate_pattern_id(cls, v: str) -> str:
        """Ensure pattern_id is a valid identifier."""
        if not v or not v.strip():
            raise ValueError("pattern_id cannot be empty")
        if not re.match(r'^[a-zA-Z_][a-zA-Z0-9_]*$', v):
            raise ValueError(f"pattern_id '{v}' must be a valid identifier (alphanumeric and underscore)")
        return v


class ColumnTypeDefinition(BaseModel):
    """Definition of a single column type with its allowed characters and/or patterns.
    
    Supports two formats:
    1. Legacy: single allowed_chars string
    2. New: list of patterns with pattern_id
    
    Attributes:
        description: Human-readable description of this column type.
        allowed_chars: String containing all characters allowed for this type (legacy format).
        patterns: List of PatternDefinition with regex patterns and IDs (new format).
    """
    
    description: str = Field(
        default="",
        description="Human-readable description of this column type",
    )
    
    allowed_chars: Optional[str] = Field(
        default=None,
        description="Characters allowed for this column type (legacy format)",
    )
    
    patterns: Optional[List[PatternDefinition]] = Field(
        default=None,
        description="List of regex patterns with IDs (new format)",
    )
    
    @model_validator(mode="after")
    def validate_has_patterns_or_chars(self) -> "ColumnTypeDefinition":
        """Ensure either allowed_chars or patterns is provided."""
        if not self.allowed_chars and not self.patterns:
            raise ValueError("Either 'allowed_chars' or 'patterns' must be provided")
        if self.allowed_chars and not self.allowed_chars.strip():
            raise ValueError("allowed_chars cannot be empty string")
        return self
    
    @field_validator("allowed_chars")
    @classmethod
    def validate_allowed_chars(cls, v: Optional[str]) -> Optional[str]:
        """Ensure allowed_chars is not empty when provided."""
        if v is not None and (not v or not v.strip()):
            raise ValueError("allowed_chars cannot be empty")
        return v


class ClassificationConfig(BaseModel):
    """Configuration for column classification behavior.
    
    Attributes:
        default_type: Type to use when column has no explicit classification.
        normalize_case: Whether to normalize classification keys to uppercase.
        warn_on_unclassified: Whether to log warning when using default type.
        use_ai: Whether to use AI-based classification via GitHub Copilot SDK.
        ai_validation_sample_rows: Number of sample rows to validate AI classification.
    """
    
    default_type: str = Field(
        default="superset",
        description="Type to use when column has no classification",
    )
    normalize_case: bool = Field(
        default=True,
        description="Whether to normalize classification keys to uppercase",
    )
    warn_on_unclassified: bool = Field(
        default=True,
        description="Log warning when column uses default type",
    )
    use_ai: bool = Field(
        default=False,
        description="Use AI-based classification via GitHub Copilot SDK",
    )
    ai_validation_sample_rows: int = Field(
        default=10,
        ge=0,
        description="Number of sample rows to validate AI classification (0 = skip validation)",
    )


class ExtractionConfig(BaseModel):
    """Configuration for metadata extraction (dry-run mode).
    
    Attributes:
        include_row_count: Whether to include row count in metadata.
        include_sample_data: Whether to include sample data values.
        sample_size: Number of sample rows per column.
        classification_mode: How to handle existing classifications ('merge' or 'overwrite').
        redact_sensitive_patterns: Whether to redact PII/PHI in samples.
        sensitive_patterns: Patterns for sensitive data redaction.
    """
    
    include_row_count: bool = Field(
        default=True,
        description="Include row count in metadata files",
    )
    include_sample_data: bool = Field(
        default=False,
        description="Include sample data values in metadata",
    )
    sample_size: int = Field(
        default=5,
        ge=1,
        le=100,
        description="Number of sample rows per column",
    )
    classification_mode: str = Field(
        default="merge",
        pattern="^(merge|overwrite)$",
        description="How to handle existing classifications",
    )
    redact_sensitive_patterns: bool = Field(
        default=True,
        description="Whether to redact PII/PHI in samples",
    )
    sensitive_patterns: Optional[List[Dict[str, str]]] = Field(
        default=None,
        description="Patterns for sensitive data redaction",
    )
    
    @field_validator("sensitive_patterns")
    @classmethod
    def validate_sensitive_patterns(cls, v: Optional[List[Dict[str, str]]]) -> Optional[List[Dict[str, str]]]:
        """Validate that all sensitive patterns compile as valid regex."""
        if v is None:
            return v
        for idx, pattern_dict in enumerate(v):
            if "pattern" in pattern_dict:
                try:
                    re.compile(pattern_dict["pattern"])
                except re.error as e:
                    raise ValueError(
                        f"sensitive_patterns[{idx}]: Invalid regex pattern '{pattern_dict['pattern']}': {e}"
                    )
        return v


class ValidationBehaviorConfig(BaseModel):
    """Configuration for validation behavior during column-type validation.
    
    Controls validation behavior like whitespace handling and Unicode normalization.
    
    Attributes:
        allowed_whitespace: Whitespace characters to allow (in addition to space).
        normalize_unicode: Whether to normalize Unicode to NFC form.
    """
    
    allowed_whitespace: List[str] = Field(
        default_factory=lambda: ["\t", "\n", "\r"],
        description="Whitespace characters to allow",
    )
    normalize_unicode: bool = Field(
        default=True,
        description="Whether to normalize Unicode to NFC form",
    )


class ColumnTypeConfig(BaseModel):
    """Complete configuration for column type validation.
    
    This is the top-level configuration model that aggregates all
    column type related settings.
    
    Attributes:
        column_types: Mapping of type names to their definitions.
        classification_patterns: Patterns for auto-classifying columns by name.
        classification_exclude_patterns: Patterns to exclude from classification.
        classification: Classification behavior settings.
        column_classifications: Explicit column type mappings.
        extraction: Metadata extraction settings.
        validation: Validation behavior settings.
    """
    
    column_types: Dict[str, ColumnTypeDefinition] = Field(
        default_factory=dict,
        description="Column type definitions with allowed characters",
    )
    classification_patterns: Dict[str, List[str]] = Field(
        default_factory=dict,
        description="Patterns for auto-classifying columns by name",
    )
    classification_exclude_patterns: Dict[str, List[str]] = Field(
        default_factory=dict,
        description="Patterns to exclude from each type",
    )
    classification: ClassificationConfig = Field(
        default_factory=ClassificationConfig,
        description="Classification behavior settings",
    )
    # Supports nested structure (recommended):
    #   SCHEMA:
    #     TABLE_NAME:
    #       COLUMN_NAME: type
    # Or flat structure (alternative):
    #   "SCHEMA.TABLE.COLUMN": type
    column_classifications: Dict[str, Any] = Field(
        default_factory=dict,
        description="Explicit column to type mappings (nested or flat format)",
    )
    extraction: ExtractionConfig = Field(
        default_factory=ExtractionConfig,
        description="Metadata extraction settings",
    )
    validation: ValidationBehaviorConfig = Field(
        default_factory=ValidationBehaviorConfig,
        description="Validation behavior settings",
    )
    
    @field_validator("column_classifications")
    @classmethod
    def validate_classifications(cls, v: Dict[str, Any]) -> Dict[str, Any]:
        """Validate column classification entries.
        
        Supports two formats:
        1. Nested: SCHEMA -> TABLE -> COLUMN -> type
        2. Flat: "SCHEMA.TABLE.COLUMN" -> type
        """
        def validate_nested(data: Dict, path: str = "") -> None:
            for key, value in data.items():
                current_path = f"{path}.{key}" if path else key
                if isinstance(value, dict):
                    # Could be TABLE level or COLUMN level dict
                    validate_nested(value, current_path)
                elif isinstance(value, str):
                    # This is a leaf value (type)
                    # If flat format, validate key format
                    if not path:  # Top-level key with string value = flat format
                        parts = key.split(".")
                        if len(parts) != 3:
                            raise ValueError(
                                f"Flat format key '{key}' must be in format SCHEMA.TABLE.COLUMN"
                            )
                else:
                    raise ValueError(
                        f"Invalid value type at '{current_path}': expected str or dict, got {type(value).__name__}"
                    )
        
        validate_nested(v)
        return v
    
    @field_validator("classification_patterns", "classification_exclude_patterns")
    @classmethod
    def validate_pattern_dicts(cls, v: Dict[str, List[str]]) -> Dict[str, List[str]]:
        """Validate that classification patterns are valid fnmatch patterns."""
        for type_name, patterns in v.items():
            if not isinstance(patterns, list):
                raise ValueError(
                    f"Pattern list for type '{type_name}' must be a list, got {type(patterns).__name__}"
                )
            for pattern in patterns:
                if not isinstance(pattern, str):
                    raise ValueError(
                        f"Pattern in type '{type_name}' must be string, got {type(pattern).__name__}"
                    )
        return v
    
    @model_validator(mode="after")
    def validate_type_references(self) -> "ColumnTypeConfig":
        """Validate that all classification types exist in column_types.
        
        This checks:
        - column_classifications values reference existing types
        - default_type exists in column_types
        - classification_patterns keys reference existing types
        - classification_exclude_patterns keys reference existing types
        """
        valid_types = set(self.column_types.keys())
        
        # Check default_type exists
        if self.classification.default_type not in valid_types:
            raise ValueError(
                f"classification.default_type '{self.classification.default_type}' "
                f"not found in column_types. Available types: {sorted(valid_types)}"
            )
        
        # Check column_classifications values are valid types
        for key, type_name in self.column_classifications.items():
            if type_name not in valid_types:
                raise ValueError(
                    f"column_classifications['{key}'] references type '{type_name}' "
                    f"which is not defined in column_types. Available types: {sorted(valid_types)}"
                )
        
        # Check classification_patterns keys are valid types
        for type_name in self.classification_patterns.keys():
            if type_name not in valid_types:
                raise ValueError(
                    f"classification_patterns key '{type_name}' is not defined in column_types. "
                    f"Available types: {sorted(valid_types)}"
                )
        
        # Check classification_exclude_patterns keys are valid types
        for type_name in self.classification_exclude_patterns.keys():
            if type_name not in valid_types:
                raise ValueError(
                    f"classification_exclude_patterns key '{type_name}' is not defined in column_types. "
                    f"Available types: {sorted(valid_types)}"
                )
        
        return self
    
    def get_allowed_chars(self, type_name: str) -> Optional[str]:
        """Get allowed characters for a column type.
        
        Args:
            type_name: Name of the column type.
        
        Returns:
            String of allowed characters, or None if type not found.
        """
        if type_name in self.column_types:
            return self.column_types[type_name].allowed_chars
        return None
    
    def get_type_names(self) -> List[str]:
        """Get list of all defined column type names.
        
        Returns:
            List of type names (e.g., ['person_name', 'email', 'address']).
        """
        return list(self.column_types.keys())
    
    def is_valid_type(self, type_name: str) -> bool:
        """Check if a type name is valid.
        
        Args:
            type_name: Name to check.
        
        Returns:
            True if type is defined, False otherwise.
        """
        return type_name in self.column_types


# Default column type definitions based on VBMS-Core documentation
DEFAULT_COLUMN_TYPES: Dict[str, ColumnTypeDefinition] = {
    "person_name": ColumnTypeDefinition(
        allowed_chars="ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789 -/"
    ),
    "address": ColumnTypeDefinition(
        allowed_chars="ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789 '+#@%&()-_:,./"
    ),
    "email": ColumnTypeDefinition(
        allowed_chars="ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789 `'~=+{}#^*!@$%&-_|./"
    ),
    "file_name": ColumnTypeDefinition(
        allowed_chars="ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789 `'~=+[]{}#^@$&()-_;."
    ),
    "general": ColumnTypeDefinition(
        allowed_chars="ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789 `'~=+[]{}#^*<>\\!"
    ),
    "superset": ColumnTypeDefinition(
        allowed_chars='ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789 `\'~=+[]{}#^*<>\\!@$%&()-_|;:",./?"'
    ),
}
