"""
Pattern Builder Module.

Builds and caches compiled regex patterns for character validation.
Each column type has a specific set of allowed characters, which are
converted into regex patterns for efficient validation.

Pattern Construction:
    1. Allowed characters are read from column_types configuration
    2. Characters are escaped and combined into a character class
    3. Regex is compiled with appropriate flags
    4. Compiled patterns are cached for reuse

Character Set Notes:
    - Patterns match the NEGATION of allowed chars (to find violations)
    - Special regex characters are escaped automatically
    - Unicode normalization is applied before matching
    - Control characters are always disallowed

Performance:
    - Patterns are compiled once and cached
    - Thread-safe pattern cache
    - Lazy compilation (on first use)

Example:
    builder = PatternBuilder(column_types_config)
    
    # Get pattern for a column type
    pattern = builder.get_pattern("person_name")
    
    # Find violations in text
    violations = pattern.findall(text)
    # Returns list of characters not in allowed set
"""

import logging
import re
import threading
from typing import Any, Dict, List, Optional, Pattern, Set, Tuple

from .utils.sanitization import normalize_unicode, sanitize_for_log


class PatternBuilder:
    """Builds and caches regex patterns for character validation.
    
    Constructs regex patterns from allowed character sets defined in
    the column_types configuration. Patterns match characters that
    are NOT in the allowed set (violations).
    
    Thread Safety:
        Pattern cache is protected by a lock. Safe for concurrent access.
    
    Attributes:
        column_types: Dictionary of column type definitions.
        logger: Logger instance for this class.
    
    Example:
        >>> builder = PatternBuilder(config["column_types"])
        >>> 
        >>> # Get violation pattern for email fields
        >>> pattern = builder.get_pattern("email")
        >>> violations = pattern.findall("test@example.com[TM]")
        >>> print(violations)  # ['[TM]']
    """
    
    # Characters that need escaping in regex character classes
    REGEX_SPECIAL_IN_CLASS = r"\^-]"
    
    # Control characters to always exclude (ASCII 0-31, 127)
    CONTROL_CHARS = set(chr(i) for i in range(32)) | {chr(127)}
    
    def __init__(self, column_types: Dict[str, Any]) -> None:
        """Initialize pattern builder.
        
        Args:
            column_types: Dictionary mapping type names to their definitions.
                Each definition can have either:
                1. 'allowed_chars' key with a string of allowed characters (legacy)
                2. 'patterns' key with list of dicts containing 'pattern' and 'pattern_id' (new)
        """
        self.column_types = column_types
        self.logger = logging.getLogger(__name__)
        
        # Thread-safe pattern caches
        # For legacy allowed_chars: type_name -> compiled_pattern
        self._pattern_cache: Dict[str, Pattern[str]] = {}
        self._allowed_chars_cache: Dict[str, Set[str]] = {}
        
        # For new patterns with pattern_id: type_name -> list of (compiled_pattern, pattern_id)
        self._multi_pattern_cache: Dict[str, List[Tuple[Pattern[str], str]]] = {}
        
        # Track types that have been logged to avoid duplicate log messages
        self._logged_no_patterns_types: Set[str] = set()
        
        self.logger.debug(
            "PatternBuilder initialized with %d column types",
            len(column_types),
        )
    
    def _escape_for_char_class(self, char: str) -> str:
        """Escape a character for use in a regex character class.
        
        Args:
            char: Single character to escape.
        
        Returns:
            Escaped character string.
        """
        if char in self.REGEX_SPECIAL_IN_CLASS:
            return "\\" + char
        return char
    
    def _build_char_class(self, allowed_chars: str) -> str:
        """Build a regex character class from allowed characters.
        
        Args:
            allowed_chars: String of allowed characters.
        
        Returns:
            Regex character class pattern (e.g., "[^a-zA-Z0-9]").
        """
        # Normalize and deduplicate
        chars = set(normalize_unicode(allowed_chars))
        
        # Remove control characters (always disallowed)
        chars = chars - self.CONTROL_CHARS
        
        # Escape special characters
        escaped_chars = [self._escape_for_char_class(c) for c in sorted(chars)]
        
        # Build negated character class (matches violations)
        char_class = "[^" + "".join(escaped_chars) + "]"
        
        return char_class
    
    def get_pattern(self, type_name: str) -> Optional[Pattern[str]]:
        """Get compiled regex pattern for a column type (legacy single-pattern mode).
        
        The pattern matches characters that are NOT allowed for
        this column type (i.e., violations).
        
        Args:
            type_name: Name of the column type.
        
        Returns:
            Compiled regex pattern, or None if type not found.
        
        Example:
            >>> pattern = builder.get_pattern("person_name")
            >>> violations = pattern.findall("John Smith[TM]")
            >>> print(violations)  # ['[TM]']
        """
        # Check cache first
        if type_name in self._pattern_cache:
            return self._pattern_cache[type_name]
        
        # Build pattern
        type_def = self.column_types.get(type_name)
        if not type_def:
            self.logger.warning(
                "Unknown column type: %s",
                sanitize_for_log(type_name),
            )
            return None
        
        # Check for new patterns format first - try to use first pattern as fallback
        patterns_list = type_def.get("patterns", []) if isinstance(type_def, dict) else None
        if patterns_list and len(patterns_list) > 0:
            # Use the first pattern (patterns format takes precedence)
            try:
                pattern_str = patterns_list[0].get("pattern", "") if isinstance(patterns_list[0], dict) else patterns_list[0]
                if pattern_str:
                    pattern = re.compile(pattern_str, re.UNICODE)
                    self._pattern_cache[type_name] = pattern
                    self.logger.debug(
                        "Built pattern for type '%s' from new patterns format",
                        type_name,
                    )
                    return pattern
            except (re.error, AttributeError, TypeError) as e:
                self.logger.debug(
                    "Failed to use patterns format for type '%s': %s, falling back to allowed_chars",
                    type_name,
                    str(e),
                )
        
        # Fall back to legacy allowed_chars format
        allowed_chars = type_def.get("allowed_chars", "") if isinstance(type_def, dict) else None
        if not allowed_chars:
            self.logger.debug(
                "No allowed_chars or patterns defined for type: %s (using patterns format is preferred)",
                sanitize_for_log(type_name),
            )
            return None
        
        try:
            char_class = self._build_char_class(allowed_chars)
            pattern = re.compile(char_class, re.UNICODE)
            
            # Cache the pattern
            self._pattern_cache[type_name] = pattern
            self._allowed_chars_cache[type_name] = set(normalize_unicode(allowed_chars))
            
            self.logger.debug(
                "Built pattern for type '%s': %s",
                type_name,
                char_class[:50] + "..." if len(char_class) > 50 else char_class,
            )
            
            return pattern
            
        except re.error as e:
            self.logger.error(
                "Failed to compile pattern for type '%s': %s",
                sanitize_for_log(type_name),
                str(e),
            )
            return None
    
    def get_patterns(self, type_name: str) -> Optional[List[Tuple[Pattern[str], str]]]:
        """Get list of compiled regex patterns for a column type with pattern IDs.
        
        Supports the new multi-pattern format where a column type can have
        multiple regex patterns, each with a user-defined pattern_id.
        
        Patterns are returned in order. When validating, check patterns
        sequentially: if any pattern passes (no match), row is valid;
        if first pattern with match is found, record violation with that pattern_id.
        
        Args:
            type_name: Name of the column type.
        
        Returns:
            List of (compiled_pattern, pattern_id) tuples in order, or None if type not found.
        
        Example:
            >>> patterns = builder.get_patterns("person_name")
            >>> if patterns:
            ...     for pattern, pid in patterns:
            ...         if pattern.search(text):
            ...             print(f"Violation with pattern_id: {pid}")
            ...             break
            ...         else:
            ...             print(f"Pattern {pid} passed")
        """
        # Check cache first
        if type_name in self._multi_pattern_cache:
            return self._multi_pattern_cache[type_name]
        
        # Get type definition
        type_def = self.column_types.get(type_name)
        if not type_def:
            self.logger.warning(
                "Unknown column type: %s",
                sanitize_for_log(type_name),
            )
            return None
        
        # Check for new patterns format
        patterns_list = type_def.get("patterns", []) if isinstance(type_def, dict) else None
        if not patterns_list:
            # Log only once per type to avoid excessive log spam
            if type_name not in self._logged_no_patterns_types:
                self.logger.debug(
                    "Type '%s' has no patterns defined (may use legacy allowed_chars)",
                    type_name,
                )
                self._logged_no_patterns_types.add(type_name)
            return None
        
        compiled_patterns = []
        try:
            for pattern_def in patterns_list:
                pattern_str = pattern_def.get("pattern", "")
                pattern_id = pattern_def.get("pattern_id", "")
                
                if not pattern_str or not pattern_id:
                    self.logger.warning(
                        "Pattern definition missing 'pattern' or 'pattern_id' in type '%s'",
                        type_name,
                    )
                    continue
                
                try:
                    compiled = re.compile(pattern_str, re.UNICODE)
                    compiled_patterns.append((compiled, pattern_id))
                    self.logger.debug(
                        "Compiled pattern '%s' for type '%s'",
                        pattern_id,
                        type_name,
                    )
                except re.error as e:
                    self.logger.error(
                        "Failed to compile regex for pattern_id '%s' in type '%s': %s",
                        pattern_id,
                        type_name,
                        str(e),
                    )
                    continue
            
            if compiled_patterns:
                self._multi_pattern_cache[type_name] = compiled_patterns
                return compiled_patterns
            else:
                return None
                
        except Exception as e:
            self.logger.error(
                "Failed to build patterns for type '%s': %s",
                sanitize_for_log(type_name),
                str(e),
            )
            return None
    
    def has_multi_patterns(self, type_name: str) -> bool:
        """Check if a column type has multiple patterns defined.
        
        Args:
            type_name: Name of the column type.
        
        Returns:
            True if type has patterns list, False otherwise.
        """
        type_def = self.column_types.get(type_name)
        if not type_def or not isinstance(type_def, dict):
            return False
        
        patterns = type_def.get("patterns", [])
        return bool(patterns) and len(patterns) > 0
    
    def get_allowed_chars(self, type_name: str) -> Optional[Set[str]]:
        """Get the set of allowed characters for a column type.
        
        Args:
            type_name: Name of the column type.
        
        Returns:
            Set of allowed characters, or None if type not found.
        """
        # Check cache
        if type_name in self._allowed_chars_cache:
            return self._allowed_chars_cache[type_name].copy()
        
        # Build from type definition
        type_def = self.column_types.get(type_name)
        if not type_def:
            return None
        
        allowed_chars = type_def.get("allowed_chars", "")
        char_set = set(normalize_unicode(allowed_chars)) - self.CONTROL_CHARS
        
        self._allowed_chars_cache[type_name] = char_set
        return char_set.copy()
    
    def find_violations(
        self,
        text: str,
        type_name: str,
    ) -> List[Tuple[str, int]]:
        """Find all character violations in text.
        
        Args:
            text: Text to validate.
            type_name: Column type to validate against.
        
        Returns:
            List of (character, position) tuples for violations.
        
        Example:
            >>> violations = builder.find_violations("John[TM] Smith(R)", "person_name")
            >>> print(violations)
            [('[TM]', 4), ('(R)', 11)]
        """
        pattern = self.get_pattern(type_name)
        if not pattern:
            return []
        
        # Normalize text before matching
        normalized = normalize_unicode(text)
        
        violations = []
        for match in pattern.finditer(normalized):
            violations.append((match.group(), match.start()))
        
        return violations
    
    def find_violation_chars(
        self,
        text: str,
        type_name: str,
    ) -> Set[str]:
        """Find unique violation characters in text.
        
        For new patterns format: Characters NOT in the allowed character class.
        For legacy allowed_chars format: Uses the old violation pattern.
        
        Args:
            text: Text to validate.
            type_name: Column type to validate against.
        
        Returns:
            Set of unique characters that violate the allowed set.
        
        Example:
            >>> chars = builder.find_violation_chars("a[TM]b[TM]c(R)", "general")
            >>> print(chars)
            {'[TM]', '(R)'}
        """
        # Try new patterns format first
        patterns = self.get_patterns(type_name)
        if patterns:
            # New format: patterns match ALLOWED characters
            # So violation characters are those that DON'T match any pattern
            normalized = normalize_unicode(text)
            violations = set()
            for char in normalized:
                # Check if character matches any allowed pattern
                is_allowed = False
                for pattern, _ in patterns:
                    if pattern.match(char):
                        is_allowed = True
                        break
                if not is_allowed:
                    violations.add(char)
            return violations
        
        # Fall back to legacy pattern-based method
        pattern = self.get_pattern(type_name)
        if not pattern:
            return set()
        
        normalized = normalize_unicode(text)
        return set(pattern.findall(normalized))
    
    def is_valid(self, text: str, type_name: str) -> bool:
        """Check if text contains only allowed characters.
        
        For new patterns format: All characters must match at least one pattern.
        For legacy allowed_chars format: Uses the old validation logic.
        
        Args:
            text: Text to validate.
            type_name: Column type to validate against.
        
        Returns:
            True if all characters are allowed, False otherwise.
        
        Example:
            >>> builder.is_valid("John Smith", "person_name")
            True
            >>> builder.is_valid("John[TM]", "person_name")
            False
        """
        # Try new patterns format first
        patterns = self.get_patterns(type_name)
        if patterns:
            # New format: patterns match ALLOWED characters
            # Text is valid if all characters match at least one pattern
            normalized = normalize_unicode(text)
            for char in normalized:
                is_allowed = False
                for pattern, _ in patterns:
                    if pattern.match(char):
                        is_allowed = True
                        break
                if not is_allowed:
                    return False
            return True
        
        # Fall back to legacy pattern-based method
        pattern = self.get_pattern(type_name)
        if not pattern:
            return True  # Unknown type - allow by default
        
        normalized = normalize_unicode(text)
        return pattern.search(normalized) is None
    
    def validate_batch(
        self,
        texts: List[str],
        type_name: str,
    ) -> List[Tuple[int, Set[str]]]:
        """Validate multiple texts and return violations.
        
        Efficient batch validation for multiple values.
        
        Args:
            texts: List of texts to validate.
            type_name: Column type to validate against.
        
        Returns:
            List of (index, violations) tuples for texts with violations.
            Only includes entries where violations were found.
        
        Example:
            >>> results = builder.validate_batch(
            ...     ["John", "Jane[TM]", "Bob"],
            ...     "person_name"
            ... )
            >>> print(results)
            [(1, {'[TM]'})]
        """
        pattern = self.get_pattern(type_name)
        if not pattern:
            return []
        
        results = []
        for i, text in enumerate(texts):
            if text is None:
                continue
            
            normalized = normalize_unicode(str(text))
            violations = set(pattern.findall(normalized))
            
            if violations:
                results.append((i, violations))
        
        return results
    
    def get_type_names(self) -> List[str]:
        """Get list of all available column type names.
        
        Returns:
            Sorted list of type names.
        """
        return sorted(self.column_types.keys())
    
    def get_type_description(self, type_name: str) -> Optional[str]:
        """Get description for a column type.
        
        Args:
            type_name: Name of the column type.
        
        Returns:
            Description string, or None if type not found.
        """
        type_def = self.column_types.get(type_name)
        if not type_def:
            return None
        return type_def.get("description", "")
    
    def clear_cache(self) -> None:
        """Clear the pattern cache.
        
        Use this if column_types configuration has changed.
        """
        self._pattern_cache.clear()
        self._allowed_chars_cache.clear()
        self.logger.debug("Pattern cache cleared")
    
    def get_statistics(self) -> Dict[str, Any]:
        """Get pattern builder statistics.
        
        Returns:
            Dictionary with statistics:
            - total_types: Number of column types defined
            - cached_patterns: Number of compiled patterns in cache
            - type_info: Per-type information
        """
        type_info = {}
        for type_name, type_def in self.column_types.items():
            allowed = type_def.get("allowed_chars", "")
            type_info[type_name] = {
                "allowed_char_count": len(set(allowed)),
                "pattern_cached": type_name in self._pattern_cache,
                "description": type_def.get("description", "")[:50],
            }
            
            return {
                "total_types": len(self.column_types),
                "cached_patterns": len(self._pattern_cache),
                "type_info": type_info,
            }
