"""Consolidated configuration state management.

Consolidates all configuration into single ConfigState object to eliminate
scattered config references across multiple class attributes.

Single source of truth for all configuration values, making it easy to:
- Understand current config state
- Compare configurations
- Implement rollback capability
- Track configuration changes
- Dump config for debugging
"""

import hashlib
import json
from dataclasses import dataclass, field, asdict
from datetime import datetime
from typing import Any, Dict, List, Optional, Tuple


@dataclass
class ConfigState:
    """Complete configuration state for the validator.
    
    Single consolidated object containing all configuration values.
    Immutable per version (use create_new_version for updates).
    
    Attributes:
        # Database Configuration
        database_schemas: List of schema names to validate
        
        # Performance Configuration  
        max_schema_threads: Number of parallel schema processors
        max_table_workers: Number of parallel table processors per schema
        max_db_connections: Semaphore limit for database connections
        batch_size: Query batch size in rows
        future_timeout_seconds: Global default timeout for tables
        max_violations_per_table: Max violations per table (0 = all)
        max_tables_per_schema: Max tables per schema (0 = all)
        
        # Hot-Reload Parameters
        abort_check_frequency: Rows between checking for hot-reload (HOT-RELOADABLE)
        
        # Filtering Configuration (dict of schema -> filters)
        filtering_config: Per-schema table/column include/exclude patterns
        
        # Column Types Configuration
        column_types_config: Column type definitions and patterns
        
        # Performance Tuning Configuration
        performance_tuning_config: Advanced tuning parameters
        
        # Full Configuration Reference
        full_config: Complete raw YAML configuration dict
        
        # Metadata
        timestamp: When this config state was created
        config_hash: SHA256 hash of full config for change detection
        version: Config version number for migrations
        
    Thread Safety:
        Immutable after creation. Use create_new_version() to create new instances.
        Safe to pass between threads without locks.
    """
    
    # Database & Schemas
    database_schemas: List[str] = field(default_factory=list)
    
    # Performance
    max_schema_threads: int = 1
    max_table_workers: int = 1
    max_db_connections: int = 1
    batch_size: int = 5000
    future_timeout_seconds: int = 300
    max_violations_per_table: int = 0
    max_tables_per_schema: int = 0
    
    # Hot-Reload (only HOT-RELOADABLE params)
    abort_check_frequency: int = 100
    
    # Configuration Dicts
    filtering_config: Dict[str, Any] = field(default_factory=dict)
    column_types_config: Dict[str, Any] = field(default_factory=dict)
    performance_tuning_config: Dict[str, Any] = field(default_factory=dict)
    
    # Full config for reference
    full_config: Dict[str, Any] = field(default_factory=dict)
    
    # Metadata
    timestamp: datetime = field(default_factory=datetime.utcnow)
    config_hash: str = ""
    version: int = 1
    
    def __post_init__(self):
        """Calculate config hash after initialization."""
        if not self.config_hash and self.full_config:
            self.config_hash = self._calculate_hash()
    
    def _calculate_hash(self) -> str:
        """Calculate SHA256 hash of full configuration.
        
        Returns:
            Hex digest of configuration hash
        """
        config_str = json.dumps(self.full_config, sort_keys=True, default=str)
        return hashlib.sha256(config_str.encode()).hexdigest()[:16]
    
    def to_dict(self) -> Dict[str, Any]:
        """Convert to dictionary for serialization.
        
        Returns:
            Dict representation of config state
        """
        data = asdict(self)
        data['timestamp'] = self.timestamp.isoformat()
        return data
    
    def compare_with(self, other: 'ConfigState') -> Dict[str, Tuple[Any, Any]]:
        """Compare this config with another, returning differences.
        
        Args:
            other: Another ConfigState to compare with
            
        Returns:
            Dict of {field_name: (old_value, new_value)} for changed fields
        """
        if not isinstance(other, ConfigState):
            raise TypeError(f"Cannot compare ConfigState with {type(other)}")
        
        differences = {}
        
        # Compare scalar values
        for field_name in ['max_schema_threads', 'max_table_workers', 'max_db_connections',
                          'batch_size', 'future_timeout_seconds', 'max_violations_per_table',
                          'max_tables_per_schema', 'abort_check_frequency', 'version']:
            old_val = getattr(self, field_name)
            new_val = getattr(other, field_name)
            if old_val != new_val:
                differences[field_name] = (old_val, new_val)
        
        # Compare lists
        if self.database_schemas != other.database_schemas:
            differences['database_schemas'] = (self.database_schemas, other.database_schemas)
        
        # Compare dict configs (just track if changed, not individual keys)
        if self.filtering_config != other.filtering_config:
            differences['filtering_config'] = ("changed", "changed")
        if self.column_types_config != other.column_types_config:
            differences['column_types_config'] = ("changed", "changed")
        if self.performance_tuning_config != other.performance_tuning_config:
            differences['performance_tuning_config'] = ("changed", "changed")
        
        return differences
    
    def is_hot_reload_safe(self, new_state: 'ConfigState') -> bool:
        """Check if changes from new_state can be safely hot-reloaded.
        
        Hot-reloadable parameters:
        - abort_check_frequency (only changes behavior, not structure)
        - filtering_config (table/column patterns)
        - column_types_config (type patterns)
        
        NOT hot-reloadable (require restart):
        - max_schema_threads, max_table_workers (ThreadPoolExecutor immutable)
        - batch_size (immutable after thread startup)
        - max_db_connections (Semaphore immutable)
        
        Args:
            new_state: ConfigState with potential changes
            
        Returns:
            True if all changes are hot-reloadable, False if restart required
        """
        # These changes require restart
        restart_required_params = [
            'max_schema_threads', 'max_table_workers', 'max_db_connections',
            'batch_size', 'future_timeout_seconds', 'max_violations_per_table',
            'max_tables_per_schema', 'database_schemas', 'version'
        ]
        
        for param in restart_required_params:
            if getattr(self, param) != getattr(new_state, param):
                return False
        
        # Filtering, column types, and abort_check_frequency can be hot-reloaded
        return True
    
    def get_hot_reloadable_changes(self, new_state: 'ConfigState') -> Dict[str, Any]:
        """Extract hot-reloadable changes from new configuration.
        
        Args:
            new_state: ConfigState with potential changes
            
        Returns:
            Dict with only hot-reloadable changes (empty if none)
        """
        changes = {}
        
        # Hot-reloadable parameters
        if self.abort_check_frequency != new_state.abort_check_frequency:
            changes['abort_check_frequency'] = new_state.abort_check_frequency
        
        if self.filtering_config != new_state.filtering_config:
            changes['filtering_config'] = new_state.filtering_config
        
        if self.column_types_config != new_state.column_types_config:
            changes['column_types_config'] = new_state.column_types_config
        
        if self.performance_tuning_config != new_state.performance_tuning_config:
            changes['performance_tuning_config'] = new_state.performance_tuning_config
        
        return changes


class ConfigStateManager:
    """Manages configuration state versioning and rollback.
    
    Keeps current config and limited history for rollback capability.
    Thread-safe for accessing current state (no mutations after publish).
    
    Attributes:
        current: Current active configuration state
        previous: Previous configuration state (for rollback)
        history: Limited history of configuration changes
    """
    
    def __init__(self):
        """Initialize with empty state."""
        self.current: Optional[ConfigState] = None
        self.previous: Optional[ConfigState] = None
        self.history: List[ConfigState] = []
        self._max_history = 10  # Keep last 10 versions
    
    def update(self, new_state: ConfigState) -> None:
        """Update to new configuration state.
        
        Shifts current to previous, adds current to history.
        
        Args:
            new_state: New ConfigState to make active
        """
        self.previous = self.current
        self.current = new_state
        self.history.append(new_state)
        
        # Keep only last N versions
        if len(self.history) > self._max_history:
            self.history = self.history[-self._max_history:]
    
    def rollback_to_previous(self) -> bool:
        """Rollback to previous configuration state.
        
        Returns:
            True if rollback successful, False if no previous state available
        """
        if not self.previous:
            return False
        
        self.current = self.previous
        return True
    
    def rollback_to_version(self, version: int) -> bool:
        """Rollback to specific version in history.
        
        Args:
            version: Version number to rollback to
            
        Returns:
            True if rollback successful, False if version not found
        """
        for state in reversed(self.history):
            if state.version == version:
                self.current = state
                return True
        
        return False
    
    def get_history(self) -> List[Dict[str, Any]]:
        """Get list of configuration versions in history.
        
        Returns:
            List of config state dicts with version info
        """
        return [
            {
                'version': state.version,
                'timestamp': state.timestamp.isoformat(),
                'hash': state.config_hash,
            }
            for state in self.history
        ]


# Global configuration state manager (singleton)
_global_config_state_manager: Optional[ConfigStateManager] = None


def get_global_config_state_manager() -> ConfigStateManager:
    """Get global config state manager (creates if needed).
    
    Returns:
        Global ConfigStateManager instance
    """
    global _global_config_state_manager
    if _global_config_state_manager is None:
        _global_config_state_manager = ConfigStateManager()
    return _global_config_state_manager


def set_global_config_state(state: ConfigState) -> None:
    """Set global configuration state.
    
    Args:
        state: ConfigState to make active
    """
    manager = get_global_config_state_manager()
    manager.update(state)
