"""Configuration migration utilities.

Handles automatic migration of configuration files when schema changes.
Allows users to upgrade to new versions without manual YAML edits.

Migrations are version-specific transformations applied in sequence.
"""

import logging
from typing import Dict, Any, Callable, List, Tuple


def parse_version(version_str: str) -> Tuple[int, ...]:
    """Parse version string to tuple for comparison.
    
    Args:
        version_str: Version string like "1.0.0" or "1.2"
        
    Returns:
        Tuple of ints for comparison (e.g., (1, 0, 0))
    """
    try:
        return tuple(int(x) for x in version_str.split('.'))
    except (ValueError, AttributeError):
        return (0, 0, 0)


class ConfigMigration:
    """Single configuration migration operation.
    
    Attributes:
        from_version: Starting config version
        to_version: Ending config version
        description: Human-readable description of migration
        migrate_func: Function that performs the migration
    """
    
    def __init__(
        self,
        from_version: str,
        to_version: str,
        description: str,
        migrate_func: Callable[[Dict[str, Any]], Dict[str, Any]]
    ):
        """Initialize migration.
        
        Args:
            from_version: Starting version (e.g., "1.0")
            to_version: Target version (e.g., "1.1")
            description: What this migration does
            migrate_func: Function(config) -> modified_config
        """
        self.from_version = from_version
        self.to_version = to_version
        self.description = description
        self.migrate_func = migrate_func
    
    def apply(self, config: Dict[str, Any]) -> Dict[str, Any]:
        """Apply this migration to configuration.
        
        Args:
            config: Configuration dict to migrate
            
        Returns:
            Migrated configuration dict
        """
        return self.migrate_func(config)


class ConfigMigrationManager:
    """Manages configuration migrations.
    
    Maintains list of available migrations and applies them in sequence
    to upgrade configurations from old to new versions.
    
    Example:
        manager = ConfigMigrationManager()
        manager.register_migration(migration_1_0_to_1_1)
        manager.register_migration(migration_1_1_to_1_2)
        
        new_config = manager.migrate(old_config, "1.0", "1.2")
    """
    
    def __init__(self):
        """Initialize migration manager."""
        self.migrations: List[ConfigMigration] = []
        self.logger = logging.getLogger(__name__)
    
    def register_migration(self, migration: ConfigMigration) -> None:
        """Register a configuration migration.
        
        Args:
            migration: ConfigMigration to register
        """
        self.migrations.append(migration)
        self.logger.debug(
            "Registered migration: %s -> %s: %s",
            migration.from_version,
            migration.to_version,
            migration.description
        )
    
    def get_migration_path(self, from_ver: str, to_ver: str) -> List[ConfigMigration]:
        """Find sequence of migrations to get from one version to another.
        
        Args:
            from_ver: Starting version
            to_ver: Target version
            
        Returns:
            List of migrations to apply in order (empty if no path)
        """
        if parse_version(from_ver) == parse_version(to_ver):
            return []
        
        if parse_version(from_ver) > parse_version(to_ver):
            self.logger.warning(
                "Cannot migrate backwards from %s to %s",
                from_ver, to_ver
            )
            return []
        
        # Find migrations in sequence
        path = []
        current_ver = from_ver
        
        while parse_version(current_ver) < parse_version(to_ver):
            # Find next migration
            next_migration = None
            for m in self.migrations:
                if m.from_version == current_ver:
                    next_migration = m
                    break
            
            if not next_migration:
                self.logger.warning(
                    "No migration found from version %s (target: %s)",
                    current_ver, to_ver
                )
                break
            
            path.append(next_migration)
            current_ver = next_migration.to_version
        
        return path
    
    def migrate(
        self,
        config: Dict[str, Any],
        from_version: str,
        to_version: str
    ) -> Tuple[Dict[str, Any], List[str]]:
        """Migrate configuration from one version to another.
        
        Args:
            config: Configuration to migrate
            from_version: Current version
            to_version: Target version
            
        Returns:
            (migrated_config, applied_migrations) tuple
        """
        migrations = self.get_migration_path(from_version, to_version)
        
        if not migrations:
            if parse_version(from_version) == parse_version(to_version):
                return config, []
            else:
                self.logger.error(
                    "No migration path from %s to %s",
                    from_version, to_version
                )
                return config, []
        
        # Apply migrations in sequence
        current_config = config
        applied = []
        
        for migration in migrations:
            try:
                current_config = migration.apply(current_config)
                applied.append(f"{migration.from_version} -> {migration.to_version}: {migration.description}")
                self.logger.info("Applied migration: %s", applied[-1])
            except Exception as e:
                self.logger.error(
                    "Migration from %s to %s failed: %s",
                    migration.from_version,
                    migration.to_version,
                    e
                )
                raise
        
        # Update version number in config
        if 'metadata' not in current_config:
            current_config['metadata'] = {}
        current_config['metadata']['version'] = to_version
        
        return current_config, applied


# Built-in migrations
def create_default_migrations() -> List[ConfigMigration]:
    """Create default migrations for known version transitions.
    
    Returns:
        List of ConfigMigration objects for standard upgrades
    """
    migrations = []
    
    # Migration from 1.0 to 1.1: Add performance_tuning section
    def migrate_1_0_to_1_1(config: Dict[str, Any]) -> Dict[str, Any]:
        if 'performance_tuning' not in config:
            config['performance_tuning'] = {
                'batch_size': config.get('performance', {}).get('batch_size', 5000),
                'max_clob_read_size_mb': 1.0,
                'clob_chunk_size_kb': 64,
                'max_clob_read_iterations': 10000,
                'max_sample_rows_global': 100000,
                'state_update_frequency': 1000,
                'abort_check_frequency': 100,
            }
        return config
    
    migrations.append(ConfigMigration(
        "1.0", "1.1",
        "Add performance_tuning section",
        migrate_1_0_to_1_1
    ))
    
    # Migration from 1.1 to 1.2: Add metadata section with version
    def migrate_1_1_to_1_2(config: Dict[str, Any]) -> Dict[str, Any]:
        if 'metadata' not in config:
            config['metadata'] = {'version': '1.2'}
        return config
    
    migrations.append(ConfigMigration(
        "1.1", "1.2",
        "Add metadata section with version tracking",
        migrate_1_1_to_1_2
    ))
    
    # Migration from 1.2 to 2.0: Consolidate config state
    def migrate_1_2_to_2_0(config: Dict[str, Any]) -> Dict[str, Any]:
        # Add config_state configuration section
        if 'config_state' not in config:
            config['config_state'] = {
                'enable_versioning': True,
                'enable_rollback': True,
                'max_history': 10,
            }
        return config
    
    migrations.append(ConfigMigration(
        "1.2", "2.0",
        "Add config_state versioning and rollback support",
        migrate_1_2_to_2_0
    ))
    
    return migrations


# Global migration manager
_global_migration_manager: ConfigMigrationManager = ConfigMigrationManager()

# Register default migrations
for migration in create_default_migrations():
    _global_migration_manager.register_migration(migration)


def get_global_migration_manager() -> ConfigMigrationManager:
    """Get global configuration migration manager.
    
    Returns:
        Global ConfigMigrationManager with built-in migrations pre-registered
    """
    return _global_migration_manager
