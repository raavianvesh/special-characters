"""
Metadata Manager Module.

Handles reading and writing of YAML metadata files for column classification.
Provides atomic writes, file locking, and safe config updates.

Metadata File Structure:
    The metadata file stores extraction results from dry-run mode:
    
    extraction_time: "2024-01-15T10:30:00"
    schema: "HR"
    tables:
      EMPLOYEES:
        columns:
          FIRST_NAME:
            type: "person_name"
            pattern_matched: "*NAME*"
            sample_values: ["John", "Jane"]
          EMAIL:
            type: "email"
            pattern_matched: "*EMAIL*"
            sample_values: ["john@example.com"]

File Safety:
    - Atomic writes using temp file + rename
    - File locking for concurrent access (advisory locks)
    - Backup creation before updates
    - Unicode handling with explicit encoding

Example:
    manager = MetadataManager(output_dir)
    
    # Write extraction results (dry-run mode)
    manager.write_metadata("HR", metadata_dict)
    
    # Read existing metadata
    metadata = manager.read_metadata("HR")
    
    # Merge into db_config.yaml
    manager.update_config_classifications("db_config.yaml", new_classifications)
"""

import logging
import os
import shutil
import tempfile
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, Generator, List, Optional

import yaml

from .utils.sanitization import normalize_unicode, sanitize_filename, sanitize_for_log

# fcntl is Unix-only, import conditionally
if os.name != "nt":
    import fcntl


class MetadataManager:
    """Manages metadata files for column classification.
    
    Provides safe file operations for reading and writing YAML metadata,
    with support for atomic writes and file locking.
    
    Thread Safety:
        File operations use advisory locks for concurrent access protection.
        Multiple processes can safely read/write metadata files.
    
    Attributes:
        output_dir: Base directory for metadata files.
        encoding: File encoding (default: utf-8).
        logger: Logger instance for this class.
    
    Example:
        >>> manager = MetadataManager("./output")
        >>> 
        >>> # Write schema metadata after dry-run
        >>> manager.write_metadata("HR", {
        ...     "tables": {
        ...         "EMPLOYEES": {
        ...             "columns": {"FIRST_NAME": {"type": "person_name"}}
        ...         }
        ...     }
        ... })
        >>> 
        >>> # Read back metadata
        >>> metadata = manager.read_metadata("HR")
    """
    
    # Default YAML dump settings
    YAML_SETTINGS = {
        "default_flow_style": False,
        "allow_unicode": True,
        "sort_keys": False,
        "indent": 2,
    }
    
    def __init__(
        self,
        output_dir: str,
        encoding: str = "utf-8",
        create_backups: bool = False,
    ) -> None:
        """Initialize metadata manager.
        
        Args:
            output_dir: Base directory for metadata files.
            encoding: File encoding for YAML files.
            create_backups: Whether to create backup files before updates.
        
        Thread Safety:
            For concurrent writes, use the pub/sub MetadataWriter which
            serializes all writes through a message queue (no locks needed).
            Direct calls to write_metadata_direct() should only come from
            the single MetadataWriter thread.
        """
        self.output_dir = Path(output_dir)
        self.encoding = encoding
        self.create_backups = create_backups
        self.logger = logging.getLogger(__name__)
        
        # Ensure output directory exists
        self.output_dir.mkdir(parents=True, exist_ok=True)
    
    def get_metadata_path(self, schema: str, table: str) -> Path:
        """Get path to metadata file for a table.
        
        Args:
            schema: Database schema name.
            table: Table name.
        
        Returns:
            Path to the table's metadata YAML file: {schema}/{table}.yaml
        """
        safe_schema = sanitize_filename(schema)
        safe_table = sanitize_filename(table)
        return self.output_dir / safe_schema / f"{safe_table}.yaml"
    
    def get_schema_dir(self, schema: str) -> Path:
        """Get directory for a schema's output files.
        
        Args:
            schema: Database schema name.
        
        Returns:
            Path to the schema's output directory.
        """
        safe_schema = sanitize_filename(schema)
        schema_dir = self.output_dir / safe_schema
        schema_dir.mkdir(parents=True, exist_ok=True)
        return schema_dir

    def get_rollup_path(self, schema: str) -> Path:
        """Get schema-level rollup path (validation_results/<schema>/rollup.yaml)."""
        return self.get_schema_dir(schema) / "rollup.yaml"
    
    @contextmanager
    def _file_lock(
        self,
        filepath: Path,
        exclusive: bool = True,
    ) -> Generator[None, None, None]:
        """Context manager for file locking.
        
        Uses advisory locks (fcntl.flock) for cross-process safety.
        On Windows, uses a lock file instead.
        
        Args:
            filepath: Path to the file to lock.
            exclusive: True for write lock, False for read lock.
        
        Yields:
            None when lock is acquired.
        """
        lock_path = filepath.with_suffix(filepath.suffix + ".lock")
        lock_path.parent.mkdir(parents=True, exist_ok=True)
        
        lock_file = None
        try:
            # Create lock file if it doesn't exist
            lock_file = open(lock_path, "w")
            
            if os.name == "nt":
                # Windows: Use msvcrt for locking
                import msvcrt
                if exclusive:
                    msvcrt.locking(lock_file.fileno(), msvcrt.LK_NBLCK, 1)
                else:
                    # Windows doesn't have shared locks via msvcrt
                    msvcrt.locking(lock_file.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                # Unix: Use fcntl for locking
                lock_type = fcntl.LOCK_EX if exclusive else fcntl.LOCK_SH
                fcntl.flock(lock_file.fileno(), lock_type)
            
            yield
            
        except Exception as e:
            self.logger.warning(
                "File locking failed for %s: %s",
                sanitize_for_log(str(filepath)),
                str(e),
            )
            # Continue without lock in case of failure
            yield
        finally:
            if lock_file is not None:
                try:
                    if os.name == "nt":
                        import msvcrt
                        try:
                            msvcrt.locking(lock_file.fileno(), msvcrt.LK_UNLCK, 1)
                        except Exception as e:
                            self.logger.warning("Failed to unlock file on Windows: %s", e)
                    else:
                        fcntl.flock(lock_file.fileno(), fcntl.LOCK_UN)
                except Exception:
                    pass  # Ignore unlock errors during cleanup
                finally:
                    lock_file.close()
                    # Clean up the lock file
                    try:
                        lock_path.unlink(missing_ok=True)
                    except Exception:
                        pass  # Ignore deletion errors
    
    def _atomic_write(
        self,
        filepath: Path,
        content: str,
    ) -> None:
        """Write content to file atomically.
        
        Uses temp file + rename for atomic write. This ensures
        that the file is never in a partial state.
        
        Args:
            filepath: Target file path.
            content: Content to write.
        """
        filepath.parent.mkdir(parents=True, exist_ok=True)
        
        # Create backup if file exists and backups are enabled
        if self.create_backups and filepath.exists():
            backup_path = filepath.with_suffix(
                filepath.suffix + f".bak.{datetime.now().strftime('%Y%m%d_%H%M%S')}"
            )
            shutil.copy2(filepath, backup_path)
            self.logger.debug(
                "Created backup: %s",
                sanitize_for_log(str(backup_path)),
            )
        
        # Write to temp file first
        fd, temp_path = tempfile.mkstemp(
            suffix=".yaml",
            prefix="metadata_",
            dir=filepath.parent,
        )
        
        try:
            try:
                with os.fdopen(fd, "w", encoding=self.encoding) as f:
                    f.write(content)
            except Exception:
                # Ensure fd is closed even if fdopen fails
                os.close(fd)
                raise
            
            # Atomic rename
            os.replace(temp_path, filepath)
            
            self.logger.debug(
                "Atomically wrote: %s",
                sanitize_for_log(str(filepath)),
            )
            
        except Exception:
            # Clean up temp file on failure
            if os.path.exists(temp_path):
                os.unlink(temp_path)
            raise
    
    def write_metadata(
        self,
        schema: str,
        table: str,
        metadata: Dict[str, Any],
        validation_start_time: Optional[str] = None,
        validation_end_time: Optional[str] = None,
        last_validation_timestamp: Optional[str] = None,
    ) -> None:
        """Publish metadata write event (pure pub/sub model).
        
        This method publishes a MetadataWriteEvent to the global MetadataWriter.
        The actual file I/O is performed by a single background thread, ensuring
        serialization without locks.
        
        Thread Safety:
            Safe to call from any thread. Events are queued and processed
            sequentially by the MetadataWriter daemon thread.
        
        Args:
            schema: Database schema name.
            table: Table name.
            metadata: Metadata dictionary to write. Should contain:
                columns: Dict of column classifications
            validation_start_time: Optional ISO format timestamp when validation started.
            validation_end_time: Optional ISO format timestamp when validation completed.
            last_validation_timestamp: Optional ISO format timestamp of latest validation attempt.
        
        Example:
            >>> manager.write_metadata("HR", "EMPLOYEES", {
            ...     "row_count": 1500,
            ...     "text_columns": ["FIRST_NAME", "EMAIL"],
            ...     "columns": {
            ...         "FIRST_NAME": {"classification_type": "person_name"},
            ...         "EMAIL": {"classification_type": "email"}
            ...     }
            ... })
        """
        from .pub_sub import MetadataWriteEvent, get_global_metadata_writer
        
        writer = get_global_metadata_writer()
        if writer is None:
            # Fallback to direct write if writer not initialized
            self.logger.warning(
                "MetadataWriter not initialized, falling back to direct write for %s.%s",
                schema, table
            )
            self.write_metadata_direct(
                schema, table, metadata,
                validation_start_time, validation_end_time, last_validation_timestamp
            )
            return
        
        event = MetadataWriteEvent(
            schema=schema,
            table=table,
            metadata=metadata,
            validation_start_time=validation_start_time,
            validation_end_time=validation_end_time,
            last_validation_timestamp=last_validation_timestamp,
        )
        
        if not writer.publish(event):
            self.logger.error(
                "Failed to queue metadata write for %s.%s (queue full)",
                schema, table
            )
    
    def write_metadata_direct(
        self,
        schema: str,
        table: str,
        metadata: Dict[str, Any],
        validation_start_time: Optional[str] = None,
        validation_end_time: Optional[str] = None,
        last_validation_timestamp: Optional[str] = None,
    ) -> Path:
        """Directly write metadata for a table (used by MetadataWriter).
        
        This method performs the actual file I/O. It should only be called
        from the MetadataWriter's single background thread to ensure
        serialization.
        
        Thread Safety:
            NOT thread-safe for concurrent calls. Use write_metadata() for
            thread-safe access via the pub/sub model.
        
        Args:
            schema: Database schema name.
            table: Table name.
            metadata: Metadata dictionary to write.
            validation_start_time: Optional ISO format timestamp when validation started.
            validation_end_time: Optional ISO format timestamp when validation completed.
            last_validation_timestamp: Optional ISO format timestamp of latest validation attempt.
        
        Returns:
            Path to the written metadata file.
        """
        filepath = self.get_metadata_path(schema, table)
        
        # Read existing metadata to preserve validation_start_time if resuming
        existing_metadata = {}
        if filepath.exists():
            try:
                with open(filepath, 'r') as f:
                    existing_metadata = yaml.safe_load(f) or {}
            except Exception:
                pass
        
        # Add extraction timestamp and table info
        metadata_with_timestamp = {
            "extraction_time": datetime.now().isoformat(),
            "schema": schema,
            "table": table,
            **metadata,
        }
        
        # Add validation_start_time (only if not resuming - preserve original)
        if validation_start_time:
            if "validation_start_time" not in existing_metadata:
                metadata_with_timestamp["validation_start_time"] = validation_start_time
            else:
                # Preserve existing start time if resuming
                metadata_with_timestamp["validation_start_time"] = existing_metadata["validation_start_time"]
        elif "validation_start_time" in existing_metadata:
            # Preserve existing start time
            metadata_with_timestamp["validation_start_time"] = existing_metadata["validation_start_time"]
        
        # Add validation_end_time if provided
        if validation_end_time:
            metadata_with_timestamp["validation_end_time"] = validation_end_time
        
        # Update last_validation_timestamp (use provided value or current time)
        if last_validation_timestamp:
            metadata_with_timestamp["last_validation_timestamp"] = last_validation_timestamp
        else:
            metadata_with_timestamp["last_validation_timestamp"] = datetime.now().isoformat()
        
        # Normalize Unicode in all string values
        metadata_normalized = self._normalize_metadata(metadata_with_timestamp)
        
        # Serialize to YAML
        yaml_content = yaml.dump(metadata_normalized, **self.YAML_SETTINGS)
        
        with self._file_lock(filepath, exclusive=True):
            self._atomic_write(filepath, yaml_content)
        
        self.logger.debug(
            "Wrote metadata for table '%s.%s': %s",
            sanitize_for_log(schema),
            sanitize_for_log(table),
            sanitize_for_log(str(filepath)),
        )
        
        return filepath

    def write_schema_rollup(
        self,
        schema: str,
        tables: Dict[str, Dict[str, Dict[str, str]]],
    ) -> Path:
        """Write schema-level rollup of column classifications.

        Args:
            schema: Schema name.
            tables: Mapping of table -> {"columns": {col: {"classification_type": type}}}

        Returns:
            Path to the rollup file.
        """
        filepath = self.get_rollup_path(schema)
        rollup = {
            "schema": schema,
            "tables": tables,
        }

        yaml_content = yaml.dump(self._normalize_metadata(rollup), **self.YAML_SETTINGS)
        with self._file_lock(filepath, exclusive=True):
            self._atomic_write(filepath, yaml_content)

        self.logger.info(
            "Wrote schema rollup for '%s': %s",
            sanitize_for_log(schema),
            sanitize_for_log(str(filepath)),
        )
        return filepath
    
    def read_metadata(
        self,
        schema: str,
        table: Optional[str] = None,
    ) -> Optional[Dict[str, Any]]:
        """Read metadata for a table or all tables in a schema.
        
        Thread Safety:
            File-level locks are used for cross-process safety.
        
        Args:
            schema: Database schema name.
            table: Optional table name. If provided, reads metadata for that
                   specific table. If not provided, reads all table metadata
                   files in the schema directory.
        
        Returns:
            If table provided: Single table's metadata dict, or None if not found.
            If table not provided: Dict of {table_name: metadata} for all tables,
                                  or empty dict if no metadata files found.
        
        Example:
            >>> # Read single table
            >>> metadata = manager.read_metadata("HR", "EMPLOYEES")
            >>> if metadata:
            ...     print(f"Rows: {metadata['row_count']}")
            
            >>> # Read all tables in schema
            >>> all_metadata = manager.read_metadata("HR")
            >>> for table_name, metadata in all_metadata.items():
            ...     print(f"{table_name}: {metadata['row_count']} rows")
        """
        if table:
            # Read single table
            filepath = self.get_metadata_path(schema, table)
            
            if not filepath.exists():
                self.logger.debug(
                    "Metadata file not found: %s",
                    sanitize_for_log(str(filepath)),
                )
                return None
            
            with self._file_lock(filepath, exclusive=False):
                with open(filepath, "r", encoding=self.encoding) as f:
                    metadata = yaml.safe_load(f)
            
            return metadata
        else:
            # Read all tables in schema
            schema_dir = self.output_dir / schema
            all_metadata = {}
            
            if not schema_dir.exists():
                self.logger.debug(
                    "Schema directory not found: %s",
                    sanitize_for_log(str(schema_dir)),
                )
                return all_metadata
            
            # Find all .yaml files in schema directory
            for yaml_file in schema_dir.glob("*.yaml"):
                table_name = yaml_file.stem
                if table_name != f"{schema}_metadata":  # Skip old schema-level metadata
                    try:
                        with self._file_lock(yaml_file, exclusive=False):
                            with open(yaml_file, "r", encoding=self.encoding) as f:
                                metadata = yaml.safe_load(f)
                                if metadata:
                                    all_metadata[table_name] = metadata
                    except Exception as e:
                        self.logger.warning(
                            "Error reading metadata file '%s': %s",
                            sanitize_for_log(str(yaml_file)),
                            str(e),
                        )
            
            return all_metadata

    def read_schema_rollup(self, schema: str) -> Optional[Dict[str, Any]]:
        """Read schema-level rollup file if present."""
        filepath = self.get_rollup_path(schema)
        if not filepath.exists():
            return None
        with self._file_lock(filepath, exclusive=False):
            with open(filepath, "r", encoding=self.encoding) as f:
                return yaml.safe_load(f)

    def build_schema_rollup(self, schema: str) -> Dict[str, Dict[str, Dict[str, Dict[str, str]]]]:
        """Build rollup structure from per-table metadata for a schema."""
        tables_metadata = self.read_metadata(schema) or {}
        tables: Dict[str, Dict[str, Dict[str, str]]] = {}

        for table_name, table_data in tables_metadata.items():
            columns = table_data.get("columns", {}) or {}
            minimal_cols: Dict[str, Dict[str, str]] = {}
            for col_name, col_data in columns.items():
                if isinstance(col_data, dict):
                    col_type = col_data.get("classification_type")
                else:
                    col_type = None
                if col_type:
                    minimal_cols[col_name] = {"classification_type": col_type}
            if minimal_cols:
                tables[table_name] = {"columns": minimal_cols}

        return tables
    
    def _normalize_metadata(self, data: Any) -> Any:
        """Recursively normalize Unicode in metadata.
        
        Args:
            data: Data structure to normalize.
        
        Returns:
            Normalized data structure.
        """
        if isinstance(data, str):
            return normalize_unicode(data)
        elif isinstance(data, dict):
            return {
                self._normalize_metadata(k): self._normalize_metadata(v)
                for k, v in data.items()
            }
        elif isinstance(data, list):
            return [self._normalize_metadata(item) for item in data]
        else:
            return data
    
    def update_config_classifications(
        self,
        config_path: str,
        new_classifications: Dict[str, str],
        merge: bool = True,
    ) -> None:
        """Update column_classifications in db_config.yaml.
        
        Merges new classifications into the existing config file,
        or replaces them entirely based on the merge parameter.
        
        Args:
            config_path: Path to db_config.yaml.
            new_classifications: Dictionary of SCHEMA.TABLE.COLUMN -> type.
            merge: If True (default), merge with existing classifications.
                   If False, replace all existing classifications.
        
        Example:
            >>> manager.update_config_classifications(
            ...     "db_config.yaml",
            ...     {"HR.EMPLOYEES.FIRST_NAME": "person_name"},
            ...     merge=True  # Add/update only, keep existing
            ... )
            
            >>> manager.update_config_classifications(
            ...     "db_config.yaml",
            ...     {"HR.EMPLOYEES.FIRST_NAME": "person_name"},
            ...     merge=False  # Replace all classifications
            ... )
        """
        config_file = Path(config_path)
        
        if not config_file.exists():
            self.logger.error(
                "Config file not found: %s",
                sanitize_for_log(config_path),
            )
            raise FileNotFoundError(f"Config file not found: {config_path}")
        
        with self._file_lock(config_file, exclusive=True):
            # Read existing config
            with open(config_file, "r", encoding=self.encoding) as f:
                config = yaml.safe_load(f) or {}
            
            # Update classifications based on merge flag
            if merge:
                # Merge mode: add/update new classifications, keep existing ones
                existing = config.get("column_classifications", {})
                existing.update(new_classifications)
                config["column_classifications"] = existing
                mode_str = "merged"
            else:
                # Overwrite mode: replace all classifications with new ones
                config["column_classifications"] = new_classifications
                mode_str = "replaced"
            
            # Write back atomically
            yaml_content = yaml.dump(config, **self.YAML_SETTINGS)
            self._atomic_write(config_file, yaml_content)
        
        self.logger.info(
            "%s %d classifications in %s (mode=%s)",
            "Merged" if merge else "Replaced",
            len(new_classifications),
            sanitize_for_log(config_path),
            "merge" if merge else "overwrite",
        )
    
    def generate_classifications_from_metadata(
        self,
        schemas: Optional[List[str]] = None,
    ) -> Dict[str, str]:
        """Generate classification dict from metadata files.
        
        Reads all metadata files and generates a dictionary suitable
        for column_classifications in db_config.yaml.
        
        Args:
            schemas: List of schemas to include. If None, includes all.
        
        Returns:
            Dictionary of SCHEMA.TABLE.COLUMN -> type mappings.
        
        Example:
            >>> classifications = manager.generate_classifications_from_metadata()
            >>> print(classifications)
            {'HR.EMPLOYEES.FIRST_NAME': 'person_name', ...}
        """
        classifications = {}
        
        # Find all metadata files
        for schema_dir in self.output_dir.iterdir():
            if not schema_dir.is_dir():
                continue
            
            schema = schema_dir.name
            
            # Filter schemas if specified
            if schemas and schema.upper() not in [s.upper() for s in schemas]:
                continue
            
            # Read all table metadata for this schema
            all_tables = self.read_metadata(schema)
            if not all_tables:
                continue
            
            # Extract classifications from each table's metadata
            for table_name, table_metadata in all_tables.items():
                columns = table_metadata.get("columns", {})
                for column_name, column_data in columns.items():
                    col_type = column_data.get("classification_type")
                    if col_type:
                        key = f"{schema.upper()}.{table_name.upper()}.{column_name.upper()}"
                        classifications[key] = col_type
        
        self.logger.info(
            "Generated %d classifications from metadata",
            len(classifications),
        )
        
        return classifications

    def generate_classifications_from_rollups(
        self,
        schemas: Optional[List[str]] = None,
    ) -> Dict[str, str]:
        """Generate classification dict from schema rollup files."""
        classifications: Dict[str, str] = {}

        for schema_dir in self.output_dir.iterdir():
            if not schema_dir.is_dir():
                continue

            schema = schema_dir.name
            if schemas and schema.upper() not in [s.upper() for s in schemas]:
                continue

            rollup = self.read_schema_rollup(schema)
            if not rollup:
                continue

            tables = rollup.get("tables", {}) or {}
            for table_name, table_data in tables.items():
                columns = table_data.get("columns", {}) or {}
                for column_name, column_data in columns.items():
                    col_type = None
                    if isinstance(column_data, dict):
                        col_type = column_data.get("classification_type")
                    elif isinstance(column_data, str):
                        col_type = column_data
                    if col_type:
                        key = f"{schema.upper()}.{table_name.upper()}.{column_name.upper()}"
                        classifications[key] = col_type

        self.logger.info(
            "Generated %d classifications from rollup files",
            len(classifications),
        )

        return classifications
    
    def list_metadata_files(self) -> List[Path]:
        """List all metadata files in the output directory.
        
        Returns:
            List of paths to metadata YAML files.
        """
        metadata_files = []
        
        for schema_dir in self.output_dir.iterdir():
            if not schema_dir.is_dir():
                continue
            
            metadata_path = schema_dir / f"{schema_dir.name}_metadata.yaml"
            if metadata_path.exists():
                metadata_files.append(metadata_path)
        
        return metadata_files
    
    def cleanup_old_backups(
        self,
        max_backups: int = 5,
    ) -> int:
        """Remove old backup files, keeping only the most recent.
        
        Args:
            max_backups: Maximum number of backups to keep per file.
        
        Returns:
            Number of backup files removed.
        """
        removed_count = 0
        
        for schema_dir in self.output_dir.iterdir():
            if not schema_dir.is_dir():
                continue
            
            # Find backup files
            backups = sorted(
                schema_dir.glob("*.bak.*"),
                key=lambda p: p.stat().st_mtime,
                reverse=True,
            )
            
            # Remove old backups
            for backup in backups[max_backups:]:
                backup.unlink()
                removed_count += 1
                self.logger.debug(
                    "Removed old backup: %s",
                    sanitize_for_log(str(backup)),
                )
        
        if removed_count > 0:
            self.logger.info("Removed %d old backup files", removed_count)
        
        return removed_count
