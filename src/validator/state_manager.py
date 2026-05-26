"""State management for validation resumption using SQLite and SQLAlchemy.

Tracks which tables have been processed to enable resuming interrupted validation runs.
Maintains separate databases for dry-run and regular validation modes.

KEY ADVANTAGES OVER JSON FILES:
- Thread-safe by default: SQLAlchemy + SQLite handle all locking automatically
- Atomic transactions: Updates either succeed completely or roll back
- No race conditions: Multiple threads can write simultaneously without data loss
- Crash-safe: Write-ahead logging prevents corruption on abrupt exit
- No merge logic: Just insert/update records, no complex state merging needed
"""

import json
import logging
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional, Set

from sqlalchemy import (
    create_engine,
    Column,
    String,
    Integer,
    DateTime,
    Text,
)
from sqlalchemy.orm import Session, declarative_base
from sqlalchemy.exc import SQLAlchemyError

Base = declarative_base()


class RunInfo(Base):
    """Tracks metadata about the current/last validation run."""
    __tablename__ = "run_info"
    
    run_id = Column(Integer, primary_key=True, autoincrement=True)
    start_time = Column(String, nullable=False)
    end_time = Column(String)
    run_mode = Column(String, default="regular")
    dry_run = Column(Integer, default=0)  # SQLite doesn't have boolean
    status = Column(String, default="in_progress")


class ProcessedTable(Base):
    """Tracks tables successfully processed."""
    __tablename__ = "processed_tables"
    
    schema_name = Column(String, primary_key=True)
    table_name = Column(String, primary_key=True)
    processed_at = Column(DateTime, default=datetime.now)


class FailedTable(Base):
    """Tracks tables that failed during processing."""
    __tablename__ = "failed_tables"
    
    schema_name = Column(String, primary_key=True)
    table_name = Column(String, primary_key=True)
    error_message = Column(Text)
    failed_at = Column(DateTime, default=datetime.now)


class TableProgress(Base):
    """Tracks row-level progress during table processing."""
    __tablename__ = "table_progress"
    
    schema_name = Column(String, primary_key=True)
    table_name = Column(String, primary_key=True)
    status = Column(String, default="not_started")  # not_started, in_progress, complete
    last_row_offset = Column(Integer, default=0)
    violations_found = Column(Integer, default=0)
    total_rows_processed = Column(Integer)
    completed_at = Column(DateTime)
    last_update = Column(DateTime, default=datetime.now)
    last_row_written = Column(Integer)  # Last row written to output during batch
    stop_reason = Column(String)  # Reason for partial completion (e.g., "timeout", "user_interrupt")
    is_partial = Column(Integer, default=0)  # Boolean: 1 if partially complete, 0 otherwise (SQLite compat)


class TableRescan(Base):
    """Tracks rescan counts for tables with growth detection."""
    __tablename__ = "table_rescan"
    
    schema_name = Column(String, primary_key=True)
    table_name = Column(String, primary_key=True)
    rescan_count = Column(Integer, default=0)


class PerformanceChangeLog(Base):
    """Audit trail for performance setting changes during validation runs."""
    __tablename__ = "performance_change_log"
    
    id = Column(Integer, primary_key=True, autoincrement=True)
    run_id = Column(Integer, nullable=False)
    setting_name = Column(String, nullable=False)
    old_value = Column(Text)  # JSON-serialized value
    new_value = Column(Text, nullable=False)  # JSON-serialized value
    timestamp = Column(DateTime, nullable=False)
    tables_active_at_change = Column(Text)  # JSON-serialized list of active tables


class StateManager:
    """Manages validation run state using SQLite for thread-safe resumption support.
    
    Uses SQLAlchemy ORM with SQLite backend to track:
    - Which tables have been processed
    - Row-level progress during processing
    - Failed tables and error messages
    - Rescan counts for growth detection
    
    All operations are thread-safe by default - no manual locking needed.
    Atomic transactions ensure no data loss even on abrupt process exit.
    """

    def __init__(self, project_root: Path, dry_run: bool = False):
        """Initialize state manager with SQLite database.

        Args:
            project_root: Root directory of the project
            dry_run: If True, uses separate database for dry-run state
        """
        self.project_root = project_root
        self.dry_run = dry_run
        self.logger = logging.getLogger(__name__)
        
        # Database file naming
        mode_suffix = "_dryrun" if dry_run else ""
        db_filename = f"validation_state{mode_suffix}.db"
        self.db_path = project_root / db_filename
        
        # Create SQLite engine with thread-safe settings
        # URI format with full path for cross-platform compatibility
        db_uri = f"sqlite:///{self.db_path.as_posix()}"
        self.engine = create_engine(
            db_uri,
            # Enable WAL mode for better concurrency and crash safety
            connect_args={"check_same_thread": False},
            pool_pre_ping=True,  # Verify connections before use
        )
        
        # Enable WAL mode for multi-process access and better concurrency
        with self.engine.begin() as conn:
            conn.exec_driver_sql("PRAGMA journal_mode=WAL")
            conn.exec_driver_sql("PRAGMA synchronous=NORMAL")  # Safer than FULL but still reliable with WAL
        
        # Create all tables
        Base.metadata.create_all(self.engine)
        
        self.logger.info("Initialized SQLite state manager: %s", self.db_path)

    def _get_latest_run_id(self) -> Optional[int]:
        """Get the most recent run ID."""
        with Session(self.engine) as session:
            try:
                result = session.query(RunInfo).order_by(RunInfo.run_id.desc()).first()
                return result.run_id if result else None
            except Exception as e:
                self.logger.warning("Failed to get latest run ID: %s", e)
                return None

    def initialize_run(self, schemas: List[str], run_mode: str = "regular") -> None:
        """Initialize a new run state.

        Args:
            schemas: List of schema names being processed
            run_mode: Type of run ("regular" or "dry-run")
        """
        try:
            with Session(self.engine) as session:
                # Create new run info record
                run_info = RunInfo(
                    start_time=datetime.now().isoformat(),
                    run_mode=run_mode,
                    dry_run=1 if self.dry_run else 0,
                    status="in_progress"
                )
                session.add(run_info)
                session.commit()
                
                self.logger.info(
                    "Initialized run state for %d schemas in %s mode",
                    len(schemas), run_mode
                )
        except SQLAlchemyError as e:
            self.logger.error("Failed to initialize run: %s", e)
            raise

    def is_table_processed(self, schema: str, table: str) -> bool:
        """Check if a table has been successfully processed.

        Args:
            schema: Schema name
            table: Table name

        Returns:
            True if table was previously processed, False otherwise
        """
        try:
            with Session(self.engine) as session:
                result = session.query(ProcessedTable).filter(
                    ProcessedTable.schema_name == schema,
                    ProcessedTable.table_name == table
                ).first()
                return result is not None
        except SQLAlchemyError as e:
            self.logger.warning("Failed to check if table processed: %s", e)
            return False

    def mark_table_processed(self, schema: str, table: str) -> None:
        """Mark a table as successfully processed.

        Args:
            schema: Schema name
            table: Table name
        """
        try:
            with Session(self.engine) as session:
                # Check if already processed
                existing = session.query(ProcessedTable).filter(
                    ProcessedTable.schema_name == schema,
                    ProcessedTable.table_name == table
                ).first()
                
                if not existing:
                    processed = ProcessedTable(
                        schema_name=schema,
                        table_name=table
                    )
                    session.add(processed)
                    session.commit()
                    self.logger.debug("Marked table %s.%s as processed", schema, table)
        except SQLAlchemyError as e:
            self.logger.error("Failed to mark table processed: %s", e)
            raise

    def mark_table_failed(self, schema: str, table: str, error: str = "") -> None:
        """Mark a table as failed.

        Args:
            schema: Schema name
            table: Table name
            error: Error message (optional)
        """
        try:
            with Session(self.engine) as session:
                # Check if already failed
                existing = session.query(FailedTable).filter(
                    FailedTable.schema_name == schema,
                    FailedTable.table_name == table
                ).first()
                
                if not existing:
                    failed = FailedTable(
                        schema_name=schema,
                        table_name=table,
                        error_message=error
                    )
                    session.add(failed)
                    session.commit()
                    self.logger.debug("Marked table %s.%s as failed", schema, table)
        except SQLAlchemyError as e:
            self.logger.error("Failed to mark table failed: %s", e)
            raise

    def get_processed_tables(self, schema: str) -> Set[str]:
        """Get set of processed table names for a schema.

        Args:
            schema: Schema name

        Returns:
            Set of processed table names
        """
        try:
            with Session(self.engine) as session:
                results = session.query(ProcessedTable.table_name).filter(
                    ProcessedTable.schema_name == schema
                ).all()
                return {row[0] for row in results}
        except SQLAlchemyError as e:
            self.logger.warning("Failed to get processed tables: %s", e)
            return set()

    def get_failed_tables(self, schema: str) -> Set[str]:
        """Get set of failed table names for a schema.

        Args:
            schema: Schema name

        Returns:
            Set of failed table names
        """
        try:
            with Session(self.engine) as session:
                results = session.query(FailedTable.table_name).filter(
                    FailedTable.schema_name == schema
                ).all()
                return {row[0] for row in results}
        except SQLAlchemyError as e:
            self.logger.warning("Failed to get failed tables: %s", e)
            return set()

    def get_run_info(self) -> Optional[Dict]:
        """Get information about the current/last run.

        Returns:
            Dictionary with run metadata or None if no run info exists
        """
        try:
            with Session(self.engine) as session:
                run = session.query(RunInfo).order_by(RunInfo.run_id.desc()).first()
                if run:
                    return {
                        "start_time": run.start_time,
                        "end_time": run.end_time,
                        "run_mode": run.run_mode,
                        "dry_run": bool(run.dry_run),
                        "status": run.status
                    }
                return None
        except SQLAlchemyError as e:
            self.logger.warning("Failed to get run info: %s", e)
            return None

    def get_table_row_count_processed(self, schema: str, table: str) -> Optional[int]:
        """Get the row count when table was last marked complete.
        
        Returns the number of rows that were processed when the table was
        marked as complete during a previous run. Used to detect if table
        has grown since last validation.

        Args:
            schema: Schema name
            table: Table name

        Returns:
            Row count when table was marked complete, or None if not available
        """
        try:
            with Session(self.engine) as session:
                progress = session.query(TableProgress).filter(
                    TableProgress.schema_name == schema,
                    TableProgress.table_name == table
                ).first()
                
                return progress.total_rows_processed if progress else None
        except SQLAlchemyError as e:
            self.logger.warning("Failed to get row count: %s", e)
            return None

    def get_table_row_offset(self, schema: str, table: str) -> int:
        """Get the last row offset for a table (0 if not started).

        Args:
            schema: Schema name
            table: Table name

        Returns:
            Last row offset processed (0 if table not started)
        """
        try:
            with Session(self.engine) as session:
                progress = session.query(TableProgress).filter(
                    TableProgress.schema_name == schema,
                    TableProgress.table_name == table
                ).first()
                
                return progress.last_row_offset if progress else 0
        except SQLAlchemyError as e:
            self.logger.warning("Failed to get row offset: %s", e)
            return 0

    def update_table_row_progress(self, schema: str, table: str, rows_processed: int, violations_found: int, stop_reason: Optional[str] = None, is_partial: bool = False) -> None:
        """Update row progress for a table during processing.

        Args:
            schema: Schema name
            table: Table name
            rows_processed: Total rows processed so far (absolute position)
            violations_found: Total violations found so far in this table
            stop_reason: Reason for stopping (e.g., "EXCLUDED", "COMPLETE", "FAILED", "MAX_VIOLATIONS")
            is_partial: Whether processing was interrupted before completion
        """
        try:
            with Session(self.engine) as session:
                progress = session.query(TableProgress).filter(
                    TableProgress.schema_name == schema,
                    TableProgress.table_name == table
                ).first()
                
                if progress:
                    progress.last_row_offset = rows_processed
                    progress.violations_found = violations_found
                    progress.last_row_written = rows_processed
                    progress.last_update = datetime.now()
                    if stop_reason:
                        progress.stop_reason = stop_reason
                    if is_partial:
                        progress.is_partial = 1
                else:
                    progress = TableProgress(
                        schema_name=schema,
                        table_name=table,
                        status="in_progress",
                        last_row_offset=rows_processed,
                        violations_found=violations_found,
                        last_update=datetime.now()
                    )
                    session.add(progress)
                
                session.commit()
                self.logger.debug(
                    "Updated progress for %s.%s: %d rows, %d violations",
                    schema, table, rows_processed, violations_found
                )
        except SQLAlchemyError as e:
            self.logger.error("Failed to update row progress: %s", e)
            raise

    def mark_table_complete(self, database_alias: str, schema: str, table: str, total_rows: int) -> None:
        """Mark a table as fully processed (all rows scanned).

        Args:
            database_alias: Database alias (e.g., 'default_database' or custom name)
            schema: Schema name
            table: Table name
            total_rows: Total rows in the table
        """
        try:
            with Session(self.engine) as session:
                progress = session.query(TableProgress).filter(
                    TableProgress.schema_name == schema,
                    TableProgress.table_name == table
                ).first()
                
                if progress:
                    progress.status = "complete"
                    progress.last_row_offset = total_rows
                    progress.total_rows_processed = total_rows
                    progress.completed_at = datetime.now()
                    progress.last_update = datetime.now()
                else:
                    progress = TableProgress(
                        schema_name=schema,
                        table_name=table,
                        status="complete",
                        last_row_offset=total_rows,
                        total_rows_processed=total_rows,
                        completed_at=datetime.now(),
                        last_update=datetime.now()
                    )
                    session.add(progress)
                
                # Also mark as processed if not already
                existing = session.query(ProcessedTable).filter(
                    ProcessedTable.schema_name == schema,
                    ProcessedTable.table_name == table
                ).first()
                
                if not existing:
                    processed = ProcessedTable(
                        schema_name=schema,
                        table_name=table
                    )
                    session.add(processed)
                
                session.commit()
                self.logger.debug("Marked table %s.%s.%s as complete (%d rows)", database_alias, schema, table, total_rows)
                
                # Publish validation complete event for scheduler
                try:
                    from .pub_sub import get_global_publisher
                    get_global_publisher().publish_validation_complete(database_alias, schema, table, total_rows)
                except Exception as e:
                    self.logger.warning("Failed to publish validation complete event: %s", e)
                    
        except SQLAlchemyError as e:
            self.logger.error("Failed to mark table complete: %s", e)
            raise

    def get_table_status(self, schema: str, table: str) -> str:
        """Get the processing status of a table.

        Args:
            schema: Schema name
            table: Table name

        Returns:
            Status: "not_started", "in_progress", or "complete"
        """
        try:
            with Session(self.engine) as session:
                progress = session.query(TableProgress).filter(
                    TableProgress.schema_name == schema,
                    TableProgress.table_name == table
                ).first()
                
                return progress.status if progress else "not_started"
        except SQLAlchemyError as e:
            self.logger.warning("Failed to get table status: %s", e)
            return "not_started"

    def should_resume_table(self, schema: str, table: str) -> bool:
        """Check if a table should be resumed (already in progress).

        Args:
            schema: Schema name
            table: Table name

        Returns:
            True if table is in_progress (has partial data)
        """
        return self.get_table_status(schema, table) == "in_progress"

    def finalize_run(self) -> None:
        """Mark the run as complete."""
        try:
            with Session(self.engine) as session:
                run = session.query(RunInfo).order_by(RunInfo.run_id.desc()).first()
                if run:
                    run.end_time = datetime.now().isoformat()
                    run.status = "complete"
                    session.commit()
                    self.logger.info("Run state finalized")
        except SQLAlchemyError as e:
            self.logger.error("Failed to finalize run: %s", e)
            raise

    def get_summary(self) -> Dict:
        """Get a summary of the current state.

        Returns:
            Dictionary with summary information
        """
        try:
            with Session(self.engine) as session:
                run_info = self.get_run_info()
                
                # Get unique schemas
                schemas_processed = session.query(ProcessedTable.schema_name.distinct()).all()
                schemas_failed = session.query(FailedTable.schema_name.distinct()).all()
                all_schemas = set(s[0] for s in schemas_processed) | set(s[0] for s in schemas_failed)
                
                summary = {
                    "file": str(self.db_path),
                    "dry_run": self.dry_run,
                    "run_info": run_info,
                    "schemas": {}
                }
                
                for schema in all_schemas:
                    processed_count = session.query(ProcessedTable).filter(
                        ProcessedTable.schema_name == schema
                    ).count()
                    failed_count = session.query(FailedTable).filter(
                        FailedTable.schema_name == schema
                    ).count()
                    in_progress_count = session.query(TableProgress).filter(
                        TableProgress.schema_name == schema,
                        TableProgress.status == "in_progress"
                    ).count()
                    
                    summary["schemas"][schema] = {
                        "processed_count": processed_count,
                        "failed_count": failed_count,
                        "in_progress_count": in_progress_count,
                        "status": "unknown"  # Could be enhanced with schema status tracking
                    }
                
                return summary
        except SQLAlchemyError as e:
            self.logger.error("Failed to get summary: %s", e)
            return {
                "file": str(self.db_path),
                "dry_run": self.dry_run,
                "error": str(e)
            }

    def reset_state(self) -> None:
        """Reset all state (useful for fresh start)."""
        try:
            # Drop all tables and recreate
            Base.metadata.drop_all(self.engine)
            Base.metadata.create_all(self.engine)
            
            if self.db_path.exists():
                self.logger.info("Reset state - cleared database %s", self.db_path)
            else:
                self.logger.info("Reset state - created fresh database %s", self.db_path)
        except SQLAlchemyError as e:
            self.logger.error("Failed to reset state: %s", e)
            raise

    def clear_failed_tables(self, schema: Optional[str] = None) -> None:
        """Clear failed table list for retry.

        Args:
            schema: Specific schema to clear, or None to clear all schemas
        """
        try:
            with Session(self.engine) as session:
                if schema:
                    session.query(FailedTable).filter(
                        FailedTable.schema_name == schema
                    ).delete()
                    session.commit()
                    self.logger.info("Cleared failed tables for schema %s", schema)
                else:
                    session.query(FailedTable).delete()
                    session.commit()
                    self.logger.info("Cleared all failed tables")
        except SQLAlchemyError as e:
            self.logger.error("Failed to clear failed tables: %s", e)
            raise

    def get_table_details(self, schema: str, table: str) -> Optional[Dict]:
        """Get detailed progress information for a table.

        Args:
            schema: Schema name
            table: Table name

        Returns:
            Dictionary with table details or None if table not found
        """
        try:
            with Session(self.engine) as session:
                progress = session.query(TableProgress).filter(
                    TableProgress.schema_name == schema,
                    TableProgress.table_name == table
                ).first()
                
                if progress:
                    return {
                        "status": progress.status,
                        "last_row_offset": progress.last_row_offset,
                        "violations_found": progress.violations_found,
                        "total_rows_processed": progress.total_rows_processed,
                        "completed_at": progress.completed_at.isoformat() if progress.completed_at else None,
                        "last_update": progress.last_update.isoformat() if progress.last_update else None,
                    }
                return None
        except SQLAlchemyError as e:
            self.logger.warning("Failed to get table details: %s", e)
            return None

    def get_table_rescan_count(self, schema: str, table: str) -> int:
        """Get number of times a table has been rescanned due to growth.

        Args:
            schema: Schema name
            table: Table name

        Returns:
            Number of rescan attempts for this table
        """
        try:
            with Session(self.engine) as session:
                rescan = session.query(TableRescan).filter(
                    TableRescan.schema_name == schema,
                    TableRescan.table_name == table
                ).first()
                
                return rescan.rescan_count if rescan else 0
        except SQLAlchemyError as e:
            self.logger.warning("Failed to get rescan count: %s", e)
            return 0

    def increment_table_rescan_count(self, schema: str, table: str) -> int:
        """Increment the rescan count for a table.

        Args:
            schema: Schema name
            table: Table name

        Returns:
            New rescan count after increment
        """
        try:
            with Session(self.engine) as session:
                rescan = session.query(TableRescan).filter(
                    TableRescan.schema_name == schema,
                    TableRescan.table_name == table
                ).first()
                
                if rescan:
                    rescan.rescan_count += 1
                else:
                    rescan = TableRescan(
                        schema_name=schema,
                        table_name=table,
                        rescan_count=1
                    )
                    session.add(rescan)
                
                session.commit()
                return rescan.rescan_count
        except SQLAlchemyError as e:
            self.logger.error("Failed to increment rescan count: %s", e)
            raise

    def reset_rescan_counts(self, schema: Optional[str] = None) -> None:
        """Reset rescan counts for a new run.
        
        Args:
            schema: Specific schema to reset, or None to reset all schemas
        """
        try:
            with Session(self.engine) as session:
                if schema:
                    session.query(TableRescan).filter(
                        TableRescan.schema_name == schema
                    ).delete()
                    session.commit()
                    self.logger.debug("Reset rescan counts for schema %s", schema)
                else:
                    session.query(TableRescan).delete()
                    session.commit()
                    self.logger.debug("Reset rescan counts for all schemas")
        except SQLAlchemyError as e:
            self.logger.error("Failed to reset rescan counts: %s", e)
            raise

    def delete_table_state(self, schema: str, table_name: str) -> None:
        """Delete all state records for an excluded table.
        
        Removes ProcessedTable, FailedTable, TableProgress, and TableRescan records
        when a table is excluded from validation mid-run.
        
        Args:
            schema: Schema name
            table_name: Table name to delete state for
        """
        try:
            with Session(self.engine) as session:
                # Delete from ProcessedTable
                session.query(ProcessedTable).filter(
                    ProcessedTable.schema_name == schema,
                    ProcessedTable.table_name == table_name
                ).delete()
                
                # Delete from FailedTable
                session.query(FailedTable).filter(
                    FailedTable.schema_name == schema,
                    FailedTable.table_name == table_name
                ).delete()
                
                # Delete from TableProgress
                session.query(TableProgress).filter(
                    TableProgress.schema_name == schema,
                    TableProgress.table_name == table_name
                ).delete()
                
                # Delete from TableRescan
                session.query(TableRescan).filter(
                    TableRescan.schema_name == schema,
                    TableRescan.table_name == table_name
                ).delete()
                
                session.commit()
                self.logger.info("Deleted state records for %s.%s", schema, table_name)
        except SQLAlchemyError as e:
            self.logger.error("Failed to delete table state: %s", e)
            raise

    def get_table_progress(self, schema: str, table_name: str) -> Optional[Dict[str, Any]]:
        """Get progress information for a specific table.
        
        Args:
            schema: Schema name
            table_name: Table name
            
        Returns:
            Dict with table progress info (status, violations_found, stop_reason, is_partial, etc.),
            or None if table not found
        """
        try:
            with Session(self.engine) as session:
                progress = session.query(TableProgress).filter(
                    TableProgress.schema_name == schema,
                    TableProgress.table_name == table_name
                ).first()
                
                if progress:
                    return {
                        "schema_name": progress.schema_name,
                        "table_name": progress.table_name,
                        "status": progress.status,
                        "last_row_offset": progress.last_row_offset,
                        "violations_found": progress.violations_found,
                        "last_update": progress.last_update.isoformat() if progress.last_update else None,
                        "stop_reason": progress.stop_reason,
                        "is_partial": bool(progress.is_partial),
                        "last_row_written": progress.last_row_written,
                    }
                return None
        except SQLAlchemyError as e:
            self.logger.error("Failed to get table progress for %s.%s: %s", schema, table_name, e)
            return None

    def record_performance_change(
        self,
        run_id: int,
        setting_name: str,
        old_value: Any = None,
        new_value: Any = None,
        active_tables: Optional[List[str]] = None
    ) -> None:
        """Record a performance setting change for audit trail.
        
        Stores the change in PerformanceChangeLog with JSON-serialized values.
        
        Args:
            run_id: The current validation run ID
            setting_name: Name of the performance setting (e.g. 'max_clob_read_size_mb')
            old_value: Previous value of the setting
            new_value: New value of the setting
            active_tables: List of tables active at time of change
        """
        try:
            with Session(self.engine) as session:
                # Serialize values to JSON for flexible storage
                old_value_json = json.dumps(old_value, default=str) if old_value is not None else None
                new_value_json = json.dumps(new_value, default=str) if new_value is not None else None
                tables_json = json.dumps(active_tables or [])
                
                log_entry = PerformanceChangeLog(
                    run_id=run_id,
                    setting_name=setting_name,
                    old_value=old_value_json,
                    new_value=new_value_json,
                    timestamp=datetime.now(),
                    tables_active_at_change=tables_json
                )
                session.add(log_entry)
                session.commit()
                
                self.logger.debug(
                    "Recorded performance change: %s - old=%s, new=%s",
                    setting_name, old_value, new_value
                )
        except SQLAlchemyError as e:
            self.logger.error(
                "Failed to record performance change for %s: %s",
                setting_name, e
            )
            raise

    def get_performance_changes_for_run(self, run_id: int) -> List[Dict[str, Any]]:
        """Retrieve all performance setting changes for a specific run.
        
        Returns all changes in chronological order with deserialized values.
        
        Args:
            run_id: The validation run ID
            
        Returns:
            List of dicts with keys: setting_name, old_value, new_value, timestamp, tables_active
        """
        try:
            with Session(self.engine) as session:
                changes = session.query(PerformanceChangeLog).filter(
                    PerformanceChangeLog.run_id == run_id
                ).order_by(PerformanceChangeLog.timestamp.asc()).all()
                
                result = []
                for change in changes:
                    try:
                        # Deserialize JSON values
                        old_val = json.loads(change.old_value) if change.old_value else None
                        new_val = json.loads(change.new_value) if change.new_value else None
                        tables = json.loads(change.tables_active_at_change) if change.tables_active_at_change else []
                        
                        result.append({
                            'setting_name': change.setting_name,
                            'old_value': old_val,
                            'new_value': new_val,
                            'timestamp': change.timestamp.isoformat() if change.timestamp else None,
                            'tables_active': tables
                        })
                    except (json.JSONDecodeError, TypeError) as e:
                        self.logger.warning(
                            "Failed to deserialize performance change record: %s", e
                        )
                        # Still include the raw data if deserialization fails
                        result.append({
                            'setting_name': change.setting_name,
                            'old_value': change.old_value,
                            'new_value': change.new_value,
                            'timestamp': change.timestamp.isoformat() if change.timestamp else None,
                            'tables_active': change.tables_active_at_change,
                            'deserialization_error': str(e)
                        })
                
                return result
        except SQLAlchemyError as e:
            self.logger.error("Failed to retrieve performance changes for run %d: %s", run_id, e)
            return []



