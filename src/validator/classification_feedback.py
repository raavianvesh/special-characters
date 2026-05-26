"""
Classification Feedback and Learning System.

AI learns from previous runs by caching classifications. If classification data
from a previous run is available, AI reuses it (avoiding redundant re-classification).
If data is absent, AI starts fresh.

IMPORTANT: Classifications are TEMPORARY (cleared by clean-all.sh)
    - Stored in: validation_results/SCHEMA/TABLE.yaml (per-table metadata)
    - Deleted by: clean-all.sh (via rm -rf validation_results/)
    - Scope: Persists until manual cleanup
    - Purpose: Allow AI to learn/remember what it classified before
    - User can start fresh anytime by running clean-all.sh

Behavior:
    Run 1: AI classifies columns A,B,C -> stored in TABLE.yaml
    Run 2: AI loads TABLE.yaml, finds existing classifications for A,B,C
           -> Uses cached classifications instead of re-running AI
    After cleanup: clean-all.sh deletes TABLE.yaml with classifications
    Run 3: AI starts fresh (no previous classifications to load)

This also supports user corrections (if user corrects AI mistakes):
    - User corrections stored in classification_corrections.yaml
    - Corrections have HIGHEST priority in get_type()
    - Also deleted with clean-all.sh

File Locations:
    - AI-learned classifications: validation_results/SCHEMA/TABLE.yaml (per-table)
    - User corrections: validation_results/classification_corrections.yaml
    - Permanent mappings: db_config.yaml -> column_classifications (survives cleanup)
"""

import logging
import yaml
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, Optional


class ClassificationFeedbackManager:
    """Manages user-provided classification corrections (temporary feedback).
    
    IMPORTANT: This is for USER CORRECTIONS, not AI learning
        - Purpose: Allow users to fix AI mistakes quickly within a session
        - Storage: validation_results/classification_corrections.yaml
        - Deleted by: clean-all.sh removes entire validation_results/
        - Scope: Temporary until manual cleanup
    
    For AI LEARNING (caching previous classifications):
        - AI classifications are stored in per-table YAML files
        - Location: validation_results/SCHEMA/TABLE.yaml (managed by MetadataManager)
        - On next run: AI checks these files first, uses cached classifications
        - No user action needed; happens automatically
        - Also deleted by clean-all.sh
    
    Thread Safety:
        Safe for concurrent read operations. Write operations should be
        serialized to prevent race conditions on feedback file updates.
    
    Attributes:
        feedback_file: Path to classification_corrections.yaml
        corrections: Dict mapping SCHEMA.TABLE.COLUMN -> {corrected_type, ...}
        logger: Logger instance
    """
    
    def __init__(self, output_dir: Path = None):
        """Initialize feedback manager.
        
        Args:
            output_dir: Directory where classification_corrections.yaml is stored.
                       Defaults to validation_results/ if not provided.
        """
        self.logger = logging.getLogger(__name__)
        
        if output_dir is None:
            output_dir = Path("validation_results")
        
        self.output_dir = Path(output_dir)
        self.feedback_file = self.output_dir / "classification_corrections.yaml"
        self.corrections: Dict[str, Dict[str, Any]] = {}
        
        # Load existing corrections
        self._load_corrections()
    
    def _load_corrections(self) -> None:
        """Load user corrections from YAML file if it exists."""
        if not self.feedback_file.exists():
            self.logger.debug("No existing corrections file: %s", self.feedback_file)
            return
        
        try:
            with open(self.feedback_file, 'r', encoding='utf-8') as f:
                data = yaml.safe_load(f)
            
            if not data:
                self.logger.debug("Corrections file is empty: %s", self.feedback_file)
                return
            
            # Flatten schema.table.column hierarchy into dot-notation keys
            for schema, schema_data in data.items():
                if not isinstance(schema_data, dict):
                    continue
                
                for table, table_data in schema_data.items():
                    if not isinstance(table_data, dict):
                        continue
                    
                    for column, correction in table_data.items():
                        if isinstance(correction, dict):
                            key = f"{schema}.{table}.{column}".upper()
                            self.corrections[key] = correction
            
            self.logger.info(
                "Loaded %d classification corrections from %s",
                len(self.corrections),
                self.feedback_file
            )
        except Exception as e:
            self.logger.error(
                "Failed to load classification corrections from %s: %s",
                self.feedback_file, str(e)
            )
    
    def get_correction(
        self,
        schema: str,
        table: str,
        column: str,
        normalize_case: bool = True
    ) -> Optional[Dict[str, Any]]:
        """Get correction for a column if one exists.
        
        Args:
            schema: Database schema name.
            table: Table name.
            column: Column name.
            normalize_case: Whether to uppercase the key (matches config behavior).
        
        Returns:
            Dict with keys {corrected_type, from_type, timestamp, note} if
            correction exists, None otherwise.
        """
        key = f"{schema}.{table}.{column}"
        if normalize_case:
            key = key.upper()
        
        if key in self.corrections:
            correction = self.corrections[key]
            self.logger.debug(
                "Using corrected classification for %s: %s -> %s",
                key, correction.get("from_type"), correction.get("corrected_type")
            )
            return correction
        
        return None
    
    def record_correction(
        self,
        schema: str,
        table: str,
        column: str,
        corrected_type: str,
        from_type: str,
        note: str = "",
        normalize_case: bool = True
    ) -> None:
        """Record a user correction for future runs.
        
        User signals that the AI/pattern classification was wrong
        and provides the correct classification. This prevents AI
        from making the same mistake on next run.
        
        Args:
            schema: Database schema name.
            table: Table name.
            column: Column name.
            corrected_type: Correct classification type (what user wants).
            from_type: Previous classification (what AI/patterns predicted).
            note: Optional explanation of the correction.
            normalize_case: Whether to uppercase the key.
        """
        key = f"{schema}.{table}.{column}"
        if normalize_case:
            key = key.upper()
        
        self.corrections[key] = {
            "corrected_type": corrected_type,
            "from_type": from_type,
            "timestamp": datetime.now().isoformat(),
            "note": note
        }
        
        self.logger.info(
            "Recorded classification correction: %s -> %s (previously: %s)",
            key, corrected_type, from_type
        )
        
        # Persist to file
        self._save_corrections()
    
    def _save_corrections(self) -> None:
        """Save corrections to YAML file.
        
        Rebuilds the hierarchical schema.table.column structure
        from flat keys and writes to classification_corrections.yaml.
        """
        try:
            # Rebuild hierarchical structure
            data = {}
            
            for key, correction in self.corrections.items():
                parts = key.split('.')
                if len(parts) != 3:
                    self.logger.warning(
                        "Invalid correction key format: %s (expected SCHEMA.TABLE.COLUMN)",
                        key
                    )
                    continue
                
                schema, table, column = parts
                
                if schema not in data:
                    data[schema] = {}
                if table not in data[schema]:
                    data[schema][table] = {}
                
                data[schema][table][column] = correction
            
            # Ensure output directory exists
            self.output_dir.mkdir(parents=True, exist_ok=True)
            
            # Write to file
            with open(self.feedback_file, 'w', encoding='utf-8') as f:
                yaml.dump(
                    data,
                    f,
                    default_flow_style=False,
                    allow_unicode=True,
                    sort_keys=False
                )
            
            self.logger.debug(
                "Saved %d classification corrections to %s",
                len(self.corrections),
                self.feedback_file
            )
        except Exception as e:
            self.logger.error(
                "Failed to save classification corrections to %s: %s",
                self.feedback_file, str(e)
            )
    
    def clear_correction(
        self,
        schema: str,
        table: str,
        column: str,
        normalize_case: bool = True
    ) -> bool:
        """Remove a correction (revert to AI/pattern classification).
        
        Args:
            schema: Database schema name.
            table: Table name.
            column: Column name.
            normalize_case: Whether to uppercase the key.
        
        Returns:
            True if correction was removed, False if didn't exist.
        """
        key = f"{schema}.{table}.{column}"
        if normalize_case:
            key = key.upper()
        
        if key in self.corrections:
            removed = self.corrections.pop(key)
            self.logger.info(
                "Cleared classification correction for %s (was: %s -> %s)",
                key, removed.get("from_type"), removed.get("corrected_type")
            )
            self._save_corrections()
            return True
        
        return False
    
    def list_corrections(self, schema: Optional[str] = None) -> Dict[str, Dict[str, Any]]:
        """List all corrections, optionally filtered by schema.
        
        Args:
            schema: Optional schema to filter by. If None, returns all.
        
        Returns:
            Dict mapping SCHEMA.TABLE.COLUMN -> {corrected_type, from_type, ...}
        """
        if schema is None:
            return self.corrections.copy()
        
        schema_upper = schema.upper()
        return {
            k: v for k, v in self.corrections.items()
            if k.startswith(f"{schema_upper}.")
        }
    
    def get_stats(self) -> Dict[str, Any]:
        """Get statistics about current corrections.
        
        Returns:
            Dict with stats like total corrections, corrections per schema, etc.
        """
        by_schema = {}
        for key in self.corrections:
            schema = key.split('.')[0]
            by_schema[schema] = by_schema.get(schema, 0) + 1
        
        return {
            "total_corrections": len(self.corrections),
            "by_schema": by_schema,
            "file_path": str(self.feedback_file.absolute())
        }
