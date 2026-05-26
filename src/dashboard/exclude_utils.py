import yaml
import logging
from pathlib import Path
from fnmatch import fnmatch

logger = logging.getLogger(__name__)

def get_exclude_tables(config_path: Path, schema: str = "VBMSUI"):
    """Load exclude_tables patterns from config YAML file.
    
    Args:
        config_path: Absolute path to db_config.yaml
        schema: Schema name to filter (default: VBMSUI)
    
    Returns:
        List of uppercase exclude patterns, or empty list if config not found
    """
    try:
        if not config_path.exists():
            logger.warning(f"Config file not found: {config_path}")
            return []
        with open(config_path, 'r') as f:
            config = yaml.safe_load(f)
        filtering = config.get('filtering', {})
        schema_filter = filtering.get(schema, {})
        return [pattern.upper() for pattern in schema_filter.get('exclude_tables', [])]
    except Exception as e:
        logger.error(f"Error loading exclude_tables from {config_path}: {e}")
        return []
