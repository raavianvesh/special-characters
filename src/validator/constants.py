"""Constants for Oracle Special Character Validator.

Only universal constants that don't change per deployment.
Configurable values should come from db_config.yaml instead.
"""

# ============================================================================
# UNIVERSAL TIME CONSTANTS (in seconds)
# ============================================================================
SECONDS_PER_MINUTE = 60
SECONDS_PER_HOUR = 3600
SECONDS_PER_DAY = 86400

# Time unit mappings for validation intervals (universal conversions)
TIME_UNIT_MULTIPLIERS = {
    's': 1,
    'm': SECONDS_PER_MINUTE,
    'h': SECONDS_PER_HOUR,
    'd': SECONDS_PER_DAY,
}

# ============================================================================
# UNIVERSAL VALIDATION CONSTRAINTS
# ============================================================================
# Minimum validation interval (1 minute)
MIN_VALIDATION_INTERVAL_SECONDS = SECONDS_PER_MINUTE

# Maximum validation interval (30 days)
MAX_VALIDATION_INTERVAL_SECONDS = 30 * SECONDS_PER_DAY

# ============================================================================
# UNIVERSAL RETRY CONFIGURATION
# ============================================================================
# Base for exponential backoff calculation
EXPONENTIAL_BACKOFF_BASE = 2

# ============================================================================
# UNIVERSAL FILE/LOG CONFIGURATION
# ============================================================================
# Default configuration file name
CONFIG_FILE_NAME = "db_config.yaml"

# State file names (with optional dry-run suffix)
STATE_FILE_NAME_TEMPLATE = "validation_state{}.json"
STATE_FILE_NAME_DRYRUN_SUFFIX = "_dryrun"

# ============================================================================
# OUTPUT DIRECTORIES
# ============================================================================
# Default output directory for validation results
DEFAULT_OUTPUT_DIR = "validation_results"

# Default log file name
DEFAULT_LOG_FILE = "validation.log"
