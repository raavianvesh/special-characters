#!/usr/bin/env python3
"""
Scheduler Daemon Entrypoint.

Standalone script to run the periodic validation scheduler as a separate
process with logging, PID file management, and graceful shutdown.

Usage:
    python scheduler_daemon.py [config_path] [output_dir]
    python -m validator.scheduler_daemon [config_path] [output_dir]

Examples:
    python scheduler_daemon.py db_config.yaml validation_results/
    python scheduler_daemon.py  # Uses defaults
"""

import argparse
import logging
import sys
from pathlib import Path

# Handle both direct script execution and module import
try:
    from .scheduler import ValidationScheduler
except ImportError:
    # If running as a script (not as a module), add parent to path
    sys.path.insert(0, str(Path(__file__).parent.parent))
    from validator.scheduler import ValidationScheduler


def setup_logging(output_dir: Path) -> logging.Logger:
    """Setup logging to file and console.
    
    Args:
        output_dir: Directory for log files
    
    Returns:
        Logger instance
    """
    output_dir.mkdir(parents=True, exist_ok=True)
    log_file = output_dir / "scheduler.log"
    
    logger = logging.getLogger("scheduler_daemon")
    logger.setLevel(logging.DEBUG)
    
    # File handler (DEBUG level)
    file_handler = logging.FileHandler(log_file)
    file_handler.setLevel(logging.DEBUG)
    file_formatter = logging.Formatter(
        '%(asctime)s - %(name)s - %(levelname)s - %(message)s'
    )
    file_handler.setFormatter(file_formatter)
    
    # Console handler (INFO level)
    console_handler = logging.StreamHandler(sys.stdout)
    console_handler.setLevel(logging.INFO)
    console_formatter = logging.Formatter(
        '%(asctime)s - %(levelname)s - %(message)s'
    )
    console_handler.setFormatter(console_formatter)
    
    logger.addHandler(file_handler)
    logger.addHandler(console_handler)
    
    return logger


def write_pid_file(pid_file: Path, pid: int) -> None:
    """Write PID to file for process management.
    
    Args:
        pid_file: Path to PID file
        pid: Process ID
    """
    pid_file.parent.mkdir(parents=True, exist_ok=True)
    pid_file.write_text(str(pid))


def main():
    """Main entry point for scheduler daemon."""
    parser = argparse.ArgumentParser(
        description="Periodic Validation Scheduler Daemon",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  python scheduler_daemon.py                           # Uses db_config.yaml in current dir
  python scheduler_daemon.py /path/to/db_config.yaml   # Custom config path
  python scheduler_daemon.py config.yaml output/       # Custom config and output dir
        """
    )
    
    parser.add_argument(
        "config",
        nargs="?",
        default="db_config.yaml",
        help="Path to db_config.yaml (default: db_config.yaml)",
    )
    
    parser.add_argument(
        "output",
        nargs="?",
        default="validation_results",
        help="Output directory for validation results (default: validation_results)",
    )
    
    parser.add_argument(
        "--pid-file",
        default="validation_results/scheduler.pid",
        help="Path to PID file for process management (default: validation_results/scheduler.pid)",
    )
    
    parser.add_argument(
        "--log-level",
        choices=["DEBUG", "INFO", "WARNING", "ERROR"],
        default="INFO",
        help="Console log level (default: INFO)",
    )
    
    args = parser.parse_args()
    
    config_path = Path(args.config).resolve()
    output_dir = Path(args.output).resolve()
    pid_file = Path(args.pid_file).resolve()
    
    # Setup logging
    logger = setup_logging(output_dir)
    logger.setLevel(getattr(logging, args.log_level))
    
    # Write PID file
    try:
        import os
        write_pid_file(pid_file, os.getpid())
        logger.info("PID file written to %s", pid_file)
    except Exception as e:
        logger.warning("Failed to write PID file: %s", str(e))
    
    # Validate config file exists
    if not config_path.exists():
        logger.error("Config file not found: %s", config_path)
        sys.exit(1)
    
    logger.info("Starting scheduler daemon")
    logger.info("  Config: %s", config_path)
    logger.info("  Output: %s", output_dir)
    logger.info("  Log: %s", output_dir / "scheduler.log")
    
    try:
        # Create and start scheduler
        scheduler = ValidationScheduler(config_path, output_dir)
        scheduler.start()
    
    except KeyboardInterrupt:
        logger.info("Received interrupt, shutting down")
        sys.exit(0)
    except Exception as e:
        logger.error("Scheduler failed: %s", str(e), exc_info=True)
        sys.exit(1)
    finally:
        # Clean up PID file
        try:
            pid_file.unlink(missing_ok=True)
            logger.debug("PID file cleaned up")
        except Exception as e:
            logger.warning("Failed to clean up PID file: %s", str(e))


if __name__ == "__main__":
    main()
