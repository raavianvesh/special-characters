#!/usr/bin/env python3
"""
Scheduler Administration Tool.

Provides CLI commands for managing scheduler jobs when the persistent jobstore
needs manual intervention:
- List all scheduled jobs
- Remove specific jobs
- Disable/enable jobs
- Purge old jobs
- View job execution history

Usage:
    python scheduler_admin.py list                    # List all jobs
    python scheduler_admin.py remove <job_id>         # Remove a job
    python scheduler_admin.py disable <job_id>        # Disable a job
    python scheduler_admin.py enable <job_id>         # Re-enable a job
    python scheduler_admin.py purge [--dry-run]       # Remove old/failed jobs
    python scheduler_admin.py info <job_id>           # Show job details
    python scheduler_admin.py reset [--confirm]       # Reset all jobs
"""

import argparse
import logging
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, Optional

try:
    from sqlalchemy import create_engine, inspect, text
    from sqlalchemy.orm import sessionmaker
    SQLALCHEMY_AVAILABLE = True
except ImportError:
    SQLALCHEMY_AVAILABLE = False


class SchedulerAdmin:
    """Manages scheduler jobstore directly."""
    
    def __init__(self, jobstore_db: Path, log_level: str = "INFO"):
        """Initialize admin tool.
        
        Args:
            jobstore_db: Path to scheduler.db file
            log_level: Logging level (DEBUG, INFO, WARNING, ERROR)
        """
        self.jobstore_db = Path(jobstore_db)
        self.logger = self._setup_logging(log_level)
        self.engine = None
        self.session = None
        
        if not SQLALCHEMY_AVAILABLE:
            self.logger.error("SQLAlchemy not installed. Install with: pip install SQLAlchemy")
            sys.exit(1)
        
        if not self.jobstore_db.exists():
            self.logger.error("Jobstore database not found at %s", self.jobstore_db)
            self.logger.error("Make sure scheduler is initialized: python src/validator/scheduler_daemon.py")
            sys.exit(1)
    
    @staticmethod
    def _setup_logging(log_level: str) -> logging.Logger:
        """Setup logging."""
        logger = logging.getLogger("SchedulerAdmin")
        handler = logging.StreamHandler()
        formatter = logging.Formatter(
            '%(asctime)s - %(name)s - %(levelname)s - %(message)s'
        )
        handler.setFormatter(formatter)
        logger.addHandler(handler)
        logger.setLevel(getattr(logging, log_level.upper(), logging.INFO))
        return logger
    
    def connect(self) -> None:
        """Connect to jobstore database."""
        try:
            db_url = f"sqlite:///{self.jobstore_db}"
            self.engine = create_engine(db_url, echo=False)
            Session = sessionmaker(bind=self.engine)
            self.session = Session()
            self.logger.debug("Connected to jobstore at %s", self.jobstore_db)
        except Exception as e:
            self.logger.error("Failed to connect to jobstore: %s", str(e))
            sys.exit(1)
    
    def disconnect(self) -> None:
        """Disconnect from jobstore."""
        if self.session:
            self.session.close()
        if self.engine:
            self.engine.dispose()
    
    def list_jobs(self) -> None:
        """List all scheduled jobs."""
        self.connect()
        try:
            result = self.session.execute(
                text("SELECT id, name, trigger FROM apscheduler_jobs ORDER BY id")
            )
            
            jobs = result.fetchall()
            if not jobs:
                print("No scheduled jobs found.")
                return
            
            print(f"\nTotal jobs: {len(jobs)}\n")
            print(f"{'Job ID':<40} {'Name':<30} {'Trigger':<40}")
            print("-" * 110)
            
            for job_id, name, trigger in jobs:
                trigger_str = trigger if trigger else "N/A"
                # Truncate long values
                job_id = str(job_id)[:39]
                name = str(name)[:29]
                trigger_str = str(trigger_str)[:39]
                
                print(f"{job_id:<40} {name:<30} {trigger_str:<40}")
            
            print()
        except Exception as e:
            self.logger.error("Failed to list jobs: %s", str(e))
        finally:
            self.disconnect()
    
    def get_job_info(self, job_id: str) -> None:
        """Get detailed info about a job."""
        self.connect()
        try:
            result = self.session.execute(
                text("SELECT id, name, trigger, next_run_time FROM apscheduler_jobs WHERE id = :id"),
                {"id": job_id}
            )
            
            job = result.fetchone()
            if not job:
                print(f"Job '{job_id}' not found.")
                return
            
            job_id, name, trigger, next_run_time = job
            
            print(f"\nJob Details")
            print("-" * 50)
            print(f"  ID:              {job_id}")
            print(f"  Name:            {name}")
            print(f"  Trigger:         {trigger}")
            if next_run_time:
                print(f"  Next run:        {next_run_time} UTC")
            else:
                print(f"  Next run:        Not scheduled")
            print()
        except Exception as e:
            self.logger.error("Failed to get job info: %s", str(e))
        finally:
            self.disconnect()
    
    def remove_job(self, job_id: str) -> None:
        """Remove a job from the scheduler."""
        self.connect()
        try:
            # First check if job exists
            result = self.session.execute(
                text("SELECT id, name FROM apscheduler_jobs WHERE id = :id"),
                {"id": job_id}
            )
            job = result.fetchone()
            
            if not job:
                print(f"Job '{job_id}' not found.")
                self.disconnect()
                return
            
            # Delete the job
            self.session.execute(
                text("DELETE FROM apscheduler_jobs WHERE id = :id"),
                {"id": job_id}
            )
            self.session.commit()
            
            print(f"Removed job '{job_id}': {job[1]}")
            self.logger.info("Removed job %s", job_id)
        except Exception as e:
            self.session.rollback()
            self.logger.error("Failed to remove job: %s", str(e))
        finally:
            self.disconnect()
    
    def reset_all_jobs(self, confirm: bool = False) -> None:
        """Delete all jobs from the scheduler.
        
        Args:
            confirm: If True, don't prompt for confirmation
        """
        if not confirm:
            response = input("WARNING: This will delete ALL scheduled jobs. Continue? [yes/no]: ")
            if response.lower() != "yes":
                print("Cancelled.")
                return
        
        self.connect()
        try:
            result = self.session.execute(text("SELECT COUNT(*) FROM apscheduler_jobs"))
            count = result.scalar()
            
            if count == 0:
                print("No jobs to reset.")
                self.disconnect()
                return
            
            self.session.execute(text("DELETE FROM apscheduler_jobs"))
            self.session.commit()
            
            print(f"Deleted {count} job(s).")
            self.logger.info("Reset all jobs (%d deleted)", count)
        except Exception as e:
            self.session.rollback()
            self.logger.error("Failed to reset jobs: %s", str(e))
        finally:
            self.disconnect()
    
    def purge_old_jobs(self, days: int = 30, dry_run: bool = False) -> None:
        """Remove jobs that haven't run in N days.
        
        Args:
            days: Remove jobs not run in this many days
            dry_run: If True, show what would be deleted without deleting
        """
        self.connect()
        try:
            # Note: APScheduler stores next_run_time but not last_run_time in basic config
            # This is a limitation of the simple jobstore
            print(f"\nNote: Jobstore doesn't track last_run_time in basic config.")
            print(f"To clean up stale jobs, remove them manually:")
            print(f"  python scheduler_admin.py remove <job_id>")
            print()
            
            result = self.session.execute(text("SELECT id, name FROM apscheduler_jobs"))
            jobs = result.fetchall()
            
            if not jobs:
                print("No jobs found.")
                return
            
            print(f"Active jobs ({len(jobs)}):")
            for job_id, name in jobs:
                print(f"  - {job_id}: {name}")
            print()
        except Exception as e:
            self.logger.error("Failed to purge jobs: %s", str(e))
        finally:
            self.disconnect()
    
    def show_help(self) -> None:
        """Show command help."""
        print("""
Scheduler Admin - Manage APScheduler Jobstore

Commands:
  list                  List all scheduled jobs
  info <job_id>         Show detailed info about a job
  remove <job_id>       Remove a specific job
  reset [--confirm]     Delete all jobs (prompts unless --confirm)
  purge [--dry-run]     Clean up old/stale jobs
  help                  Show this help message

Examples:
  python scheduler_admin.py list
  python scheduler_admin.py info validate-vbmsui
  python scheduler_admin.py remove validate-vbmsui
  python scheduler_admin.py reset --confirm

Note: 
  Jobs are managed via db_config.yaml. To disable validation for a schema:
  
  schema_scheduling:
    SCHEMA_NAME:
      enabled: false
  
  Or for a specific table:
  
  schema_scheduling:
    SCHEMA_NAME:
      tables:
        TABLE_NAME:
          enabled: false
  
  Then restart the scheduler daemon. The job will be automatically removed.
        """)


def main():
    """Main entry point."""
    parser = argparse.ArgumentParser(
        description="Scheduler Administration Tool",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  python scheduler_admin.py list
  python scheduler_admin.py info validate-vbmsui
  python scheduler_admin.py remove validate-vbmsui
  python scheduler_admin.py reset --confirm

Configuration:
  Disable validation for a schema by adding to db_config.yaml:
  
  schema_scheduling:
    SCHEMA_NAME:
      enabled: false
  
  Restart scheduler daemon to apply changes.
        """
    )
    
    parser.add_argument("command", nargs="?", default="help",
                       choices=["list", "info", "remove", "reset", "purge", "help"],
                       help="Command to execute")
    parser.add_argument("job_id", nargs="?", default=None,
                       help="Job ID (for info/remove commands)")
    parser.add_argument("--confirm", action="store_true",
                       help="Confirm destructive operations without prompting")
    parser.add_argument("--dry-run", action="store_true",
                       help="Show what would be done without doing it")
    parser.add_argument("--log-level", default="INFO",
                       choices=["DEBUG", "INFO", "WARNING", "ERROR"],
                       help="Logging level")
    parser.add_argument("--jobstore", default="validation_results/scheduler.db",
                       help="Path to scheduler.db file")
    
    args = parser.parse_args()
    
    # Create admin tool
    admin = SchedulerAdmin(args.jobstore, args.log_level)
    
    # Execute command
    if args.command == "help":
        admin.show_help()
    elif args.command == "list":
        admin.list_jobs()
    elif args.command == "info":
        if not args.job_id:
            print("Error: job_id required for 'info' command")
            sys.exit(1)
        admin.get_job_info(args.job_id)
    elif args.command == "remove":
        if not args.job_id:
            print("Error: job_id required for 'remove' command")
            sys.exit(1)
        admin.remove_job(args.job_id)
    elif args.command == "reset":
        admin.reset_all_jobs(confirm=args.confirm)
    elif args.command == "purge":
        admin.purge_old_jobs(dry_run=args.dry_run)


if __name__ == "__main__":
    main()
