"""Configuration reload monitoring and metrics.

Tracks configuration reload operations, success/failure rates, and
provides observability into hot-reload effectiveness.

Metrics tracked:
- Total reloads attempted
- Successful reloads
- Failed reloads with errors
- Reload latency
- Time since last reload
- Configuration changes detected
"""

import logging
import time
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Dict, List, Optional, Any
from collections import defaultdict


@dataclass
class ReloadMetrics:
    """Metrics for a single reload operation.
    
    Attributes:
        timestamp: When the reload occurred
        duration_ms: How long the reload took
        success: Whether reload succeeded
        error: Error message if failed
        sections_changed: Which config sections changed
        config_hash: Hash of reloaded config
    """
    timestamp: datetime
    duration_ms: float
    success: bool
    error: Optional[str] = None
    sections_changed: List[str] = field(default_factory=list)
    config_hash: str = ""
    
    def to_dict(self) -> Dict[str, Any]:
        """Convert to dictionary."""
        return {
            'timestamp': self.timestamp.isoformat(),
            'duration_ms': self.duration_ms,
            'success': self.success,
            'error': self.error,
            'sections_changed': self.sections_changed,
            'config_hash': self.config_hash,
        }


class ConfigReloadMonitor:
    """Monitors configuration reload operations.
    
    Tracks metrics for all reload operations and provides aggregated statistics.
    
    Attributes:
        total_reloads: Total reload attempts
        successful_reloads: Successful reload count
        failed_reloads: Failed reload count
        last_reload_time: When last reload occurred
        reload_history: List of recent reload metrics
        config_change_count: Number of distinct config changes detected
    """
    
    def __init__(self, max_history: int = 100):
        """Initialize monitor.
        
        Args:
            max_history: Max reload events to keep in history
        """
        self.total_reloads = 0
        self.successful_reloads = 0
        self.failed_reloads = 0
        self.last_reload_time: Optional[datetime] = None
        self.last_reload_duration_ms: float = 0.0
        self.reload_history: List[ReloadMetrics] = []
        self.config_change_count: int = 0
        self.sections_changed_counts: Dict[str, int] = defaultdict(int)
        self._max_history = max_history
        self.logger = logging.getLogger(__name__)
    
    def record_reload_start(self) -> float:
        """Record start of reload operation.
        
        Returns:
            Start timestamp for use with record_reload_end()
        """
        return time.time()
    
    def record_reload_end(
        self,
        start_time: float,
        success: bool,
        sections_changed: Optional[List[str]] = None,
        error: Optional[str] = None,
        config_hash: str = ""
    ) -> ReloadMetrics:
        """Record end of reload operation.
        
        Args:
            start_time: Start timestamp from record_reload_start()
            success: Whether reload succeeded
            sections_changed: List of config sections that changed
            error: Error message if failed
            config_hash: Hash of reloaded config
            
        Returns:
            ReloadMetrics object with recorded data
        """
        now = datetime.utcnow()
        duration_ms = (time.time() - start_time) * 1000
        
        self.total_reloads += 1
        if success:
            self.successful_reloads += 1
        else:
            self.failed_reloads += 1
        
        self.last_reload_time = now
        self.last_reload_duration_ms = duration_ms
        
        if sections_changed:
            self.config_change_count += 1
            for section in sections_changed:
                self.sections_changed_counts[section] += 1
        
        metrics = ReloadMetrics(
            timestamp=now,
            duration_ms=duration_ms,
            success=success,
            error=error,
            sections_changed=sections_changed or [],
            config_hash=config_hash,
        )
        
        self.reload_history.append(metrics)
        if len(self.reload_history) > self._max_history:
            self.reload_history = self.reload_history[-self._max_history:]
        
        return metrics
    
    def get_stats(self) -> Dict[str, Any]:
        """Get aggregated reload statistics.
        
        Returns:
            Dict with statistics
        """
        if self.total_reloads == 0:
            success_rate = 0.0
        else:
            success_rate = (self.successful_reloads / self.total_reloads) * 100
        
        # Calculate average duration
        if self.reload_history:
            avg_duration = sum(m.duration_ms for m in self.reload_history) / len(self.reload_history)
        else:
            avg_duration = 0.0
        
        # Time since last reload
        if self.last_reload_time:
            time_since_last = (datetime.utcnow() - self.last_reload_time).total_seconds()
        else:
            time_since_last = None
        
        return {
            'total_reloads': self.total_reloads,
            'successful_reloads': self.successful_reloads,
            'failed_reloads': self.failed_reloads,
            'success_rate_percent': success_rate,
            'last_reload_time': self.last_reload_time.isoformat() if self.last_reload_time else None,
            'last_reload_duration_ms': self.last_reload_duration_ms,
            'average_reload_duration_ms': avg_duration,
            'time_since_last_reload_seconds': time_since_last,
            'config_change_count': self.config_change_count,
            'sections_changed_counts': dict(self.sections_changed_counts),
        }
    
    def is_stale(self, max_age_minutes: int = 60) -> bool:
        """Check if configuration reload is stale (hasn't reloaded in a while).
        
        Useful for alerting that hot-reload may not be working.
        
        Args:
            max_age_minutes: Max time since last reload before considered stale
            
        Returns:
            True if reload is older than max_age_minutes
        """
        if not self.last_reload_time:
            return True  # Never reloaded = stale
        
        age = datetime.utcnow() - self.last_reload_time
        return age > timedelta(minutes=max_age_minutes)
    
    def get_health_status(self) -> Dict[str, Any]:
        """Get overall health status of reload system.
        
        Returns:
            Dict with health information
        """
        stats = self.get_stats()
        
        # Determine health status
        if self.total_reloads == 0:
            health = "unknown"  # No reloads yet
        elif stats['success_rate_percent'] >= 95:
            health = "healthy"
        elif stats['success_rate_percent'] >= 80:
            health = "degraded"  # Some failures but mostly working
        else:
            health = "unhealthy"  # Too many failures
        
        return {
            'status': health,
            'success_rate_percent': stats['success_rate_percent'],
            'total_reloads': self.total_reloads,
            'failed_reloads': self.failed_reloads,
            'last_reload_time': stats['last_reload_time'],
            'is_stale': self.is_stale(),
        }
    
    def get_history(self) -> List[Dict[str, Any]]:
        """Get reload operation history.
        
        Returns:
            List of recent reload metrics as dicts
        """
        return [m.to_dict() for m in self.reload_history[-20:]]  # Last 20


# Global reload monitor instance
_global_reload_monitor: Optional[ConfigReloadMonitor] = None


def get_global_reload_monitor() -> ConfigReloadMonitor:
    """Get global configuration reload monitor.
    
    Creates if not yet initialized.
    
    Returns:
        Global ConfigReloadMonitor instance
    """
    global _global_reload_monitor
    if _global_reload_monitor is None:
        _global_reload_monitor = ConfigReloadMonitor()
    return _global_reload_monitor
