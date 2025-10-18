"""
Prometheus metrics collection and management.

This module provides a centralized metrics collector that tracks
various system and business metrics for monitoring and observability.
"""

import time
from dataclasses import dataclass, field
from typing import Dict, List, Optional

from prometheus_client import (
    CONTENT_TYPE_LATEST,
    CollectorRegistry,
    Counter,
    Gauge,
    Histogram,
    Info,
    generate_latest,
)

from sharded_service.core.config import MetricsConfig, settings


@dataclass
class MetricsCollector:
    """
    Centralized metrics collector for Prometheus integration.

    Provides type-safe metric collection with automatic labeling
    and proper metric lifecycle management.
    """

    # Registry for this collector
    registry: CollectorRegistry = field(default_factory=CollectorRegistry)

    # Metrics instances
    _http_requests_total: Optional[Counter] = field(default=None, init=False)
    _http_request_duration: Optional[Histogram] = field(default=None, init=False)
    _shard_user_count: Optional[Gauge] = field(default=None, init=False)
    _shard_request_count: Optional[Counter] = field(default=None, init=False)
    _memory_usage_bytes: Optional[Gauge] = field(default=None, init=False)
    _active_connections: Optional[Gauge] = field(default=None, init=False)
    _system_uptime_seconds: Optional[Gauge] = field(default=None, init=False)
    _system_info: Optional[Info] = field(default=None, init=False)

    def __post_init__(self) -> None:
        """Initialize all metrics after dataclass creation."""
        if not settings.metrics_enabled:
            return

        # HTTP request metrics
        self._http_requests_total = Counter(
            MetricsConfig.HTTP_REQUESTS_TOTAL,
            "Total HTTP requests",
            [
                MetricsConfig.METHOD_LABEL,
                MetricsConfig.ENDPOINT_LABEL,
                MetricsConfig.STATUS_LABEL,
                MetricsConfig.SHARD_LABEL,
            ],
            registry=self.registry,
        )

        self._http_request_duration = Histogram(
            MetricsConfig.HTTP_REQUEST_DURATION,
            "HTTP request duration in seconds",
            [MetricsConfig.METHOD_LABEL, MetricsConfig.ENDPOINT_LABEL],
            buckets=MetricsConfig.DURATION_BUCKETS,
            registry=self.registry,
        )

        # Shard-specific metrics
        self._shard_user_count = Gauge(
            MetricsConfig.SHARD_USER_COUNT,
            "Number of users in each shard",
            [MetricsConfig.SHARD_LABEL],
            registry=self.registry,
        )

        self._shard_request_count = Counter(
            MetricsConfig.SHARD_REQUEST_COUNT,
            "Number of requests served by each shard",
            [MetricsConfig.SHARD_LABEL],
            registry=self.registry,
        )

        # System metrics
        self._memory_usage_bytes = Gauge(
            MetricsConfig.MEMORY_USAGE_BYTES,
            "Memory usage in bytes",
            ["component"],
            registry=self.registry,
        )

        self._active_connections = Gauge(
            MetricsConfig.ACTIVE_CONNECTIONS,
            "Number of active connections",
            registry=self.registry,
        )

        self._system_uptime_seconds = Gauge(
            MetricsConfig.SYSTEM_UPTIME_SECONDS,
            "System uptime in seconds",
            registry=self.registry,
        )

        # System information
        self._system_info = Info(
            "system_info", "System information", registry=self.registry
        )

        # Set initial system info
        self._system_info.info(
            {
                "version": "1.0.0",
                "service": "sharded-data-service",
                "num_shards": str(settings.num_shards),
            }
        )

    def record_http_request(
        self,
        method: str,
        endpoint: str,
        status_code: int,
        duration_seconds: float,
        shard_id: Optional[int] = None,
    ) -> None:
        """Record an HTTP request with all relevant metrics."""
        if not settings.metrics_enabled or not self._http_requests_total:
            return

        shard_label = str(shard_id) if shard_id is not None else "none"

        # Increment request counter
        self._http_requests_total.labels(
            method=method, endpoint=endpoint, status=str(status_code), shard=shard_label
        ).inc()

        # Record request duration
        if self._http_request_duration:
            self._http_request_duration.labels(
                method=method, endpoint=endpoint
            ).observe(duration_seconds)

    def update_shard_user_count(self, shard_id: int, count: int) -> None:
        """Update the user count for a specific shard."""
        if not settings.metrics_enabled or not self._shard_user_count:
            return

        self._shard_user_count.labels(shard=str(shard_id)).set(count)

    def increment_shard_requests(self, shard_id: int) -> None:
        """Increment the request count for a specific shard."""
        if not settings.metrics_enabled or not self._shard_request_count:
            return

        self._shard_request_count.labels(shard=str(shard_id)).inc()

    def update_memory_usage(self, component: str, bytes_used: int) -> None:
        """Update memory usage for a specific component."""
        if not settings.metrics_enabled or not self._memory_usage_bytes:
            return

        self._memory_usage_bytes.labels(component=component).set(bytes_used)

    def set_active_connections(self, count: int) -> None:
        """Set the current number of active connections."""
        if not settings.metrics_enabled or not self._active_connections:
            return

        self._active_connections.set(count)

    def update_uptime(self, uptime_seconds: float) -> None:
        """Update the system uptime metric."""
        if not settings.metrics_enabled or not self._system_uptime_seconds:
            return

        self._system_uptime_seconds.set(uptime_seconds)

    def update_all_shard_metrics(self, shard_stats: List[Dict[str, any]]) -> None:
        """Update all shard-related metrics from stats."""
        if not settings.metrics_enabled:
            return

        for stats in shard_stats:
            shard_id = stats["shard_id"]
            self.update_shard_user_count(shard_id, stats["user_count"])
            self.update_memory_usage(f"shard_{shard_id}", stats["memory_usage_bytes"])

    def get_metrics_output(self) -> str:
        """Generate Prometheus-formatted metrics output."""
        if not settings.metrics_enabled:
            return "# Metrics disabled\n"

        return generate_latest(self.registry).decode("utf-8")

    def get_content_type(self) -> str:
        """Get the appropriate content type for metrics response."""
        return CONTENT_TYPE_LATEST


class RequestTimer:
    """Context manager for timing HTTP requests."""

    def __init__(
        self,
        metrics_collector: MetricsCollector,
        method: str,
        endpoint: str,
        shard_id: Optional[int] = None,
    ):
        """Initialize the timer with request details."""
        self.metrics_collector = metrics_collector
        self.method = method
        self.endpoint = endpoint
        self.shard_id = shard_id
        self.start_time: Optional[float] = None
        self.status_code: int = 200  # Default to success

    def __enter__(self) -> "RequestTimer":
        """Start timing the request."""
        self.start_time = time.time()
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        """End timing and record metrics."""
        if self.start_time is None:
            return

        duration = time.time() - self.start_time

        # Determine status code from exception
        if exc_type is not None:
            self.status_code = getattr(exc_val, "status_code", 500)

        self.metrics_collector.record_http_request(
            method=self.method,
            endpoint=self.endpoint,
            status_code=self.status_code,
            duration_seconds=duration,
            shard_id=self.shard_id,
        )

    def set_status_code(self, status_code: int) -> None:
        """Set the HTTP status code for this request."""
        self.status_code = status_code


# Global metrics collector instance
metrics_collector = MetricsCollector()


def get_metrics_collector() -> MetricsCollector:
    """Get the global metrics collector instance."""
    return metrics_collector
