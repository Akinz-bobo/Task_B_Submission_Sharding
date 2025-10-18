"""
Configuration management for the sharded data service.

This module handles environment variables, configuration validation,
and provides typed configuration objects for the application.
"""

import os
from typing import Dict, List, Optional

from pydantic import Field, validator
from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    """Application settings with environment variable support."""

    # Core sharding configuration
    num_shards: int = Field(
        default=4, description="Number of shards for data distribution", ge=1, le=1024
    )

    # Server configuration
    host: str = Field(default="0.0.0.0", description="Host to bind the server to")
    port: int = Field(
        default=8080, description="Port to bind the server to", ge=1, le=65535
    )
    workers: int = Field(
        default=1, description="Number of uvicorn workers", ge=1, le=32
    )

    # Performance limits
    max_users_per_shard: int = Field(
        default=10_000, description="Maximum users per shard before warnings", ge=100
    )
    max_memory_mb: int = Field(
        default=512, description="Maximum memory usage in MB before warnings", ge=64
    )
    max_payload_size_kb: int = Field(
        default=1024,  # Increased from 50KB to 1MB
        description="Maximum payload size per request in KB",
        ge=1,
        le=10240,  # Up to 10MB max
    )

    # Validation patterns
    user_id_pattern: str = Field(
        default=r"^[a-zA-Z0-9._@-]+$",  # Supports emails, domains, and international chars
        description="Regex pattern for userId validation",
    )
    user_id_min_length: int = Field(
        default=1, description="Minimum userId length", ge=1
    )
    user_id_max_length: int = Field(
        default=100, description="Maximum userId length", le=255
    )

    # Shard balance monitoring
    shard_imbalance_threshold: float = Field(
        default=1.5,
        description="Alert threshold for shard imbalance ratio",
        gt=1.0,
        le=5.0,
    )

    # Rate limiting
    rate_limit_per_minute: int = Field(
        default=100, description="Requests per minute per IP", ge=1
    )
    rate_limit_burst: int = Field(
        default=10, description="Burst allowance for rate limiting", ge=1
    )

    # Monitoring and observability
    metrics_enabled: bool = Field(
        default=True, description="Enable Prometheus metrics collection"
    )
    log_level: str = Field(default="INFO", description="Logging level")
    enable_access_logs: bool = Field(
        default=True, description="Enable HTTP access logs"
    )

    # Security
    cors_origins: List[str] = Field(default=["*"], description="Allowed CORS origins")
    trusted_hosts: List[str] = Field(default=["*"], description="Trusted host headers")

    # Health checks
    health_check_interval: int = Field(
        default=30, description="Health check interval in seconds", ge=5
    )

    # Development settings
    debug: bool = Field(default=False, description="Enable debug mode")
    reload: bool = Field(
        default=False, description="Enable auto-reload for development"
    )

    @validator("log_level")
    def validate_log_level(cls, v: str) -> str:
        """Validate log level is valid."""
        valid_levels = {"DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"}
        if v.upper() not in valid_levels:
            raise ValueError(f"Log level must be one of: {valid_levels}")
        return v.upper()

    @validator("cors_origins")
    def validate_cors_origins(cls, v: List[str]) -> List[str]:
        """Validate CORS origins format."""
        for origin in v:
            if origin != "*" and not (
                origin.startswith("http://") or origin.startswith("https://")
            ):
                raise ValueError(f"Invalid CORS origin format: {origin}")
        return v

    class Config:
        """Pydantic configuration for settings."""

        env_prefix = "SHARDED_SERVICE_"
        case_sensitive = False
        env_file = ".env"
        env_file_encoding = "utf-8"


class MetricsConfig:
    """Configuration for Prometheus metrics."""

    # Metric names
    HTTP_REQUESTS_TOTAL = "http_requests_total"
    HTTP_REQUEST_DURATION = "http_request_duration_seconds"
    SHARD_USER_COUNT = "shard_user_count"
    SHARD_REQUEST_COUNT = "shard_request_count"
    MEMORY_USAGE_BYTES = "memory_usage_bytes"
    ACTIVE_CONNECTIONS = "active_connections"
    SYSTEM_UPTIME_SECONDS = "system_uptime_seconds"

    # Metric labels
    SHARD_LABEL = "shard"
    METHOD_LABEL = "method"
    ENDPOINT_LABEL = "endpoint"
    STATUS_LABEL = "status"

    # Histogram buckets for request duration
    DURATION_BUCKETS = [
        0.001,  # 1ms
        0.005,  # 5ms
        0.01,  # 10ms
        0.025,  # 25ms
        0.05,  # 50ms
        0.1,  # 100ms
        0.25,  # 250ms
        0.5,  # 500ms
        1.0,  # 1s
        2.5,  # 2.5s
        5.0,  # 5s
        10.0,  # 10s
    ]


_cached_settings: Optional[Settings] = None
_cached_env_info: Optional[Dict[str, str]] = None


def get_settings() -> Settings:
    """Get application settings with caching."""
    global _cached_settings
    if _cached_settings is None:
        _cached_settings = Settings()
    return _cached_settings


def get_environment_info() -> Dict[str, str]:
    """Get relevant environment information for debugging."""
    global _cached_env_info
    if _cached_env_info is None:
        _cached_env_info = {
            "python_version": os.environ.get("PYTHON_VERSION", "unknown"),
            "environment": os.environ.get("ENVIRONMENT", "development"),
            "kubernetes_namespace": os.environ.get("KUBERNETES_NAMESPACE", ""),
            "pod_name": os.environ.get("HOSTNAME", ""),
            "container_image": os.environ.get("CONTAINER_IMAGE", ""),
        }
    return _cached_env_info


# Global settings instance
settings = get_settings()
