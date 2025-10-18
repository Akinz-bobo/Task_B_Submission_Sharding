"""
Data models and schemas for the sharded data service.

This module defines all Pydantic models used for request/response validation,
and dataclasses for internal data structures.
"""

import json
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

from pydantic import BaseModel, Field, validator

from .config import settings


class StoreRequest(BaseModel):
    """Request model for storing user data."""

    userId: str = Field(
        ...,
        min_length=settings.user_id_min_length,
        max_length=settings.user_id_max_length,
        pattern=settings.user_id_pattern,
        description="Unique user identifier (supports alphanumeric, dots, emails, underscores, hyphens)",
    )
    data: Dict[str, Any] = Field(..., description="User data to store (JSON object)")

    @validator("data")
    def validate_data_size(cls, v: Dict[str, Any]) -> Dict[str, Any]:
        """Validate that data payload doesn't exceed size limits."""
        try:
            serialized = json.dumps(v, separators=(",", ":"))
        except (TypeError, ValueError, RecursionError, OverflowError) as e:
            raise ValueError(f"Data contains non-serializable content: {str(e)}")

        max_size_bytes = settings.max_payload_size_kb * 1024
        if len(serialized) > max_size_bytes:
            raise ValueError(
                f"Data payload exceeds {settings.max_payload_size_kb}KB limit "
                f"(actual: {len(serialized)} bytes, max: {max_size_bytes} bytes)"
            )
        return v

    @validator("userId")
    def validate_user_id_security(cls, v: str) -> str:
        """Additional security validation for userId."""
        # Prevent potential injection attacks
        dangerous_chars = ["<", ">", '"', "'", "&", "\x00", "\n", "\r"]
        if any(char in v for char in dangerous_chars):
            raise ValueError("Invalid characters in userId")
        return v

    class Config:
        """Pydantic configuration."""

        json_schema_extra = {
            "example": {
                "userId": "user123",
                "data": {
                    "name": "Alice Johnson",
                    "email": "alice@example.com",
                    "preferences": {"theme": "dark", "notifications": True},
                },
            }
        }


class StoreResponse(BaseModel):
    """Response model for store operations."""

    success: bool = Field(..., description="Whether the operation succeeded")
    shard_id: int = Field(..., description="Shard where data was stored")
    user_id: str = Field(..., description="User ID that was stored")
    message: str = Field(..., description="Human-readable status message")
    timestamp: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc),
        description="Operation timestamp",
    )
    is_update: bool = Field(..., description="Whether this was an update or new record")

    class Config:
        """Pydantic configuration."""

        json_schema_extra = {
            "example": {
                "success": True,
                "shard_id": 2,
                "user_id": "user123",
                "message": "Data stored successfully",
                "timestamp": "2023-10-17T10:30:00Z",
                "is_update": False,
            }
        }


class UserLookupResponse(BaseModel):
    """Response model for user lookup operations."""

    found: bool = Field(..., description="Whether the user was found")
    user_id: str = Field(..., description="User ID that was queried")
    shard_id: int = Field(..., description="Shard where user data is stored")
    data: Optional[Dict[str, Any]] = Field(None, description="User data if found")
    timestamp: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc),
        description="Query timestamp",
    )

    class Config:
        """Pydantic configuration."""

        json_schema_extra = {
            "example": {
                "found": True,
                "user_id": "user123",
                "shard_id": 2,
                "data": {"name": "Alice Johnson", "email": "alice@example.com"},
                "timestamp": "2023-10-17T10:30:00Z",
            }
        }


@dataclass
class ShardStats:
    """Statistics for a single shard."""

    shard_id: int
    user_count: int = 0
    total_requests: int = 0
    memory_usage_bytes: int = 0
    last_access: Optional[datetime] = None


class SystemStats(BaseModel):
    """Overall system statistics."""

    total_users: int = Field(..., description="Total users across all shards")
    total_requests: int = Field(..., description="Total requests served")
    num_shards: int = Field(..., description="Number of configured shards")
    uptime_seconds: float = Field(..., description="Service uptime in seconds")
    memory_usage_bytes: int = Field(..., description="Total memory usage")
    distribution_coefficient: float = Field(
        ..., description="Distribution quality metric (lower is better)"
    )
    shards: List[ShardStats] = Field(..., description="Per-shard statistics")
    timestamp: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc),
        description="Stats timestamp",
    )

    class Config:
        """Pydantic configuration."""

        json_schema_extra = {
            "example": {
                "total_users": 5000,
                "total_requests": 25000,
                "num_shards": 4,
                "uptime_seconds": 3600.5,
                "memory_usage_bytes": 8192000,
                "distribution_coefficient": 0.05,
                "shards": [
                    {
                        "shard_id": 0,
                        "user_count": 1250,
                        "total_requests": 6250,
                        "memory_usage_bytes": 2048000,
                        "last_access": "2023-10-17T10:29:45Z",
                    }
                ],
                "timestamp": "2023-10-17T10:30:00Z",
            }
        }


class ShardContentsResponse(BaseModel):
    """Response model for shard contents queries."""

    shard_id: int = Field(..., description="Shard identifier")
    user_count: int = Field(..., description="Number of users in shard")
    users: Dict[str, Dict[str, Any]] = Field(..., description="User data in shard")
    truncated: bool = Field(
        False, description="Whether results were truncated due to size limits"
    )
    max_users_returned: int = Field(100, description="Maximum number of users returned")

    class Config:
        """Pydantic configuration."""

        json_schema_extra = {
            "example": {
                "shard_id": 2,
                "user_count": 3,
                "users": {
                    "user123": {"name": "Alice", "email": "alice@example.com"},
                    "user456": {"name": "Bob", "email": "bob@example.com"},
                },
                "truncated": False,
                "max_users_returned": 100,
            }
        }


class HealthResponse(BaseModel):
    """Health check response model."""

    status: str = Field(..., description="Service status")
    timestamp: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc),
        description="Health check timestamp",
    )
    version: str = Field(..., description="Service version")
    uptime_seconds: float = Field(..., description="Service uptime")
    checks: Dict[str, bool] = Field(..., description="Individual health checks")

    class Config:
        """Pydantic configuration."""

        json_schema_extra = {
            "example": {
                "status": "healthy",
                "timestamp": "2023-10-17T10:30:00Z",
                "version": "1.0.0",
                "uptime_seconds": 3600.5,
                "checks": {
                    "memory_usage": True,
                    "shard_availability": True,
                    "metrics_collection": True,
                },
            }
        }


class ErrorResponse(BaseModel):
    """Standard error response model."""

    error: str = Field(..., description="Error type")
    message: str = Field(..., description="Human-readable error message")
    details: Optional[Dict[str, Any]] = Field(
        None, description="Additional error details"
    )
    timestamp: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc),
        description="Error timestamp",
    )
    request_id: Optional[str] = Field(
        None, description="Request identifier for tracing"
    )

    class Config:
        """Pydantic configuration."""

        json_schema_extra = {
            "example": {
                "error": "ValidationError",
                "message": "Invalid user ID format",
                "details": {
                    "field": "userId",
                    "constraint": "alphanumeric characters only",
                },
                "timestamp": "2023-10-17T10:30:00Z",
                "request_id": "req_123456789",
            }
        }
