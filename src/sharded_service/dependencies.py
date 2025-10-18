"""
Shared dependencies for the FastAPI application.

This module provides global dependencies that can be injected
into route handlers across different routers.
"""

from typing import Optional

from sharded_service.core.engine import ShardingEngine

# Global sharding engine instance
_sharding_engine: Optional[ShardingEngine] = None


def get_sharding_engine() -> ShardingEngine:
    """
    Dependency to get the global sharding engine instance.

    This ensures that all requests use the same sharding engine
    instance and maintain data consistency across the application.

    Returns:
        The global ShardingEngine instance
    """
    global _sharding_engine
    if _sharding_engine is None:
        _sharding_engine = ShardingEngine()
    return _sharding_engine


def reset_sharding_engine() -> None:
    """
    Reset the global sharding engine instance.

    This is primarily used for testing purposes.
    """
    global _sharding_engine
    _sharding_engine = None
