"""
Shared dependencies for the sharded data service.

This module provides centralized dependency injection for shared resources
like the sharding engine, ensuring consistency across all routers.
"""

from typing import Optional

from sharded_service.core.engine import ShardingEngine

# Global sharding engine instance
_sharding_engine: Optional[ShardingEngine] = None


def get_sharding_engine() -> ShardingEngine:
    """
    Get the shared sharding engine instance.
    
    This function provides a centralized way to access the sharding engine
    across all routers, ensuring consistency and preventing multiple instances.
    
    Returns:
        ShardingEngine: The shared sharding engine instance
    """
    global _sharding_engine
    if _sharding_engine is None:
        _sharding_engine = ShardingEngine()
    return _sharding_engine


def reset_sharding_engine() -> None:
    """
    Reset the sharding engine instance.
    
    This function is primarily used for testing purposes to ensure
    a clean state between test runs.
    """
    global _sharding_engine
    _sharding_engine = None