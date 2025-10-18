"""
Sharded Data Service

A high-performance, horizontally scalable data storage service with built-in
sharding capabilities, Prometheus metrics, and Kubernetes-native deployment.

Features:
- Hash-based data sharding for horizontal scaling
- RESTful API with FastAPI
- Prometheus metrics integration
- In-memory storage with configurable sharding
- Production-ready error handling and validation
- Kubernetes deployment support
"""

__version__ = "1.0.0"
__author__ = "Software Engineer"
__email__ = "engineer@company.com"

from sharded_service.core.engine import ShardingEngine
from sharded_service.core.models import (
    ShardStats,
    StoreRequest,
    StoreResponse,
    SystemStats,
    UserLookupResponse,
)

__all__ = [
    "ShardingEngine",
    "StoreRequest",
    "StoreResponse",
    "UserLookupResponse",
    "ShardStats",
    "SystemStats",
]
