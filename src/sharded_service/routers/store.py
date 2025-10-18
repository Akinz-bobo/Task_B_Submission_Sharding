"""
Store router for data storage operations.

This module handles the main POST /store endpoint and related
data storage functionality.
"""

import json
import logging
import sys
from typing import Any, Dict

from fastapi import APIRouter, Depends, HTTPException, Request
from slowapi import Limiter
from slowapi.util import get_remote_address

from sharded_service.core.config import settings
from sharded_service.core.engine import ShardingEngine
from sharded_service.core.metrics import RequestTimer, get_metrics_collector
from sharded_service.core.models import ErrorResponse, StoreRequest, StoreResponse

logger = logging.getLogger(__name__)

# Create router
router = APIRouter(prefix="/store", tags=["data-storage"])

# Rate limiting setup
limiter = Limiter(key_func=get_remote_address)

# Import shared dependency
from sharded_service.dependencies import get_sharding_engine


def calculate_payload_size(data: Dict[str, Any]) -> int:
    """Calculate the size of the payload in bytes."""
    try:
        # Convert to JSON and measure bytes
        json_str = json.dumps(data, separators=(",", ":"))
        return len(json_str.encode("utf-8"))
    except (TypeError, ValueError) as e:
        logger.warning(f"Failed to calculate payload size: {e}")
        # Fallback to sys.getsizeof for rough estimation
        return sys.getsizeof(data)


def validate_payload_size(store_request: StoreRequest) -> None:
    """Validate that the payload size is within limits."""
    # Calculate payload size
    payload_size_bytes = calculate_payload_size(store_request.data)
    max_size_bytes = settings.max_payload_size_kb * 1024

    if payload_size_bytes > max_size_bytes:
        size_kb = payload_size_bytes / 1024
        max_kb = settings.max_payload_size_kb
        error_msg = (
            f"Payload size ({size_kb:.1f}KB) exceeds maximum allowed "
            f"size ({max_kb}KB). Please reduce the data size."
        )
        logger.warning(
            f"Payload size validation failed for user {store_request.userId}: "
            f"{size_kb:.1f}KB > {max_kb}KB"
        )
        raise ValueError(error_msg)


@router.post(
    "",
    response_model=StoreResponse,
    responses={
        200: {"description": "Data stored successfully"},
        422: {"description": "Validation error", "model": ErrorResponse},
        429: {"description": "Rate limit exceeded", "model": ErrorResponse},
        503: {"description": "Service unavailable", "model": ErrorResponse},
    },
    summary="Store user data",
    description="""
    Store user data in the appropriate shard based on userId hash.
    
    The service uses consistent hashing to determine which shard
    the data should be stored in, ensuring even distribution and
    predictable lookup behavior.
    
    Features:
    - Automatic shard selection based on userId
    - Data validation and sanitization
    - Rate limiting protection
    - Prometheus metrics collection
    - Idempotent operation (updates existing users)
    """,
)
@limiter.limit(f"{settings.rate_limit_per_minute}/minute")
async def store_data(
    request: Request,
    store_request: StoreRequest,
    sharding_engine: ShardingEngine = Depends(get_sharding_engine),
) -> StoreResponse:
    """
    Store user data in the appropriate shard.

    Args:
        request: FastAPI request object (for rate limiting)
        store_request: Validated request with userId and data
        sharding_engine: Injected sharding engine dependency

    Returns:
        StoreResponse with operation details

    Raises:
        HTTPException: For validation errors or service issues
    """
    metrics = get_metrics_collector()

    # Calculate shard for metrics
    shard_id = sharding_engine.calculate_shard_id(store_request.userId)

    with RequestTimer(metrics, "POST", "/store", shard_id) as timer:
        try:
            # Pre-validate payload size before processing
            validate_payload_size(store_request)

            # Sanitize userId for logging to prevent log injection
            safe_user_id = (
                store_request.userId.replace("\n", "")
                .replace("\r", "")
                .replace("\t", "")
            )
            logger.info(
                f"Storing data for user {safe_user_id} "
                f"(will go to shard {shard_id})"
            )

            # Store the data using async method for better concurrency
            response = await sharding_engine.store_user_async(
                store_request.userId, store_request.data
            )

            # Update metrics
            metrics.increment_shard_requests(shard_id)

            # Update shard user counts for all shards using async method
            system_stats = await sharding_engine.get_system_stats_async()
            metrics.update_all_shard_metrics(
                [
                    {
                        "shard_id": shard.shard_id,
                        "user_count": shard.user_count,
                        "memory_usage_bytes": shard.memory_usage_bytes,
                    }
                    for shard in system_stats.shards
                ]
            )

            logger.info(
                f"Successfully {'updated' if response.is_update else 'stored'} "
                f"user {store_request.userId} in shard {response.shard_id}"
            )

            timer.set_status_code(200)
            return response

        except ValueError as e:
            logger.warning(f"Validation error for user {store_request.userId}: {e}")
            timer.set_status_code(422)
            raise HTTPException(
                status_code=422,
                detail={
                    "error": "ValidationError",
                    "message": str(e),
                    "user_id": store_request.userId,
                },
            )
        except MemoryError as e:
            logger.error(f"Memory limit exceeded for user {store_request.userId}: {e}")
            timer.set_status_code(503)
            raise HTTPException(
                status_code=503,
                detail={
                    "error": "ServiceUnavailable",
                    "message": str(e),
                    "user_id": store_request.userId,
                },
            )
        except Exception as e:
            logger.error(
                f"Unexpected error storing data for user {store_request.userId}: {e}",
                exc_info=True,
            )
            timer.set_status_code(500)
            raise HTTPException(
                status_code=500,
                detail={
                    "error": "InternalServerError",
                    "message": "An unexpected error occurred while storing data",
                    "user_id": store_request.userId,
                },
            )
