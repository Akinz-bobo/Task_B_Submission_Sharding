"""
Lookup router for data retrieval operations.

This module handles user data lookup, shard inspection,
and system statistics endpoints.
"""

import logging

from fastapi import APIRouter, Depends, HTTPException, Path, Query

from sharded_service.core.engine import ShardingEngine
from sharded_service.core.metrics import RequestTimer, get_metrics_collector
from sharded_service.core.models import (
    ErrorResponse,
    ShardContentsResponse,
    SystemStats,
    UserLookupResponse,
)

logger = logging.getLogger(__name__)

# Create router
router = APIRouter(tags=["data-lookup"])

# Import shared dependency
from sharded_service.dependencies import get_sharding_engine


@router.get(
    "/user/{user_id}",
    response_model=UserLookupResponse,
    responses={
        200: {"description": "User lookup completed"},
        404: {"description": "User not found"},
        422: {"description": "Invalid user ID", "model": ErrorResponse},
    },
    summary="Lookup user data",
    description="""
    Retrieve user data by userId.
    
    This endpoint calculates which shard contains the user's data
    and retrieves it. Returns information about the shard location
    even if the user is not found.
    """,
)
async def lookup_user(
    user_id: str = Path(..., description="User ID to lookup"),
    sharding_engine: ShardingEngine = Depends(get_sharding_engine),
) -> UserLookupResponse:
    """
    Lookup user data by user ID.

    Args:
        user_id: The user identifier to search for
        sharding_engine: Injected sharding engine dependency

    Returns:
        UserLookupResponse with user data if found

    Raises:
        HTTPException: For validation errors
    """
    metrics = get_metrics_collector()

    # Calculate shard for metrics
    shard_id = sharding_engine.calculate_shard_id(user_id)

    with RequestTimer(metrics, "GET", "/user/{user_id}", shard_id) as timer:
        try:
            logger.debug(f"Looking up user {user_id} (shard {shard_id})")

            response = await sharding_engine.get_user_async(user_id)

            if response.found:
                logger.info(f"Found user {user_id} in shard {shard_id}")
                timer.set_status_code(200)
            else:
                logger.info(f"User {user_id} not found (would be in shard {shard_id})")
                timer.set_status_code(404)

            return response

        except Exception as e:
            logger.error(f"Error looking up user {user_id}: {e}", exc_info=True)
            timer.set_status_code(500)
            raise HTTPException(
                status_code=500,
                detail={
                    "error": "InternalServerError",
                    "message": "An unexpected error occurred during lookup",
                    "user_id": user_id,
                },
            )


@router.get(
    "/shard/{shard_id}",
    response_model=ShardContentsResponse,
    responses={
        200: {"description": "Shard contents retrieved"},
        404: {"description": "Invalid shard ID", "model": ErrorResponse},
    },
    summary="Get shard contents",
    description="""
    Retrieve all users stored in a specific shard.
    
    This endpoint is useful for debugging and understanding
    data distribution. Results may be truncated for large shards.
    """,
)
async def get_shard_contents(
    shard_id: int = Path(..., description="Shard ID to inspect", ge=0),
    limit: int = Query(
        100, description="Maximum number of users to return", ge=1, le=1000
    ),
    sharding_engine: ShardingEngine = Depends(get_sharding_engine),
) -> ShardContentsResponse:
    """
    Get all users in a specific shard.

    Args:
        shard_id: The shard identifier
        limit: Maximum number of users to return
        sharding_engine: Injected sharding engine dependency

    Returns:
        ShardContentsResponse with user data

    Raises:
        HTTPException: For invalid shard IDs
    """
    metrics = get_metrics_collector()

    with RequestTimer(metrics, "GET", "/shard/{shard_id}", shard_id) as timer:
        try:
            if shard_id >= sharding_engine.num_shards:
                timer.set_status_code(404)
                raise HTTPException(
                    status_code=404,
                    detail={
                        "error": "InvalidShardId",
                        "message": f"Shard {shard_id} does not exist",
                        "max_shard_id": sharding_engine.num_shards - 1,
                    },
                )

            logger.debug(f"Getting contents of shard {shard_id} (limit: {limit})")

            users = sharding_engine.get_shard_contents(shard_id, limit)
            # Prefer a dedicated method to get shard size without materializing data
            try:
                actual_user_count = sharding_engine.get_shard_size(shard_id)
            except AttributeError:
                # Fallback to direct access if method not available (legacy engine)
                actual_user_count = len(sharding_engine.shards[shard_id].data)

            response = ShardContentsResponse(
                shard_id=shard_id,
                user_count=actual_user_count,
                users=users,
                truncated=len(users) < actual_user_count,
                max_users_returned=limit,
            )

            logger.info(
                f"Retrieved {len(users)} users from shard {shard_id} "
                f"(total: {actual_user_count})"
            )

            timer.set_status_code(200)
            return response

        except HTTPException:
            raise
        except Exception as e:
            logger.error(f"Error getting shard {shard_id} contents: {e}", exc_info=True)
            timer.set_status_code(500)
            raise HTTPException(
                status_code=500,
                detail={
                    "error": "InternalServerError",
                    "message": "An unexpected error occurred while retrieving shard contents",
                    "shard_id": shard_id,
                },
            )


@router.get(
    "/stats",
    response_model=SystemStats,
    summary="Get system statistics",
    description="""
    Retrieve comprehensive system statistics including:
    - Total users and requests across all shards
    - Per-shard statistics and distribution
    - Memory usage and performance metrics
    - Data distribution quality indicators
    """,
)
async def get_system_stats(
    sharding_engine: ShardingEngine = Depends(get_sharding_engine),
) -> SystemStats:
    """
    Get overall system statistics.

    Args:
        sharding_engine: Injected sharding engine dependency

    Returns:
        SystemStats with comprehensive system information
    """
    metrics = get_metrics_collector()

    with RequestTimer(metrics, "GET", "/stats") as timer:
        try:
            logger.debug("Retrieving system statistics")

            stats = await sharding_engine.get_system_stats_async()

            # Update metrics with current stats
            metrics.update_uptime(stats.uptime_seconds)
            metrics.update_memory_usage("total", stats.memory_usage_bytes)

            logger.info(
                f"Retrieved system stats: {stats.total_users} users, "
                f"{stats.total_requests} requests, "
                f"distribution coefficient: {stats.distribution_coefficient:.3f}"
            )

            timer.set_status_code(200)
            return stats

        except Exception as e:
            logger.error(f"Error retrieving system stats: {e}", exc_info=True)
            timer.set_status_code(500)
            raise HTTPException(
                status_code=500,
                detail={
                    "error": "InternalServerError",
                    "message": "An unexpected error occurred while retrieving statistics",
                },
            )
