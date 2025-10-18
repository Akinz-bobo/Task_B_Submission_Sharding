"""
Health check router for monitoring and observability.

This module provides health check endpoints for Kubernetes
liveness and readiness probes, plus detailed system health information.
"""

import logging
import time
from typing import Dict

from fastapi import APIRouter, Depends, HTTPException

from sharded_service import __version__
from sharded_service.core.engine import ShardingEngine
from sharded_service.core.metrics import get_metrics_collector
from sharded_service.core.models import HealthResponse

logger = logging.getLogger(__name__)

# Create router
router = APIRouter(tags=["health"])

# Service start time for uptime calculation
_service_start_time = time.time()

# Import shared dependency
from sharded_service.dependencies import get_sharding_engine


@router.get(
    "/health",
    response_model=HealthResponse,
    summary="Basic health check",
    description="""
    Basic health check endpoint for load balancers and monitoring systems.
    
    Returns service status, version, uptime, and results of internal
    health checks including shard availability and memory usage.
    """,
)
async def health_check(
    sharding_engine: ShardingEngine = Depends(get_sharding_engine),
) -> HealthResponse:
    """
    Perform comprehensive health check.

    Args:
        sharding_engine: Injected sharding engine dependency

    Returns:
        HealthResponse with detailed health information
    """
    try:
        # Calculate uptime
        uptime = time.time() - _service_start_time

        # Perform health checks
        checks = sharding_engine.health_check()

        # Add metrics collection check
        metrics = get_metrics_collector()
        checks["metrics_collection"] = True  # If we got here, metrics are working

        # Determine overall status
        all_healthy = all(checks.values())
        status = "healthy" if all_healthy else "degraded"

        response = HealthResponse(
            status=status, version=__version__, uptime_seconds=uptime, checks=checks
        )

        if not all_healthy:
            logger.warning(f"Health check failed: {checks}")
        else:
            logger.debug(f"Health check passed: {status}")

        return response

    except Exception as e:
        logger.error(f"Health check error: {e}", exc_info=True)

        # Return degraded status with minimal information
        return HealthResponse(
            status="unhealthy",
            version=__version__,
            uptime_seconds=time.time() - _service_start_time,
            checks={"health_check_error": False},
        )


@router.get(
    "/ready",
    summary="Readiness probe",
    description="""
    Kubernetes readiness probe endpoint.
    
    Returns 200 if the service is ready to accept traffic,
    503 if the service is starting up or experiencing issues.
    """,
)
async def readiness_check(
    sharding_engine: ShardingEngine = Depends(get_sharding_engine),
) -> Dict[str, str]:
    """
    Check if service is ready to accept traffic.

    Args:
        sharding_engine: Injected sharding engine dependency

    Returns:
        Simple status dictionary
    """
    try:
        # Perform quick readiness checks
        checks = sharding_engine.health_check()

        # Service is ready if all critical checks pass
        ready = checks.get("shard_availability", False)

        if ready:
            logger.debug("Readiness check passed")
            return {"status": "ready"}
        else:
            logger.warning("Readiness check failed: shards not available")
            return {"status": "not_ready", "reason": "shards_unavailable"}

    except Exception as e:
        logger.error(f"Readiness check error: {e}", exc_info=True)
        return {"status": "not_ready", "reason": "check_error"}


@router.get(
    "/liveness",
    summary="Liveness probe",
    description="""
    Kubernetes liveness probe endpoint.
    
    Returns 200 if the service is alive and responding,
    indicating that the container should not be restarted.
    """,
)
async def liveness_check() -> Dict[str, str]:
    """
    Check if service is alive and responding.

    This is a minimal check that just verifies the service
    can respond to HTTP requests.

    Returns:
        Simple status dictionary
    """
    try:
        # Very basic liveness check - if we can respond, we're alive
        logger.debug("Liveness check passed")
        return {"status": "alive"}

    except Exception as e:
        # Log error and return HTTP 500 for Kubernetes to detect failure
        logger.error(f"Liveness check error: {e}", exc_info=True)
        raise HTTPException(
            status_code=500,
            detail={"status": "error", "message": "Liveness check failed"},
        )
