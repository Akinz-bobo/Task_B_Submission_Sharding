"""
Metrics router for Prometheus integration.

This module provides the /metrics endpoint for Prometheus
to scrape monitoring data from the service.
"""

import logging

from fastapi import APIRouter, Response

from sharded_service.core.metrics import get_metrics_collector

logger = logging.getLogger(__name__)

# Create router
router = APIRouter(tags=["monitoring"])


@router.get(
    "/metrics",
    summary="Prometheus metrics",
    description="""
    Prometheus metrics endpoint.
    
    Returns metrics in Prometheus text format for scraping by
    monitoring systems. Includes:
    - HTTP request metrics (count, duration)
    - Shard-specific metrics (user counts, request distribution)
    - System metrics (memory usage, uptime)
    - Custom business metrics
    """,
    responses={
        200: {
            "description": "Metrics in Prometheus format",
            "content": {
                "text/plain": {
                    "example": '# HELP http_requests_total Total HTTP requests\n# TYPE http_requests_total counter\nhttp_requests_total{method="GET",endpoint="/health",status="200",shard="none"} 42'
                }
            },
        }
    },
)
async def get_metrics() -> Response:
    """
    Return Prometheus metrics in text format.

    Returns:
        Response with Prometheus-formatted metrics
    """
    try:
        metrics = get_metrics_collector()

        # Get metrics data
        metrics_data = metrics.get_metrics_output()
        content_type = metrics.get_content_type()

        logger.debug("Serving Prometheus metrics")

        return Response(content=metrics_data, media_type=content_type)

    except Exception as e:
        logger.error(f"Error generating metrics: {e}", exc_info=True)

        # Return minimal error response
        error_metrics = f"""# Error generating metrics
# TYPE metrics_error counter
metrics_error{{error="generation_failed"}} 1
"""
        return Response(content=error_metrics, media_type="text/plain")
