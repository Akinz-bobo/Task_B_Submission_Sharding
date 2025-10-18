"""
Main FastAPI application for the sharded data service.

This module creates and configures the FastAPI application with all
routers, middleware, and dependencies properly set up.
"""

import asyncio
import logging
import signal
import sys
import time
from contextlib import asynccontextmanager
from threading import Lock
from typing import Any, Dict

import uvicorn
from fastapi import FastAPI, HTTPException, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.middleware.trustedhost import TrustedHostMiddleware
from fastapi.responses import JSONResponse
from slowapi import Limiter, _rate_limit_exceeded_handler
from slowapi.errors import RateLimitExceeded
from slowapi.util import get_remote_address

from sharded_service import __version__
from sharded_service.core.config import get_environment_info, settings
from sharded_service.core.metrics import get_metrics_collector
from sharded_service.routers import health, lookup, metrics, store

# Fast request ID generation
_request_counter = 0
_counter_lock = Lock()

# Global shutdown event
_shutdown_event = asyncio.Event()
_graceful_shutdown_timeout = 30  # seconds

# Configure logging
logging.basicConfig(
    level=getattr(logging, settings.log_level),
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    stream=sys.stdout,
)

logger = logging.getLogger(__name__)

# Import shared dependency
from sharded_service.dependencies import get_sharding_engine


def setup_signal_handlers() -> None:
    """Setup signal handlers for graceful shutdown."""

    def signal_handler(signum: int, frame) -> None:
        """Handle shutdown signals."""
        signal_name = signal.Signals(signum).name
        logger.info(f"Received {signal_name} signal, initiating graceful shutdown...")
        _shutdown_event.set()

    # Register signal handlers
    for sig in [signal.SIGTERM, signal.SIGINT]:
        signal.signal(sig, signal_handler)

    logger.info("Signal handlers registered for graceful shutdown")


@asynccontextmanager
async def lifespan(app: FastAPI):
    """
    Application lifespan manager for startup and shutdown events.

    Args:
        app: FastAPI application instance
    """
    # Startup
    logger.info(f"Starting Sharded Data Service v{__version__}")
    logger.info(
        f"Configuration: {settings.num_shards} shards, "
        f"rate limit: {settings.rate_limit_per_minute}/min"
    )

    # Setup signal handlers
    setup_signal_handlers()

    # Initialize global sharding engine via shared dependency
    sharding_engine = get_sharding_engine()
    logger.info("Shared ShardingEngine initialized")

    # Initialize metrics collector
    metrics_collector = get_metrics_collector()
    logger.info("Metrics collection initialized")

    # Log environment info
    env_info = get_environment_info()
    logger.info(f"Environment: {env_info}")

    logger.info("Sharded Data Service started successfully")

    yield

    # Graceful shutdown
    logger.info("Initiating graceful shutdown...")

    try:
        # Wait for any ongoing requests to complete (with timeout)
        shutdown_start = time.time()

        # Log final stats before shutdown
        try:
            final_stats = sharding_engine.get_system_stats()
            logger.info(
                f"Final statistics: {final_stats.total_users} users across "
                f"{final_stats.num_shards} shards, {final_stats.total_requests} total requests, "
                f"uptime: {final_stats.uptime_seconds:.1f}s"
            )
        except Exception as e:
            logger.warning(f"Failed to log final stats: {e}")

        # Graceful shutdown completed within timeout
        shutdown_duration = time.time() - shutdown_start
        logger.info(f"Graceful shutdown completed in {shutdown_duration:.2f}s")

    except asyncio.TimeoutError:
        logger.warning(
            f"Graceful shutdown timed out after {_graceful_shutdown_timeout}s"
        )
    except Exception as e:
        logger.error(f"Error during graceful shutdown: {e}")

    logger.info("Sharded Data Service stopped")


def create_app() -> FastAPI:
    """
    Create and configure the FastAPI application.

    Returns:
        Configured FastAPI application instance
    """
    app = FastAPI(
        title="Sharded Data Service",
        description="""
        A high-performance, horizontally scalable data storage service with built-in
        sharding capabilities, Prometheus metrics, and Kubernetes-native deployment.
        
        ## Features
        
        * **Hash-based sharding** for even data distribution
        * **Configurable validation** with support for emails and diverse patterns
        * **Smart payload limits** with clear error messages (up to 1MB by default)
        * **Content-Type enforcement** for security (application/json required)
        * **Automated shard monitoring** with imbalance detection
        * **Prometheus metrics** for comprehensive monitoring
        * **Rate limiting** for DoS protection
        * **Health checks** for Kubernetes integration
        * **Production-ready** error handling and validation
        
        ## Usage
        
        1. Store data using `POST /store` with userId and data
        2. Retrieve data using `GET /user/{userId}`
        3. Inspect shards using `GET /shard/{shard_id}`
        4. Monitor system using `GET /stats` and `GET /metrics`
        
        ## Validation Rules
        
        * **UserId Pattern**: `^[a-zA-Z0-9._@-]+$` (supports emails, domains)
        * **UserId Length**: 1-100 characters (configurable)
        * **Payload Size**: Up to 1MB (configurable via MAX_PAYLOAD_SIZE_KB)
        * **Content-Type**: Must be `application/json` for POST requests
        
        ## Configuration
        
        Environment variables:
        * `NUM_SHARDS`: Number of shards (default: 4)
        * `MAX_PAYLOAD_SIZE_KB`: Max payload size in KB (default: 1024)
        * `USER_ID_PATTERN`: Regex for userId validation
        * `SHARD_IMBALANCE_THRESHOLD`: Alert threshold for shard imbalance (default: 1.5)
        * `RATE_LIMIT_PER_MINUTE`: Requests per minute per IP (default: 100)
        
        ## Sharding
        
        Data is automatically distributed across shards using MD5-based
        consistent hashing. Each user is deterministically assigned to a shard based
        on their userId, ensuring predictable lookup behavior and even distribution.
        The service monitors shard balance and logs warnings when imbalance exceeds
        the configured threshold.
        """,
        version=__version__,
        docs_url="/docs" if settings.debug else None,
        redoc_url="/redoc" if settings.debug else None,
        lifespan=lifespan,
    )

    # Configure CORS
    if settings.cors_origins:
        app.add_middleware(
            CORSMiddleware,
            allow_origins=settings.cors_origins,
            allow_credentials=True,
            allow_methods=["GET", "POST"],
            allow_headers=["*"],
        )

    # Configure trusted hosts
    if settings.trusted_hosts and settings.trusted_hosts != ["*"]:
        app.add_middleware(TrustedHostMiddleware, allowed_hosts=settings.trusted_hosts)

    # Rate limiting setup
    limiter = Limiter(key_func=get_remote_address)
    app.state.limiter = limiter
    app.add_exception_handler(RateLimitExceeded, _rate_limit_exceeded_handler)

    # Shutdown check middleware
    @app.middleware("http")
    async def shutdown_check(request: Request, call_next):
        """Check if service is shutting down and reject new requests."""
        if _shutdown_event.is_set():
            return JSONResponse(
                status_code=503,
                content={
                    "error": "ServiceUnavailable",
                    "message": "Service is shutting down",
                    "request_id": "shutdown",
                },
            )
        return await call_next(request)

    # Add request ID middleware
    @app.middleware("http")
    async def add_request_id(request: Request, call_next):
        """Add unique request ID to all requests."""
        # Generate fast, unique request ID
        global _request_counter
        with _counter_lock:
            _request_counter += 1
            request_id = f"req_{int(time.time())}_{_request_counter}"
        request.state.request_id = request_id

        start_time = time.time()
        response = await call_next(request)
        process_time = time.time() - start_time

        response.headers["X-Request-ID"] = request_id
        response.headers["X-Process-Time"] = str(process_time)

        return response

    # Security headers middleware
    @app.middleware("http")
    async def add_security_headers(request: Request, call_next):
        """Add security headers to all responses."""
        response = await call_next(request)

        response.headers["X-Content-Type-Options"] = "nosniff"
        response.headers["X-Frame-Options"] = "DENY"
        response.headers["X-XSS-Protection"] = "1; mode=block"
        response.headers["Referrer-Policy"] = "strict-origin-when-cross-origin"

        # Add HSTS in production
        if not settings.debug:
            response.headers["Strict-Transport-Security"] = (
                "max-age=31536000; includeSubDomains"
            )

        return response

    # Content-Type validation middleware
    @app.middleware("http")
    async def validate_content_type(request: Request, call_next):
        """Validate Content-Type header for POST requests."""
        if request.method == "POST":
            content_type = request.headers.get("content-type", "").lower()

            # Allow application/json and application/json; charset=utf-8
            if not content_type.startswith("application/json"):
                return JSONResponse(
                    status_code=415,  # Unsupported Media Type
                    content={
                        "error": "UnsupportedMediaType",
                        "message": "Content-Type must be 'application/json' for POST requests",
                        "received_content_type": content_type or "missing",
                        "request_id": getattr(request.state, "request_id", "unknown"),
                    },
                )

        return await call_next(request)

    # Global exception handler
    @app.exception_handler(Exception)
    async def global_exception_handler(request: Request, exc: Exception):
        """Handle unexpected exceptions globally."""
        request_id = getattr(request.state, "request_id", "unknown")

        logger.error(
            f"Unhandled exception in request {request_id}: {exc}", exc_info=True
        )

        return JSONResponse(
            status_code=500,
            content={
                "error": "InternalServerError",
                "message": "An unexpected error occurred",
                "request_id": request_id,
            },
        )

    # HTTP exception handler for better error formatting
    @app.exception_handler(HTTPException)
    async def http_exception_handler(request: Request, exc: HTTPException):
        """Format HTTP exceptions consistently."""
        request_id = getattr(request.state, "request_id", "unknown")

        # Safely extract error details
        if isinstance(exc.detail, str):
            error_type = "HTTPException"
            error_message = exc.detail
        elif isinstance(exc.detail, dict):
            error_type = exc.detail.get("error", "HTTPException")
            error_message = exc.detail.get("message", str(exc.detail))
        else:
            error_type = "HTTPException"
            error_message = (
                str(exc.detail) if exc.detail is not None else "An error occurred"
            )

        return JSONResponse(
            status_code=exc.status_code,
            content={
                "error": error_type,
                "message": error_message,
                "request_id": request_id,
            },
        )

    # Include routers
    app.include_router(store.router)
    app.include_router(lookup.router)
    app.include_router(health.router)
    app.include_router(metrics.router)

    # Root endpoint
    @app.get(
        "/",
        summary="Service information",
        description="Get basic service information and status",
    )
    async def root() -> Dict[str, Any]:
        """Return basic service information."""
        return {
            "service": "Sharded Data Service",
            "version": __version__,
            "status": "running",
            "num_shards": settings.num_shards,
            "endpoints": {
                "store": "POST /store",
                "lookup": "GET /user/{userId}",
                "shard_contents": "GET /shard/{shard_id}",
                "stats": "GET /stats",
                "health": "GET /health",
                "metrics": "GET /metrics",
            },
            "docs": "/docs" if settings.debug else "disabled",
        }

    return app


def main() -> None:
    """
    Main entry point for running the service.

    This function is used when running the service directly
    or via the command-line script.
    """
    logger.info(f"Starting Sharded Data Service v{__version__}")

    uvicorn.run(
        "sharded_service.main:create_app",
        factory=True,
        host=settings.host,
        port=settings.port,
        workers=settings.workers,
        log_level=settings.log_level.lower(),
        access_log=settings.enable_access_logs,
        reload=settings.reload,
        reload_dirs=["src"] if settings.reload else None,
    )


# Create app instance for WSGI servers
app = create_app()

if __name__ == "__main__":
    main()
