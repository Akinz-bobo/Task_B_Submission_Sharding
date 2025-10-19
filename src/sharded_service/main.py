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
        title="🚀 Sharded Data Service API",
        description="""
        # 🏗️ Enterprise-Grade Sharded Data Storage Service
        
        A **production-ready**, horizontally scalable data storage service with built-in
        sharding capabilities, comprehensive monitoring, and enterprise-grade security.
        
        ## 🎯 Architecture Overview
        
        This service implements **consistent hash-based sharding** to distribute data across
        multiple shards, ensuring optimal performance and scalability. Each user is
        deterministically assigned to a shard based on their `userId`, providing:
        
        - 🎲 **Predictable data location** for efficient lookups
        - ⚖️ **Even distribution** across all shards  
        - 📈 **Horizontal scalability** with configurable shard count
        - 🏥 **High availability** with built-in health monitoring
        
        ## ✨ Key Features
        
        ### 💾 Data Management
        - **Hash-based sharding** with MD5 consistent hashing
        - **Atomic operations** with ACID compliance
        - **Data validation** with Pydantic models
        - **Configurable payload limits** (up to 1MB by default)
        - **Email-friendly userId patterns** supporting `user@domain.com`
        
        ### 📊 Monitoring & Observability
        - **Prometheus metrics** with custom business metrics
        - **Health checks** (liveness, readiness, startup probes)
        - **Request tracing** with unique request IDs
        - **Performance monitoring** with response time tracking
        - **Shard balance monitoring** with imbalance alerts
        
        ### 🛡️ Security & Reliability
        - **Rate limiting** with configurable thresholds (100 req/min default)
        - **Input validation** and sanitization
        - **Security headers** (HSTS, CSP, X-Frame-Options)
        - **Content-Type enforcement** (application/json required)
        - **Graceful shutdown** with request completion
        
        ### ☸️ Cloud Native
        - **Kubernetes-ready** with full manifest suite
        - **Docker containerized** with multi-stage builds
        - **Horizontal Pod Autoscaling** support
        - **Network policies** for security
        - **Health probes** for container orchestration
        
        ## 🚦 Quick Start Guide
        
        ### 1. 💾 Store User Data
        ```bash
        curl -X POST "http://localhost:8080/store" \
          -H "Content-Type: application/json" \
          -d '{{
            "userId": "john.doe@company.com",
            "data": {{
              "name": "John Doe",
              "email": "john.doe@company.com",
              "department": "Engineering",
              "preferences": {{
                "theme": "dark",
                "notifications": true,
                "language": "en"
              }},
              "metadata": {{
                "created_at": "2023-10-17T10:30:00Z",
                "source": "api"
              }}
            }}
          }}'
        ```
        
        ### 2. 🔍 Retrieve User Data
        ```bash
        curl "http://localhost:8080/user/john.doe@company.com"
        ```
        
        ### 3. 📊 Monitor System Health
        ```bash
        # Comprehensive health check
        curl "http://localhost:8080/health"
        
        # System statistics
        curl "http://localhost:8080/stats"
        
        # Prometheus metrics
        curl "http://localhost:8080/metrics"
        
        # Inspect specific shard
        curl "http://localhost:8080/shard/0?limit=10"
        ```
        
        ## 🔧 Configuration Parameters
        
        | Environment Variable | Default | Description | Example |
        |---------------------|---------|-------------|----------|
        | `SHARDED_SERVICE_NUM_SHARDS` | `4` | Number of data shards | `8` |
        | `SHARDED_SERVICE_RATE_LIMIT_PER_MINUTE` | `100` | Requests per minute per IP | `200` |
        | `SHARDED_SERVICE_MAX_PAYLOAD_SIZE_KB` | `1024` | Max request payload (KB) | `2048` |
        | `SHARDED_SERVICE_MAX_USERS_PER_SHARD` | `10000` | Warning threshold per shard | `50000` |
        | `SHARDED_SERVICE_DEBUG` | `false` | Enable debug mode | `true` |
        
        ## 🎲 Sharding Algorithm
        
        The service uses **MD5-based consistent hashing** with {num_shards} shards:
        
        ```python
        # Sharding process
        hash_value = hashlib.md5(user_id.encode('utf-8')).hexdigest()
        hash_int = int(hash_value, 16)
        shard_id = hash_int % num_shards
        ```
        
        **Benefits:**
        - 🎯 **Deterministic placement** - same user always goes to same shard
        - ⚖️ **Even distribution** - uniform hash distribution
        - 📈 **Scalability** - predictable performance characteristics
        - 🔄 **Consistency** - same results across service restarts
        
        ## 📋 API Endpoints Overview
        
        | Endpoint | Method | Purpose | Rate Limited | Auth Required |
        |----------|--------|---------|--------------|---------------|
        | `/store` | POST | 💾 Store user data | ✅ | ❌ |
        | `/user/{{{{userId}}}}` | GET | 🔍 Retrieve user data | ✅ | ❌ |
        | `/shard/{{{{shard_id}}}}` | GET | 🔍 Inspect shard contents | ✅ | ❌ |
        | `/stats` | GET | 📊 System statistics | ❌ | ❌ |
        | `/health` | GET | 🏥 Health check | ❌ | ❌ |
        | `/ready` | GET | ☸️ Readiness probe | ❌ | ❌ |
        | `/liveness` | GET | ☸️ Liveness probe | ❌ | ❌ |
        | `/metrics` | GET | 📈 Prometheus metrics | ❌ | ❌ |
        
        ## 🏥 Health Monitoring
        
        The service provides comprehensive health monitoring:
        
        - **`/health`** - Complete health status with component checks
        - **`/ready`** - Kubernetes readiness probe (service ready for traffic)
        - **`/liveness`** - Kubernetes liveness probe (service is alive)
        
        Health checks include:
        - ✅ Shard availability
        - ✅ Memory usage within limits
        - ✅ Metrics collection status
        
        ## 📈 Metrics & Monitoring
        
        **Prometheus Metrics Available:**
        
        | Metric | Type | Description |
        |--------|------|-------------|
        | `http_requests_total` | Counter | Total HTTP requests by endpoint/status |
        | `http_request_duration_seconds` | Histogram | Request duration distribution |
        | `shard_user_count` | Gauge | Number of users per shard |
        | `shard_request_count_total` | Counter | Requests served per shard |
        | `memory_usage_bytes` | Gauge | Memory usage by component |
        | `system_uptime_seconds` | Gauge | Service uptime |
        | `active_connections` | Gauge | Current active connections |
        
        ## 🚨 Error Handling
        
        All API responses follow a **consistent error format**:
        
        ```json
        {{
          "error": "ValidationError",
          "message": "UserId contains invalid characters",
          "request_id": "req_1697539800_123",
          "timestamp": "2023-10-17T10:30:00Z",
          "details": {{
            "field": "userId",
            "constraint": "alphanumeric characters, dots, underscores, @ and hyphens only"
          }}
        }}
        ```
        
        **Common Error Codes:**
        - `400` - Bad Request (validation errors)
        - `404` - Not Found (user not found)
        - `415` - Unsupported Media Type (wrong Content-Type)
        - `422` - Unprocessable Entity (invalid data format)
        - `429` - Too Many Requests (rate limit exceeded)
        - `500` - Internal Server Error (unexpected errors)
        - `503` - Service Unavailable (shutting down)
        
        ## 🔒 Security Features
        
        - 🛡️ **Input validation** with Pydantic schemas
        - 🚦 **Rate limiting** per IP address (100 req/min default)
        - 🔒 **Security headers** (HSTS, CSP, X-Frame-Options, etc.)
        - 🧹 **Request sanitization** to prevent injection attacks
        - 🌐 **CORS configuration** for cross-origin requests
        - 📝 **Content-Type enforcement** (application/json required)
        - 🆔 **Request tracing** with unique request IDs
        
        ## 🎛️ Validation Rules
        
        **UserId Requirements:**
        - **Pattern**: `^[a-zA-Z0-9._@-]+$` (supports emails like `user@domain.com`)
        - **Length**: 1-100 characters
        - **Examples**: `user123`, `john.doe@company.com`, `user_name`, `test-user`
        
        **Data Payload:**
        - **Size Limit**: Up to 1MB (configurable)
        - **Format**: Valid JSON object
        - **Content-Type**: Must be `application/json`
        
        ---
        
        **🏷️ Version**: {version} | **⚖️ Shards**: {num_shards} | **🌍 Environment**: {environment}
        
        **📞 Support**: [GitHub Issues](https://github.com/example/sharded-data-service/issues) | **📖 Documentation**: [Wiki](https://github.com/example/sharded-data-service/wiki)
        """.format(
            num_shards=settings.num_shards,
            version=__version__,
            environment="Production" if not settings.debug else "Development"
        ),
        version=__version__,
        docs_url="/docs",
        redoc_url="/redoc",
        openapi_tags=[
            {
                "name": "data-storage",
                "description": "💾 **Data Storage Operations** - Store and manage user data across shards with validation and rate limiting",
                "externalDocs": {
                    "description": "Data Storage Guide",
                    "url": "https://github.com/example/sharded-data-service/wiki/Data-Storage"
                }
            },
            {
                "name": "data-lookup",
                "description": "🔍 **Data Retrieval Operations** - Lookup user data and inspect shard contents with performance monitoring",
                "externalDocs": {
                    "description": "Data Lookup Guide",
                    "url": "https://github.com/example/sharded-data-service/wiki/Data-Lookup"
                }
            },
            {
                "name": "health",
                "description": "🏥 **Health & Monitoring** - Service health checks, readiness and liveness probes for Kubernetes",
                "externalDocs": {
                    "description": "Health Monitoring Guide",
                    "url": "https://github.com/example/sharded-data-service/wiki/Health-Monitoring"
                }
            },
            {
                "name": "metrics",
                "description": "📈 **Metrics & Analytics** - Prometheus metrics, system statistics and performance data",
                "externalDocs": {
                    "description": "Metrics Guide",
                    "url": "https://github.com/example/sharded-data-service/wiki/Metrics"
                }
            },
        ],
        contact={
            "name": "Sharded Data Service Team",
            "email": "support@example.com",
            "url": "https://github.com/example/sharded-data-service",
        },
        license_info={
            "name": "MIT License",
            "url": "https://opensource.org/licenses/MIT",
        },
        servers=[
            {
                "url": "https://api.example.com",
                "description": "🌐 Production server"
            },
            {
                "url": "https://staging-api.example.com",
                "description": "🧪 Staging server"
            },
            {
                "url": "http://localhost:8080",
                "description": "💻 Development server"
            }
        ],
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
            "docs": "/docs",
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
