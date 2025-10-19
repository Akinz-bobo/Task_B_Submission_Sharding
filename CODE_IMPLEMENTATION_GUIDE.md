# 🔧 Code Implementation Guide - Sharded Data Service

This document provides a detailed explanation of the code implementation, focusing on core functions and their roles in the sharding system.

## 📋 Table of Contents
1. [Core Sharding Engine](#core-sharding-engine)
2. [API Layer](#api-layer)
3. [Data Models](#data-models)
4. [Configuration Management](#configuration-management)
5. [Metrics & Monitoring](#metrics--monitoring)
6. [Application Bootstrap](#application-bootstrap)
7. [Dependency Injection](#dependency-injection)

---

## 🧠 Core Sharding Engine

### `src/sharded_service/core/engine.py`

The heart of the sharding system that manages data distribution and storage.

#### **Class: `Shard`**
```python
class Shard:
    def __init__(self, shard_id: int):
```
**Purpose**: Represents a single data shard with thread-safe operations.
- **`shard_id`**: Unique identifier for this shard
- **`data`**: Dictionary storing user data (`Dict[str, Dict[str, Any]]`)
- **`request_count`**: Counter for operations on this shard
- **`last_access`**: Timestamp of last operation
- **`_lock`**: RLock for thread safety

#### **Method: `store_user()`**
```python
def store_user(self, user_id: str, user_data: Dict[str, Any]) -> bool:
```
**Purpose**: Stores user data in this shard with thread safety.
- Acquires lock before modifying data
- Returns `True` if new user, `False` if update
- Updates request count and last access time
- **Thread-safe**: Uses RLock to prevent concurrent modification

#### **Method: `get_user()`**
```python
def get_user(self, user_id: str) -> Optional[Dict[str, Any]]:
```
**Purpose**: Retrieves user data from this shard.
- Acquires read lock for thread safety
- Updates access statistics
- Returns user data or `None` if not found

#### **Method: `get_memory_usage()`**
```python
def get_memory_usage(self) -> int:
```
**Purpose**: Calculates memory usage of this shard.
- Uses `sys.getsizeof()` to measure data size
- Includes overhead of dictionary structure
- Caches result for 10 seconds to avoid repeated calculations

---

#### **Class: `ShardingEngine`**
```python
class ShardingEngine:
    def __init__(self, num_shards: int = 4):
```
**Purpose**: Main sharding engine that manages all shards and routing logic.

#### **Method: `calculate_shard_id()` - CORE ALGORITHM**
```python
def calculate_shard_id(self, user_id: str) -> int:
    hash_value = hashlib.md5(user_id.encode('utf-8')).hexdigest()
    hash_int = int(hash_value, 16)
    return hash_int % self.num_shards
```
**Purpose**: **THE CORE SHARDING FUNCTION** - Determines which shard a user belongs to.
- **Step 1**: Convert userId to MD5 hash (32-character hex string)
- **Step 2**: Convert hex string to integer
- **Step 3**: Apply modulo operation to get shard ID (0 to num_shards-1)
- **Why MD5**: Provides uniform distribution across shards
- **Deterministic**: Same userId always maps to same shard

#### **Method: `store_user()` - MAIN STORAGE FUNCTION**
```python
def store_user(self, user_id: str, user_data: Dict[str, Any]) -> StoreResponse:
```
**Purpose**: **PRIMARY API FUNCTION** - Stores user data in appropriate shard.
- **Step 1**: Calculate shard ID using `calculate_shard_id()`
- **Step 2**: Validate resource limits (memory, users per shard)
- **Step 3**: Store data in target shard
- **Step 4**: Update metrics and return response
- **Returns**: `StoreResponse` with success status and shard info

#### **Method: `get_user()` - MAIN RETRIEVAL FUNCTION**
```python
def get_user(self, user_id: str) -> UserLookupResponse:
```
**Purpose**: **PRIMARY LOOKUP FUNCTION** - Retrieves user data from correct shard.
- **Step 1**: Calculate shard ID (same algorithm as storage)
- **Step 2**: Query the specific shard
- **Step 3**: Return structured response with shard info
- **Guaranteed**: Always looks in correct shard due to deterministic hashing

#### **Method: `get_system_stats()`**
```python
def get_system_stats(self) -> SystemStats:
```
**Purpose**: Provides comprehensive system statistics for monitoring.
- Aggregates data from all shards
- Calculates distribution quality (coefficient of variation)
- Includes memory usage, request counts, uptime
- **Cached**: Results cached for 10 seconds for performance

---

## 🌐 API Layer

### `src/sharded_service/routers/store.py`

Handles data storage API endpoint.

#### **Function: `store_user_data()`**
```python
@router.post("/store", response_model=StoreResponse, tags=["data-storage"])
async def store_user_data(request: StoreRequest, sharding_engine: ShardingEngine = Depends(get_sharding_engine)):
```
**Purpose**: **MAIN API ENDPOINT** - HTTP interface for storing user data.
- **Input Validation**: Uses Pydantic `StoreRequest` model
- **Rate Limiting**: Applied via `@limiter.limit()` decorator
- **Sharding**: Delegates to `ShardingEngine.store_user()`
- **Metrics**: Records request metrics for monitoring
- **Error Handling**: Catches and formats exceptions properly

---

### `src/sharded_service/routers/lookup.py`

Handles data retrieval and system inspection.

#### **Function: `get_user_data()`**
```python
@router.get("/user/{user_id}", response_model=UserLookupResponse, tags=["data-lookup"])
async def get_user_data(user_id: str, sharding_engine: ShardingEngine = Depends(get_sharding_engine)):
```
**Purpose**: **USER LOOKUP ENDPOINT** - Retrieves user data by ID.
- **Path Parameter**: Extracts `user_id` from URL
- **Sharding**: Uses `ShardingEngine.get_user()` for lookup
- **Response**: Returns structured data with shard information

#### **Function: `get_shard_contents()`**
```python
@router.get("/shard/{shard_id}", response_model=ShardContentsResponse, tags=["data-lookup"])
async def get_shard_contents(shard_id: int, limit: int = 100, sharding_engine: ShardingEngine = Depends(get_sharding_engine)):
```
**Purpose**: **SHARD INSPECTION** - Allows viewing contents of specific shard.
- **Administrative Function**: For debugging and monitoring
- **Pagination**: `limit` parameter controls response size
- **Security**: Could be restricted in production environments

#### **Function: `get_system_stats()`**
```python
@router.get("/stats", response_model=SystemStats, tags=["metrics"])
async def get_system_stats(sharding_engine: ShardingEngine = Depends(get_sharding_engine)):
```
**Purpose**: **SYSTEM MONITORING** - Provides comprehensive system statistics.
- **Metrics**: Total users, requests, memory usage
- **Distribution**: Shard balance and distribution quality
- **Performance**: Used by monitoring systems and dashboards

---

### `src/sharded_service/routers/health.py`

Health check endpoints for Kubernetes and monitoring.

#### **Function: `health_check()`**
```python
@router.get("/health", response_model=HealthResponse, tags=["health"])
async def health_check(sharding_engine: ShardingEngine = Depends(get_sharding_engine)):
```
**Purpose**: **COMPREHENSIVE HEALTH CHECK** - Validates all system components.
- **Shard Availability**: Checks if all shards are accessible
- **Memory Usage**: Validates memory within limits
- **Metrics Collection**: Ensures monitoring is working
- **Kubernetes**: Used by health probes

#### **Function: `readiness_probe()`**
```python
@router.get("/ready", tags=["health"])
async def readiness_probe(sharding_engine: ShardingEngine = Depends(get_sharding_engine)):
```
**Purpose**: **KUBERNETES READINESS** - Indicates service ready for traffic.
- **Quick Check**: Fast response for load balancer decisions
- **Traffic Control**: K8s uses this to route traffic to healthy pods

#### **Function: `liveness_probe()`**
```python
@router.get("/liveness", tags=["health"])
async def liveness_probe():
```
**Purpose**: **KUBERNETES LIVENESS** - Basic service availability check.
- **Minimal Check**: Just confirms service is responding
- **Pod Restart**: K8s restarts pod if this fails

---

## 📊 Data Models

### `src/sharded_service/core/models.py`

Pydantic models for type safety and validation.

#### **Class: `StoreRequest`**
```python
class StoreRequest(BaseModel):
    userId: str = Field(..., pattern=r"^[a-zA-Z0-9._@-]+$", min_length=1, max_length=100)
    data: Dict[str, Any] = Field(...)
```
**Purpose**: **INPUT VALIDATION** - Validates incoming store requests.
- **userId Pattern**: Regex ensures safe characters (supports emails)
- **Length Limits**: Prevents excessively long user IDs
- **Data Validation**: Ensures data field is present and valid JSON

#### **Method: `validate_data_size()`**
```python
@validator('data')
def validate_data_size(cls, v):
    data_json = json.dumps(v, separators=(',', ':'))
    size_bytes = len(data_json.encode('utf-8'))
    max_size = settings.max_payload_size_kb * 1024
    if size_bytes > max_size:
        raise ValueError(f"Data size ({size_bytes} bytes) exceeds limit ({max_size} bytes)")
    return v
```
**Purpose**: **SIZE VALIDATION** - Prevents oversized payloads.
- **JSON Serialization**: Calculates actual storage size
- **Configurable Limit**: Uses settings for maximum size
- **Early Rejection**: Fails fast before processing

#### **Class: `StoreResponse`**
```python
class StoreResponse(BaseModel):
    success: bool
    shard_id: int
    user_id: str
    message: str
    is_update: bool
    timestamp: Optional[float] = None
```
**Purpose**: **STRUCTURED RESPONSE** - Consistent API response format.
- **Success Indicator**: Clear success/failure status
- **Shard Information**: Shows which shard was used
- **Update Detection**: Indicates if this was new user or update

---

## ⚙️ Configuration Management

### `src/sharded_service/core/config.py`

Environment-based configuration system.

#### **Class: `Settings`**
```python
class Settings(BaseSettings):
    num_shards: int = 4
    host: str = "0.0.0.0"
    port: int = 8080
    # ... more settings
```
**Purpose**: **CENTRALIZED CONFIGURATION** - Single source of truth for all settings.
- **Environment Variables**: Automatically loads from `SHARDED_SERVICE_*` env vars
- **Type Safety**: Pydantic ensures correct types
- **Defaults**: Sensible defaults for all settings

#### **Function: `get_environment_info()`**
```python
@lru_cache(maxsize=1)
def get_environment_info() -> Dict[str, str]:
```
**Purpose**: **ENVIRONMENT DETECTION** - Gathers runtime environment information.
- **Kubernetes Detection**: Identifies if running in K8s
- **Caching**: Uses `@lru_cache` to avoid repeated environment lookups
- **Monitoring**: Useful for debugging and monitoring

---

## 📈 Metrics & Monitoring

### `src/sharded_service/core/metrics.py`

Prometheus metrics collection system.

#### **Class: `MetricsCollector`**
```python
class MetricsCollector:
    def __init__(self):
        # Initialize Prometheus metrics
        self.http_requests_total = Counter(...)
        self.http_request_duration = Histogram(...)
        self.shard_user_count = Gauge(...)
```
**Purpose**: **METRICS COLLECTION** - Centralized metrics management.
- **Prometheus Integration**: Uses official Prometheus client
- **Multiple Metric Types**: Counters, Gauges, Histograms
- **Labels**: Supports dimensional metrics (shard, endpoint, status)

#### **Method: `record_request()`**
```python
def record_request(self, method: str, endpoint: str, status_code: int, duration: float, shard_id: Optional[int] = None):
```
**Purpose**: **REQUEST TRACKING** - Records HTTP request metrics.
- **Automatic Labeling**: Adds method, endpoint, status labels
- **Duration Tracking**: Records response time histograms
- **Shard Attribution**: Links requests to specific shards

#### **Method: `update_shard_metrics()`**
```python
def update_shard_metrics(self, shard_stats: List[ShardStats]):
```
**Purpose**: **SHARD MONITORING** - Updates shard-specific metrics.
- **User Counts**: Tracks users per shard for balance monitoring
- **Memory Usage**: Monitors memory consumption per shard
- **Request Distribution**: Shows request patterns across shards

---

## 🚀 Application Bootstrap

### `src/sharded_service/main.py`

FastAPI application factory and configuration.

#### **Function: `create_app()`**
```python
def create_app() -> FastAPI:
    app = FastAPI(
        title="🚀 Sharded Data Service API",
        description="...",
        # ... configuration
    )
```
**Purpose**: **APPLICATION FACTORY** - Creates and configures FastAPI application.
- **Middleware Stack**: Sets up security, rate limiting, CORS
- **Router Registration**: Includes all API routers
- **Documentation**: Configures Swagger UI and OpenAPI
- **Lifecycle Management**: Sets up startup/shutdown handlers

#### **Middleware: `add_request_id()`**
```python
@app.middleware("http")
async def add_request_id(request: Request, call_next):
    # Generate unique request ID
    global _request_counter
    with _counter_lock:
        _request_counter += 1
        request_id = f"req_{int(time.time())}_{_request_counter}"
```
**Purpose**: **REQUEST TRACING** - Adds unique ID to every request.
- **Thread Safety**: Uses lock for counter increment
- **Unique IDs**: Combines timestamp and counter
- **Debugging**: Helps trace requests through logs

#### **Middleware: `validate_content_type()`**
```python
@app.middleware("http")
async def validate_content_type(request: Request, call_next):
    if request.method == "POST":
        content_type = request.headers.get("content-type", "").lower()
        if not content_type.startswith("application/json"):
            return JSONResponse(status_code=415, ...)
```
**Purpose**: **SECURITY VALIDATION** - Enforces JSON content type for POST requests.
- **Early Validation**: Rejects invalid requests before processing
- **Security**: Prevents content-type confusion attacks
- **Clear Errors**: Returns proper HTTP status codes

#### **Function: `lifespan()`**
```python
@asynccontextmanager
async def lifespan(app: FastAPI):
    # Startup
    logger.info(f"Starting Sharded Data Service v{__version__}")
    # ... initialization
    yield
    # Shutdown
    logger.info("Initiating graceful shutdown...")
```
**Purpose**: **LIFECYCLE MANAGEMENT** - Handles application startup and shutdown.
- **Initialization**: Sets up sharding engine, metrics, signal handlers
- **Graceful Shutdown**: Ensures clean shutdown with request completion
- **Resource Cleanup**: Logs final statistics before shutdown

---

## 🔗 Dependency Injection

### `src/sharded_service/dependencies.py`

Shared dependency management for FastAPI.

#### **Function: `get_sharding_engine()`**
```python
@lru_cache(maxsize=1)
def get_sharding_engine() -> ShardingEngine:
    return ShardingEngine(num_shards=settings.num_shards)
```
**Purpose**: **SINGLETON PATTERN** - Ensures single ShardingEngine instance.
- **Caching**: `@lru_cache` creates singleton
- **Dependency Injection**: Used by FastAPI's `Depends()` system
- **Configuration**: Uses settings for shard count
- **Thread Safety**: Single instance shared across all requests

---

## 🔄 Data Flow Summary

### **Storage Flow (POST /store)**
1. **API Layer** (`store.py:store_user_data()`) - Validates request
2. **Sharding Engine** (`engine.py:store_user()`) - Routes to shard
3. **Hash Calculation** (`engine.py:calculate_shard_id()`) - Determines shard
4. **Shard Storage** (`engine.py:Shard.store_user()`) - Stores data with locks
5. **Metrics Update** (`metrics.py:record_request()`) - Records metrics
6. **Response** - Returns success with shard info

### **Retrieval Flow (GET /user/{id})**
1. **API Layer** (`lookup.py:get_user_data()`) - Extracts user ID
2. **Sharding Engine** (`engine.py:get_user()`) - Routes to shard
3. **Hash Calculation** (`engine.py:calculate_shard_id()`) - Same algorithm
4. **Shard Lookup** (`engine.py:Shard.get_user()`) - Retrieves data
5. **Response** - Returns data with shard info

### **Key Design Principles**
- **Deterministic Hashing**: Same user always goes to same shard
- **Thread Safety**: All operations use proper locking
- **Fail Fast**: Early validation prevents invalid operations
- **Observability**: Comprehensive metrics and logging
- **Separation of Concerns**: Clear layer boundaries

---

*This implementation guide provides the technical foundation for understanding how the sharded data service achieves consistent, scalable, and observable data distribution.*