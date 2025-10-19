# 🚀 Sharded Data Service - Complete API Documentation

## 📋 Table of Contents

- [Overview](#overview)
- [Authentication](#authentication)
- [Rate Limiting](#rate-limiting)
- [Request/Response Format](#requestresponse-format)
- [Error Handling](#error-handling)
- [API Endpoints](#api-endpoints)
- [Data Models](#data-models)
- [Examples](#examples)
- [SDKs & Client Libraries](#sdks--client-libraries)
- [Monitoring & Metrics](#monitoring--metrics)

## 🎯 Overview

The Sharded Data Service is a production-ready, horizontally scalable data storage service that automatically distributes user data across multiple shards using consistent hashing. This ensures optimal performance, even data distribution, and predictable lookup behavior.

### Key Features
- ⚡ **High Performance**: Sub-millisecond response times
- 🔄 **Horizontal Scaling**: Configurable shard count (default: 4)
- 🛡️ **Enterprise Security**: Rate limiting, input validation, security headers
- 📊 **Comprehensive Monitoring**: Prometheus metrics, health checks
- 🐳 **Cloud Native**: Kubernetes-ready with full deployment manifests

### Base URLs
- **Production**: `https://api.example.com`
- **Staging**: `https://staging-api.example.com`
- **Development**: `http://localhost:8080`

## 🔐 Authentication

Currently, the API does not require authentication. All endpoints are publicly accessible but protected by rate limiting.

> **Future Enhancement**: OAuth 2.0 and API key authentication will be added in v2.0.

## 🚦 Rate Limiting

All API endpoints (except health checks) are rate-limited to prevent abuse:

- **Default Limit**: 100 requests per minute per IP address
- **Burst Allowance**: 10 additional requests
- **Headers Returned**:
  - `X-RateLimit-Limit`: Maximum requests per window
  - `X-RateLimit-Remaining`: Remaining requests in current window
  - `X-RateLimit-Reset`: Time when the rate limit resets

### Rate Limit Response
```json
{
  "error": "RateLimitExceeded",
  "message": "Rate limit exceeded: 100 requests per minute",
  "request_id": "req_1697539800_123",
  "retry_after": 60
}
```

## 📨 Request/Response Format

### Request Headers
```http
Content-Type: application/json
Accept: application/json
User-Agent: YourApp/1.0.0
```

### Response Headers
```http
Content-Type: application/json
X-Request-ID: req_1697539800_123
X-Process-Time: 0.045
X-Content-Type-Options: nosniff
X-Frame-Options: DENY
```

### Standard Response Format
```json
{
  "success": true,
  "data": { /* response data */ },
  "metadata": {
    "request_id": "req_1697539800_123",
    "timestamp": "2023-10-17T10:30:00Z",
    "shard_id": 2
  }
}
```

## 🚨 Error Handling

All errors follow a consistent format with appropriate HTTP status codes:

### Error Response Structure
```json
{
  "error": "ErrorType",
  "message": "Human-readable error description",
  "request_id": "req_1697539800_123",
  "timestamp": "2023-10-17T10:30:00Z",
  "details": {
    "field": "userId",
    "constraint": "alphanumeric characters only"
  }
}
```

### HTTP Status Codes
| Code | Description | When Used |
|------|-------------|-----------|
| `200` | OK | Successful requests |
| `400` | Bad Request | Invalid request parameters |
| `404` | Not Found | User or resource not found |
| `415` | Unsupported Media Type | Wrong Content-Type header |
| `422` | Unprocessable Entity | Invalid data format |
| `429` | Too Many Requests | Rate limit exceeded |
| `500` | Internal Server Error | Unexpected server errors |
| `503` | Service Unavailable | Service shutting down |

## 🛠️ API Endpoints

### 1. Store User Data

Store or update user data in the appropriate shard.

**Endpoint**: `POST /store`

**Request Body**:
```json
{
  "userId": "john.doe@company.com",
  "data": {
    "name": "John Doe",
    "email": "john.doe@company.com",
    "department": "Engineering",
    "preferences": {
      "theme": "dark",
      "notifications": true
    }
  }
}
```

**Response** (200 OK):
```json
{
  "success": true,
  "shard_id": 2,
  "user_id": "john.doe@company.com",
  "message": "Data stored successfully",
  "timestamp": "2023-10-17T10:30:00Z",
  "is_update": false
}
```

**Validation Rules**:
- `userId`: 1-100 characters, pattern: `^[a-zA-Z0-9._@-]+$`
- `data`: Valid JSON object, max size: 1MB
- Content-Type must be `application/json`

### 2. Retrieve User Data

Retrieve user data by userId.

**Endpoint**: `GET /user/{userId}`

**Path Parameters**:
- `userId` (string, required): User identifier

**Response** (200 OK):
```json
{
  "found": true,
  "user_id": "john.doe@company.com",
  "shard_id": 2,
  "data": {
    "name": "John Doe",
    "email": "john.doe@company.com",
    "department": "Engineering",
    "preferences": {
      "theme": "dark",
      "notifications": true
    }
  },
  "timestamp": "2023-10-17T10:30:00Z"
}
```

**Response** (404 Not Found):
```json
{
  "found": false,
  "user_id": "nonexistent@example.com",
  "shard_id": 1,
  "data": null,
  "timestamp": "2023-10-17T10:30:00Z"
}
```

### 3. Inspect Shard Contents

Retrieve all users in a specific shard (useful for debugging).

**Endpoint**: `GET /shard/{shard_id}`

**Path Parameters**:
- `shard_id` (integer, required): Shard identifier (0 to num_shards-1)

**Query Parameters**:
- `limit` (integer, optional): Maximum users to return (default: 100)

**Response** (200 OK):
```json
{
  "shard_id": 2,
  "user_count": 1250,
  "users": {
    "john.doe@company.com": {
      "name": "John Doe",
      "email": "john.doe@company.com"
    },
    "jane.smith@company.com": {
      "name": "Jane Smith",
      "email": "jane.smith@company.com"
    }
  },
  "truncated": true,
  "max_users_returned": 100
}
```

### 4. System Statistics

Get comprehensive system statistics.

**Endpoint**: `GET /stats`

**Response** (200 OK):
```json
{
  "total_users": 5000,
  "total_requests": 25000,
  "num_shards": 4,
  "uptime_seconds": 3600.5,
  "memory_usage_bytes": 8192000,
  "distribution_coefficient": 0.05,
  "shards": [
    {
      "shard_id": 0,
      "user_count": 1250,
      "total_requests": 6250,
      "memory_usage_bytes": 2048000,
      "last_access": "2023-10-17T10:29:45Z"
    }
  ],
  "timestamp": "2023-10-17T10:30:00Z"
}
```

### 5. Health Check

Comprehensive health status with component checks.

**Endpoint**: `GET /health`

**Response** (200 OK):
```json
{
  "status": "healthy",
  "timestamp": "2023-10-17T10:30:00Z",
  "version": "1.0.0",
  "uptime_seconds": 3600.5,
  "checks": {
    "memory_usage": true,
    "shard_availability": true,
    "metrics_collection": true
  }
}
```

### 6. Readiness Probe

Kubernetes readiness probe endpoint.

**Endpoint**: `GET /ready`

**Response** (200 OK):
```json
{
  "status": "ready"
}
```

### 7. Liveness Probe

Kubernetes liveness probe endpoint.

**Endpoint**: `GET /liveness`

**Response** (200 OK):
```json
{
  "status": "alive"
}
```

### 8. Prometheus Metrics

Prometheus-formatted metrics for monitoring.

**Endpoint**: `GET /metrics`

**Response** (200 OK):
```
# HELP http_requests_total Total HTTP requests
# TYPE http_requests_total counter
http_requests_total{endpoint="/store",method="POST",shard="2",status="200"} 1250.0

# HELP shard_user_count Number of users in each shard
# TYPE shard_user_count gauge
shard_user_count{shard="0"} 1250.0
shard_user_count{shard="1"} 1245.0
```

## 📊 Data Models

### StoreRequest
```json
{
  "userId": "string (1-100 chars, pattern: ^[a-zA-Z0-9._@-]+$)",
  "data": "object (max 1MB JSON)"
}
```

### StoreResponse
```json
{
  "success": "boolean",
  "shard_id": "integer",
  "user_id": "string",
  "message": "string",
  "timestamp": "string (ISO 8601)",
  "is_update": "boolean"
}
```

### UserLookupResponse
```json
{
  "found": "boolean",
  "user_id": "string",
  "shard_id": "integer",
  "data": "object | null",
  "timestamp": "string (ISO 8601)"
}
```

### SystemStats
```json
{
  "total_users": "integer",
  "total_requests": "integer",
  "num_shards": "integer",
  "uptime_seconds": "number",
  "memory_usage_bytes": "integer",
  "distribution_coefficient": "number",
  "shards": "array of ShardStats",
  "timestamp": "string (ISO 8601)"
}
```

## 💡 Examples

### Store User with Complex Data
```bash
curl -X POST "https://api.example.com/store" \
  -H "Content-Type: application/json" \
  -d '{
    "userId": "employee.12345@company.com",
    "data": {
      "personal": {
        "firstName": "Alice",
        "lastName": "Johnson",
        "email": "alice.johnson@company.com",
        "phone": "+1-555-0123"
      },
      "professional": {
        "department": "Engineering",
        "title": "Senior Software Engineer",
        "manager": "bob.smith@company.com",
        "startDate": "2022-01-15"
      },
      "preferences": {
        "theme": "dark",
        "language": "en-US",
        "timezone": "America/New_York",
        "notifications": {
          "email": true,
          "push": false,
          "sms": true
        }
      },
      "metadata": {
        "source": "hr_system",
        "version": "1.2.0",
        "tags": ["employee", "engineering", "senior"]
      }
    }
  }'
```

### Batch User Lookup Script
```bash
#!/bin/bash
USERS=("user1@example.com" "user2@example.com" "user3@example.com")

for user in "${USERS[@]}"; do
  echo "Looking up: $user"
  curl -s "https://api.example.com/user/$user" | jq '.found, .shard_id'
  echo "---"
done
```

### Monitor Shard Distribution
```bash
# Get system stats and check distribution
curl -s "https://api.example.com/stats" | jq '{
  total_users: .total_users,
  distribution_coefficient: .distribution_coefficient,
  shard_distribution: [.shards[] | {shard_id, user_count}]
}'
```

## 📚 SDKs & Client Libraries

### Python SDK Example
```python
import requests
from typing import Dict, Any, Optional

class ShardedDataClient:
    def __init__(self, base_url: str = "https://api.example.com"):
        self.base_url = base_url.rstrip('/')
        self.session = requests.Session()
        self.session.headers.update({
            'Content-Type': 'application/json',
            'User-Agent': 'ShardedDataClient/1.0.0'
        })
    
    def store_user(self, user_id: str, data: Dict[str, Any]) -> Dict[str, Any]:
        """Store user data."""
        response = self.session.post(
            f"{self.base_url}/store",
            json={"userId": user_id, "data": data}
        )
        response.raise_for_status()
        return response.json()
    
    def get_user(self, user_id: str) -> Optional[Dict[str, Any]]:
        """Retrieve user data."""
        response = self.session.get(f"{self.base_url}/user/{user_id}")
        if response.status_code == 404:
            return None
        response.raise_for_status()
        result = response.json()
        return result['data'] if result['found'] else None
    
    def get_stats(self) -> Dict[str, Any]:
        """Get system statistics."""
        response = self.session.get(f"{self.base_url}/stats")
        response.raise_for_status()
        return response.json()

# Usage
client = ShardedDataClient()
client.store_user("user@example.com", {"name": "John", "age": 30})
user_data = client.get_user("user@example.com")
```

### JavaScript/Node.js SDK Example
```javascript
class ShardedDataClient {
  constructor(baseUrl = 'https://api.example.com') {
    this.baseUrl = baseUrl.replace(/\/$/, '');
  }

  async storeUser(userId, data) {
    const response = await fetch(`${this.baseUrl}/store`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        'User-Agent': 'ShardedDataClient/1.0.0'
      },
      body: JSON.stringify({ userId, data })
    });
    
    if (!response.ok) {
      throw new Error(`HTTP ${response.status}: ${response.statusText}`);
    }
    
    return response.json();
  }

  async getUser(userId) {
    const response = await fetch(`${this.baseUrl}/user/${userId}`);
    
    if (response.status === 404) {
      return null;
    }
    
    if (!response.ok) {
      throw new Error(`HTTP ${response.status}: ${response.statusText}`);
    }
    
    const result = await response.json();
    return result.found ? result.data : null;
  }
}

// Usage
const client = new ShardedDataClient();
await client.storeUser('user@example.com', { name: 'John', age: 30 });
const userData = await client.getUser('user@example.com');
```

## 📊 Monitoring & Metrics

### Key Metrics to Monitor

1. **Request Metrics**
   - `http_requests_total` - Total requests by endpoint/status
   - `http_request_duration_seconds` - Response time distribution

2. **Business Metrics**
   - `shard_user_count` - Users per shard (monitor for imbalance)
   - `shard_request_count_total` - Requests per shard

3. **System Metrics**
   - `memory_usage_bytes` - Memory usage by component
   - `system_uptime_seconds` - Service uptime
   - `active_connections` - Current connections

### Grafana Dashboard Queries

**Request Rate**:
```promql
rate(http_requests_total[5m])
```

**Success Rate**:
```promql
sum(rate(http_requests_total{status=~"2.."}[5m])) / sum(rate(http_requests_total[5m])) * 100
```

**Shard Distribution**:
```promql
shard_user_count
```

**95th Percentile Response Time**:
```promql
histogram_quantile(0.95, rate(http_request_duration_seconds_bucket[5m]))
```

### Alerting Rules

```yaml
groups:
- name: sharded-data-service
  rules:
  - alert: HighErrorRate
    expr: sum(rate(http_requests_total{status=~"5.."}[5m])) / sum(rate(http_requests_total[5m])) > 0.05
    for: 2m
    labels:
      severity: warning
    annotations:
      summary: "High error rate detected"
      
  - alert: ShardImbalance
    expr: max(shard_user_count) / avg(shard_user_count) > 1.5
    for: 5m
    labels:
      severity: warning
    annotations:
      summary: "Shard distribution is imbalanced"
```

---

## 🔗 Additional Resources

- **OpenAPI Specification**: `/docs` (Swagger UI)
- **ReDoc Documentation**: `/redoc` (Alternative API docs)
- **GitHub Repository**: https://github.com/example/sharded-data-service
- **Issue Tracker**: https://github.com/example/sharded-data-service/issues
- **Wiki**: https://github.com/example/sharded-data-service/wiki

---

**Last Updated**: October 2023 | **API Version**: 1.0.0