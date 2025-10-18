"""
Unit tests for data models and validation.

Tests Pydantic models, validation logic, and data structures.
"""

import json
import pytest
from datetime import datetime, timezone
from pydantic import ValidationError

from sharded_service.core.models import (
    StoreRequest,
    StoreResponse,
    UserLookupResponse,
    ShardStats,
    SystemStats,
    ShardContentsResponse,
    HealthResponse,
    ErrorResponse
)


class TestStoreRequest:
    """Test the StoreRequest model."""
    
    def test_valid_request(self):
        """Test valid store request."""
        request = StoreRequest(
            userId="user123",
            data={"name": "Alice", "age": 30}
        )
        
        assert request.userId == "user123"
        assert request.data == {"name": "Alice", "age": 30}
    
    def test_user_id_validation_empty(self):
        """Test user ID validation for empty string."""
        with pytest.raises(ValidationError) as exc_info:
            StoreRequest(userId="", data={})
        
        assert "ensure this value has at least 1 characters" in str(exc_info.value)
    
    def test_user_id_validation_too_long(self):
        """Test user ID validation for overly long string."""
        long_user_id = "x" * 101  # Exceeds 100 character limit
        
        with pytest.raises(ValidationError) as exc_info:
            StoreRequest(userId=long_user_id, data={})
        
        assert "ensure this value has at most 100 characters" in str(exc_info.value)
    
    def test_user_id_validation_invalid_characters(self):
        """Test user ID validation for invalid characters."""
        invalid_chars = ["user<script>", "user&amp;", "user\"test\"", "user'test'"]
        
        for invalid_id in invalid_chars:
            with pytest.raises(ValidationError) as exc_info:
                StoreRequest(userId=invalid_id, data={})
            assert "Invalid characters in userId" in str(exc_info.value)
    
    def test_user_id_validation_valid_characters(self):
        """Test user ID validation for valid characters."""
        valid_ids = ["user123", "user_test", "user-test", "USER123", "user_123-test"]
        
        for valid_id in valid_ids:
            request = StoreRequest(userId=valid_id, data={"test": True})
            assert request.userId == valid_id
    
    def test_data_size_validation_normal(self):
        """Test data size validation for normal payload."""
        normal_data = {"name": "Alice", "age": 30, "preferences": {"theme": "dark"}}
        
        request = StoreRequest(userId="user123", data=normal_data)
        assert request.data == normal_data
    
    def test_data_size_validation_large(self):
        """Test data size validation for large payload."""
        # Create data that exceeds 50KB limit
        large_data = {"large_field": "x" * 60000}
        
        with pytest.raises(ValidationError) as exc_info:
            StoreRequest(userId="user123", data=large_data)
        
        assert "Data payload exceeds 50KB limit" in str(exc_info.value)
    
    def test_regex_validation(self):
        """Test regex validation for userId."""
        # Test valid patterns
        valid_patterns = ["abc123", "user_123", "test-user", "User123"]
        for pattern in valid_patterns:
            request = StoreRequest(userId=pattern, data={})
            assert request.userId == pattern
        
        # Test invalid patterns
        invalid_patterns = ["user 123", "user@test", "user.test", "user/test"]
        for pattern in invalid_patterns:
            with pytest.raises(ValidationError):
                StoreRequest(userId=pattern, data={})


class TestStoreResponse:
    """Test the StoreResponse model."""
    
    def test_store_response_creation(self):
        """Test creating a store response."""
        response = StoreResponse(
            success=True,
            shard_id=2,
            user_id="user123",
            message="Data stored successfully",
            is_update=False
        )
        
        assert response.success is True
        assert response.shard_id == 2
        assert response.user_id == "user123"
        assert response.message == "Data stored successfully"
        assert response.is_update is False
        assert isinstance(response.timestamp, datetime)
    
    def test_store_response_with_update(self):
        """Test store response for update operation."""
        response = StoreResponse(
            success=True,
            shard_id=1,
            user_id="existing_user",
            message="Data updated successfully",
            is_update=True
        )
        
        assert response.is_update is True


class TestUserLookupResponse:
    """Test the UserLookupResponse model."""
    
    def test_user_found(self):
        """Test lookup response when user is found."""
        response = UserLookupResponse(
            found=True,
            user_id="user123",
            shard_id=2,
            data={"name": "Alice", "age": 30}
        )
        
        assert response.found is True
        assert response.user_id == "user123"
        assert response.shard_id == 2
        assert response.data == {"name": "Alice", "age": 30}
        assert isinstance(response.timestamp, datetime)
    
    def test_user_not_found(self):
        """Test lookup response when user is not found."""
        response = UserLookupResponse(
            found=False,
            user_id="nonexistent",
            shard_id=1,
            data=None
        )
        
        assert response.found is False
        assert response.data is None


class TestShardStats:
    """Test the ShardStats dataclass."""
    
    def test_shard_stats_creation(self):
        """Test creating shard statistics."""
        now = datetime.now(timezone.utc)
        stats = ShardStats(
            shard_id=0,
            user_count=100,
            total_requests=500,
            memory_usage_bytes=1024000,
            last_access=now
        )
        
        assert stats.shard_id == 0
        assert stats.user_count == 100
        assert stats.total_requests == 500
        assert stats.memory_usage_bytes == 1024000
        assert stats.last_access == now
    
    def test_shard_stats_defaults(self):
        """Test shard statistics with default values."""
        stats = ShardStats(shard_id=1)
        
        assert stats.shard_id == 1
        assert stats.user_count == 0
        assert stats.total_requests == 0
        assert stats.memory_usage_bytes == 0
        assert stats.last_access is None


class TestSystemStats:
    """Test the SystemStats model."""
    
    def test_system_stats_creation(self):
        """Test creating system statistics."""
        shard_stats = [
            ShardStats(shard_id=0, user_count=50, total_requests=200),
            ShardStats(shard_id=1, user_count=60, total_requests=300)
        ]
        
        stats = SystemStats(
            total_users=110,
            total_requests=500,
            num_shards=2,
            uptime_seconds=3600.5,
            memory_usage_bytes=2048000,
            distribution_coefficient=0.05,
            shards=shard_stats
        )
        
        assert stats.total_users == 110
        assert stats.total_requests == 500
        assert stats.num_shards == 2
        assert stats.uptime_seconds == 3600.5
        assert stats.memory_usage_bytes == 2048000
        assert stats.distribution_coefficient == 0.05
        assert len(stats.shards) == 2
        assert isinstance(stats.timestamp, datetime)


class TestShardContentsResponse:
    """Test the ShardContentsResponse model."""
    
    def test_shard_contents_response(self):
        """Test shard contents response."""
        users = {
            "user1": {"name": "Alice"},
            "user2": {"name": "Bob"}
        }
        
        response = ShardContentsResponse(
            shard_id=0,
            user_count=2,
            users=users,
            truncated=False,
            max_users_returned=100
        )
        
        assert response.shard_id == 0
        assert response.user_count == 2
        assert response.users == users
        assert response.truncated is False
        assert response.max_users_returned == 100
    
    def test_shard_contents_truncated(self):
        """Test shard contents response when truncated."""
        users = {"user1": {"name": "Alice"}}
        
        response = ShardContentsResponse(
            shard_id=1,
            user_count=100,  # More users than returned
            users=users,
            truncated=True,
            max_users_returned=1
        )
        
        assert response.truncated is True


class TestHealthResponse:
    """Test the HealthResponse model."""
    
    def test_health_response_healthy(self):
        """Test healthy status response."""
        checks = {
            "memory_usage": True,
            "shard_availability": True,
            "metrics_collection": True
        }
        
        response = HealthResponse(
            status="healthy",
            version="1.0.0",
            uptime_seconds=3600.0,
            checks=checks
        )
        
        assert response.status == "healthy"
        assert response.version == "1.0.0"
        assert response.uptime_seconds == 3600.0
        assert response.checks == checks
        assert isinstance(response.timestamp, datetime)
    
    def test_health_response_degraded(self):
        """Test degraded status response."""
        checks = {
            "memory_usage": False,
            "shard_availability": True
        }
        
        response = HealthResponse(
            status="degraded",
            version="1.0.0",
            uptime_seconds=1800.0,
            checks=checks
        )
        
        assert response.status == "degraded"
        assert response.checks["memory_usage"] is False


class TestErrorResponse:
    """Test the ErrorResponse model."""
    
    def test_error_response_basic(self):
        """Test basic error response."""
        response = ErrorResponse(
            error="ValidationError",
            message="Invalid input data"
        )
        
        assert response.error == "ValidationError"
        assert response.message == "Invalid input data"
        assert response.details is None
        assert response.request_id is None
        assert isinstance(response.timestamp, datetime)
    
    def test_error_response_with_details(self):
        """Test error response with additional details."""
        details = {
            "field": "userId",
            "constraint": "alphanumeric characters only"
        }
        
        response = ErrorResponse(
            error="ValidationError",
            message="Invalid user ID format",
            details=details,
            request_id="req_123456789"
        )
        
        assert response.error == "ValidationError"
        assert response.message == "Invalid user ID format"
        assert response.details == details
        assert response.request_id == "req_123456789"


class TestModelSerialization:
    """Test model serialization and deserialization."""
    
    def test_store_request_json_serialization(self):
        """Test JSON serialization of StoreRequest."""
        request = StoreRequest(
            userId="user123",
            data={"name": "Alice", "preferences": {"theme": "dark"}}
        )
        
        json_data = request.json()
        parsed_data = json.loads(json_data)
        
        assert parsed_data["userId"] == "user123"
        assert parsed_data["data"]["name"] == "Alice"
        assert parsed_data["data"]["preferences"]["theme"] == "dark"
    
    def test_store_response_json_serialization(self):
        """Test JSON serialization of StoreResponse."""
        response = StoreResponse(
            success=True,
            shard_id=2,
            user_id="user123",
            message="Success",
            is_update=False
        )
        
        json_data = response.json()
        parsed_data = json.loads(json_data)
        
        assert parsed_data["success"] is True
        assert parsed_data["shard_id"] == 2
        assert parsed_data["user_id"] == "user123"
        assert "timestamp" in parsed_data