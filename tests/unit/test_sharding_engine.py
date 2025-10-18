"""
Unit tests for the sharding engine.

Tests the core sharding logic, data storage, and retrieval functionality.
"""

import pytest
from datetime import datetime, timezone

from sharded_service.core.engine import ShardingEngine, Shard
from sharded_service.core.models import StoreResponse, UserLookupResponse


class TestShard:
    """Test individual shard functionality."""
    
    def test_shard_initialization(self):
        """Test shard initialization."""
        shard = Shard(shard_id=0)
        assert shard.shard_id == 0
        assert len(shard.data) == 0
        assert shard.request_count == 0
        assert shard.last_access is None
    
    def test_store_user_new(self):
        """Test storing a new user."""
        shard = Shard(shard_id=0)
        user_data = {"name": "Alice", "age": 30}
        
        is_update = shard.store("user123", user_data)
        
        assert not is_update  # New user
        assert "user123" in shard.data
        assert shard.data["user123"] == user_data
        assert shard.request_count == 1
        assert shard.last_access is not None
    
    def test_store_user_update(self):
        """Test updating an existing user."""
        shard = Shard(shard_id=0)
        original_data = {"name": "Alice", "age": 30}
        updated_data = {"name": "Alice", "age": 31}
        
        # Store original
        shard.store("user123", original_data)
        initial_count = shard.request_count
        
        # Update
        is_update = shard.store("user123", updated_data)
        
        assert is_update  # Updated user
        assert shard.data["user123"] == updated_data
        assert shard.request_count == initial_count + 1
    
    def test_get_user_exists(self):
        """Test retrieving an existing user."""
        shard = Shard(shard_id=0)
        user_data = {"name": "Bob", "email": "bob@example.com"}
        
        shard.store("user456", user_data)
        retrieved_data = shard.get("user456")
        
        assert retrieved_data == user_data
        assert retrieved_data is not user_data  # Should be a copy
    
    def test_get_user_not_exists(self):
        """Test retrieving a non-existent user."""
        shard = Shard(shard_id=0)
        
        retrieved_data = shard.get("nonexistent")
        
        assert retrieved_data is None
    
    def test_get_all_users(self):
        """Test getting all users from a shard."""
        shard = Shard(shard_id=0)
        users = {
            "user1": {"name": "Alice"},
            "user2": {"name": "Bob"},
            "user3": {"name": "Charlie"}
        }
        
        for user_id, data in users.items():
            shard.store(user_id, data)
        
        all_users = shard.get_all_users()
        assert len(all_users) == 3
        assert all_users == users
    
    def test_get_all_users_with_limit(self):
        """Test getting users with a limit."""
        shard = Shard(shard_id=0)
        
        for i in range(5):
            shard.store(f"user{i}", {"name": f"User{i}"})
        
        limited_users = shard.get_all_users(limit=3)
        assert len(limited_users) == 3
    
    def test_get_stats(self):
        """Test getting shard statistics."""
        shard = Shard(shard_id=42)
        shard.store("user1", {"name": "Alice"})
        shard.store("user2", {"name": "Bob"})
        
        stats = shard.get_stats()
        
        assert stats.shard_id == 42
        assert stats.user_count == 2
        assert stats.total_requests == 2
        assert stats.memory_usage_bytes > 0
        assert stats.last_access is not None
    
    def test_clear(self):
        """Test clearing shard data."""
        shard = Shard(shard_id=0)
        shard.store("user1", {"name": "Alice"})
        
        assert len(shard.data) == 1
        
        shard.clear()
        
        assert len(shard.data) == 0


class TestShardingEngine:
    """Test the main sharding engine functionality."""
    
    def test_initialization(self):
        """Test engine initialization."""
        engine = ShardingEngine(num_shards=4)
        
        assert engine.num_shards == 4
        assert len(engine.shards) == 4
        assert all(isinstance(shard, Shard) for shard in engine.shards.values())
        assert engine.start_time > 0
    
    def test_calculate_shard_id_consistency(self):
        """Test that shard calculation is consistent."""
        engine = ShardingEngine(num_shards=4)
        user_id = "test_user_123"
        
        shard1 = engine.calculate_shard_id(user_id)
        shard2 = engine.calculate_shard_id(user_id)
        
        assert shard1 == shard2
        assert 0 <= shard1 < 4
    
    def test_calculate_shard_id_distribution(self):
        """Test that shard calculation distributes users evenly."""
        engine = ShardingEngine(num_shards=4)
        user_ids = [f"user_{i}" for i in range(1000)]
        
        shard_counts = {0: 0, 1: 0, 2: 0, 3: 0}
        for user_id in user_ids:
            shard_id = engine.calculate_shard_id(user_id)
            shard_counts[shard_id] += 1
        
        # Check distribution is reasonably even (within 20%)
        avg = 250
        for count in shard_counts.values():
            assert abs(count - avg) / avg < 0.2
    
    def test_store_user_success(self):
        """Test successful user storage."""
        engine = ShardingEngine(num_shards=4)
        user_id = "test_user"
        user_data = {"name": "Alice", "age": 30}
        
        response = engine.store_user(user_id, user_data)
        
        assert isinstance(response, StoreResponse)
        assert response.success
        assert response.user_id == user_id
        assert 0 <= response.shard_id < 4
        assert not response.is_update
    
    def test_store_user_update(self):
        """Test user data update."""
        engine = ShardingEngine(num_shards=4)
        user_id = "test_user"
        
        # Store original
        original_data = {"name": "Alice", "age": 30}
        response1 = engine.store_user(user_id, original_data)
        
        # Update
        updated_data = {"name": "Alice", "age": 31}
        response2 = engine.store_user(user_id, updated_data)
        
        assert response2.is_update
        assert response1.shard_id == response2.shard_id
    
    def test_get_user_found(self):
        """Test retrieving an existing user."""
        engine = ShardingEngine(num_shards=4)
        user_id = "test_user"
        user_data = {"name": "Bob", "email": "bob@example.com"}
        
        # Store user
        store_response = engine.store_user(user_id, user_data)
        
        # Retrieve user
        lookup_response = engine.get_user(user_id)
        
        assert isinstance(lookup_response, UserLookupResponse)
        assert lookup_response.found
        assert lookup_response.user_id == user_id
        assert lookup_response.shard_id == store_response.shard_id
        assert lookup_response.data == user_data
    
    def test_get_user_not_found(self):
        """Test retrieving a non-existent user."""
        engine = ShardingEngine(num_shards=4)
        user_id = "nonexistent_user"
        
        lookup_response = engine.get_user(user_id)
        
        assert not lookup_response.found
        assert lookup_response.user_id == user_id
        assert lookup_response.data is None
        assert 0 <= lookup_response.shard_id < 4
    
    def test_get_shard_contents(self):
        """Test retrieving shard contents."""
        engine = ShardingEngine(num_shards=4)
        
        # Store some users
        users = [
            ("user1", {"name": "Alice"}),
            ("user2", {"name": "Bob"}),
            ("user3", {"name": "Charlie"})
        ]
        
        shard_users = {}
        for user_id, data in users:
            response = engine.store_user(user_id, data)
            shard_id = response.shard_id
            if shard_id not in shard_users:
                shard_users[shard_id] = {}
            shard_users[shard_id][user_id] = data
        
        # Test each shard
        for shard_id, expected_users in shard_users.items():
            contents = engine.get_shard_contents(shard_id)
            assert contents == expected_users
    
    def test_get_shard_contents_invalid_shard(self):
        """Test error handling for invalid shard ID."""
        engine = ShardingEngine(num_shards=4)
        
        with pytest.raises(ValueError, match="Invalid shard_id"):
            engine.get_shard_contents(999)
    
    def test_get_shard_stats(self):
        """Test getting statistics for a specific shard."""
        engine = ShardingEngine(num_shards=4)
        user_data = {"name": "Test User"}
        
        # Store user to get a shard with data
        response = engine.store_user("test_user", user_data)
        shard_id = response.shard_id
        
        stats = engine.get_shard_stats(shard_id)
        
        assert stats.shard_id == shard_id
        assert stats.user_count == 1
        assert stats.total_requests == 1
        assert stats.memory_usage_bytes > 0
    
    def test_get_system_stats(self):
        """Test getting overall system statistics."""
        engine = ShardingEngine(num_shards=4)
        
        # Store some users
        users = [("user1", {"name": "Alice"}), ("user2", {"name": "Bob"})]
        for user_id, data in users:
            engine.store_user(user_id, data)
        
        stats = engine.get_system_stats()
        
        assert stats.total_users == 2
        assert stats.total_requests == 2
        assert stats.num_shards == 4
        assert stats.uptime_seconds > 0
        assert stats.memory_usage_bytes > 0
        assert len(stats.shards) == 4
        assert stats.distribution_coefficient >= 0.0
    
    def test_health_check(self):
        """Test health check functionality."""
        engine = ShardingEngine(num_shards=4)
        
        checks = engine.health_check()
        
        assert isinstance(checks, dict)
        assert "shard_availability" in checks
        assert "memory_usage" in checks
        assert checks["shard_availability"] is True
    
    def test_clear_all_data(self):
        """Test clearing all data from all shards."""
        engine = ShardingEngine(num_shards=4)
        
        # Store some data
        engine.store_user("user1", {"name": "Alice"})
        engine.store_user("user2", {"name": "Bob"})
        
        # Verify data exists
        stats_before = engine.get_system_stats()
        assert stats_before.total_users == 2
        
        # Clear all data
        engine.clear_all_data()
        
        # Verify data is gone
        stats_after = engine.get_system_stats()
        assert stats_after.total_users == 0
    
    @pytest.mark.parametrize("num_shards", [1, 2, 4, 8, 16])
    def test_different_shard_counts(self, num_shards):
        """Test engine with different shard counts."""
        engine = ShardingEngine(num_shards=num_shards)
        
        assert engine.num_shards == num_shards
        assert len(engine.shards) == num_shards
        
        # Test storing and retrieving with different shard counts
        user_data = {"name": "Test User"}
        response = engine.store_user("test_user", user_data)
        
        assert 0 <= response.shard_id < num_shards
        
        lookup = engine.get_user("test_user")
        assert lookup.found
        assert lookup.data == user_data