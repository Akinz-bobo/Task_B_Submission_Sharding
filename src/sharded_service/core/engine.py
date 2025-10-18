"""
Core sharding engine implementation.

This module provides the main ShardingEngine class that handles data
distribution, storage, and retrieval across multiple shards using
consistent hash-based partitioning.
"""

import asyncio
import hashlib
import logging
import sys
import threading
import time
from datetime import datetime, timezone
from typing import Any, Dict, Optional

from sharded_service.core.config import settings
from sharded_service.core.models import (
    ShardStats,
    StoreResponse,
    SystemStats,
    UserLookupResponse,
)

logger = logging.getLogger(__name__)


class Shard:
    """Individual shard implementation with thread-safe operations."""

    def __init__(self, shard_id: int) -> None:
        """Initialize a shard with given ID."""
        self.shard_id = shard_id
        self.data: Dict[str, Dict[str, Any]] = {}
        self.request_count = 0
        self.last_access: Optional[datetime] = None
        self._lock = threading.RLock()  # Thread-safe operations
        self._memory_cache: Optional[int] = None
        self._memory_cache_time: float = 0

    def store(self, user_id: str, user_data: Dict[str, Any]) -> bool:
        """Store user data in this shard (thread-safe)."""
        with self._lock:
            is_update = user_id in self.data
            self.data[user_id] = user_data.copy()
            self.request_count += 1
            self.last_access = datetime.now(timezone.utc)
            # Invalidate memory cache
            self._memory_cache = None

            logger.debug(
                f"Stored user {user_id} in shard {self.shard_id} "
                f"({'update' if is_update else 'new'})"
            )
            return is_update

    def get(self, user_id: str) -> Optional[Dict[str, Any]]:
        """Retrieve user data from this shard (thread-safe)."""
        with self._lock:
            self.last_access = datetime.now(timezone.utc)
            data = self.data.get(user_id)
            if data is not None:
                logger.debug(f"Retrieved user {user_id} from shard {self.shard_id}")
            return data.copy() if data else None

    def get_all_users(self, limit: Optional[int] = None) -> Dict[str, Dict[str, Any]]:
        """Get all users in this shard, optionally limited (thread-safe)."""
        with self._lock:
            users = dict(self.data)
            if limit and len(users) > limit:
                # Return first N users (in insertion order for Python 3.7+)
                users = dict(list(users.items())[:limit])
            return users

    def get_stats(self) -> ShardStats:
        """Get statistics for this shard (thread-safe with caching)."""
        with self._lock:
            # Use cached memory calculation if available and recent
            now = time.time()
            if (
                self._memory_cache is not None and now - self._memory_cache_time < 10
            ):  # 10-second cache
                memory_usage = self._memory_cache
            else:
                # Calculate memory usage (expensive operation)
                memory_usage = sys.getsizeof(self.data)
                for user_id, user_data in self.data.items():
                    memory_usage += sys.getsizeof(user_id)
                    memory_usage += sys.getsizeof(user_data)
                    for key, value in user_data.items():
                        memory_usage += sys.getsizeof(key) + sys.getsizeof(value)

                # Cache the result
                self._memory_cache = memory_usage
                self._memory_cache_time = now

            return ShardStats(
                shard_id=self.shard_id,
                user_count=len(self.data),
                total_requests=self.request_count,
                memory_usage_bytes=memory_usage,
                last_access=self.last_access,
            )

    def clear(self) -> None:
        """Clear all data from this shard (thread-safe)."""
        with self._lock:
            self.data.clear()
            self.request_count = 0
            self._memory_cache = None
            logger.info(f"Cleared all data from shard {self.shard_id}")


class ShardingEngine:
    """
    Main sharding engine that distributes data across multiple shards.

    Uses MD5 hash-based consistent sharding for even distribution and
    deterministic shard assignment.
    """

    def __init__(self, num_shards: Optional[int] = None) -> None:
        """Initialize the sharding engine with specified number of shards."""
        self.num_shards = num_shards or settings.num_shards
        self.shards: Dict[int, Shard] = {i: Shard(i) for i in range(self.num_shards)}
        self.start_time = time.time()

        logger.info(f"Initialized ShardingEngine with {self.num_shards} shards")

    def calculate_shard_id(self, user_id: str) -> int:
        """
        Calculate which shard a user belongs to using consistent hashing.

        Args:
            user_id: The user identifier

        Returns:
            Shard ID (0 to num_shards-1)
        """
        # Use MD5 for consistent hashing across restarts
        hash_value = hashlib.md5(user_id.encode("utf-8")).hexdigest()
        # Convert hex to integer for modulo operation
        hash_int = int(hash_value, 16)
        # Assign to shard using modulo
        return hash_int % self.num_shards

    def store_user(self, user_id: str, user_data: Dict[str, Any]) -> StoreResponse:
        """
        Store user data in the appropriate shard.

        Args:
            user_id: Unique user identifier
            user_data: User data to store

        Returns:
            StoreResponse with operation details
        """
        shard_id = self.calculate_shard_id(user_id)
        shard = self.shards[shard_id]

        # Check resource limits BEFORE storing
        self._enforce_resource_limits()

        # Store data and track if it's an update
        is_update = shard.store(user_id, user_data)

        logger.info(
            f"{'Updated' if is_update else 'Stored'} user {user_id} "
            f"in shard {shard_id}"
        )

        # Periodically check resource limits and shard balance
        # Check every 50 operations to avoid overhead
        self.operation_count = getattr(self, "operation_count", 0) + 1
        if self.operation_count % 50 == 0:
            self._check_resource_limits()

        return StoreResponse(
            success=True,
            shard_id=shard_id,
            user_id=user_id,
            message=f"Data {'updated' if is_update else 'stored'} successfully",
            is_update=is_update,
        )

    async def store_user_async(
        self, user_id: str, user_data: Dict[str, Any]
    ) -> StoreResponse:
        """
        Async version of store_user for better concurrency.

        Args:
            user_id: Unique user identifier
            user_data: User data to store

        Returns:
            StoreResponse with operation details
        """
        # Offload CPU-intensive operations to thread pool
        loop = asyncio.get_running_loop()

        # Calculate shard in thread pool
        shard_id = await loop.run_in_executor(None, self.calculate_shard_id, user_id)
        shard = self.shards[shard_id]

        # Enforce resource limits asynchronously
        await loop.run_in_executor(None, self._enforce_resource_limits)

        # Store data in thread pool (thread-safe with locks)
        is_update = await loop.run_in_executor(None, shard.store, user_id, user_data)

        logger.info(
            f"{'Updated' if is_update else 'Stored'} user {user_id} "
            f"in shard {shard_id} (async)"
        )

        # Periodically check resource limits
        self.operation_count = getattr(self, "operation_count", 0) + 1
        if self.operation_count % 50 == 0:
            await loop.run_in_executor(None, self._check_resource_limits)

        return StoreResponse(
            success=True,
            shard_id=shard_id,
            user_id=user_id,
            message=f"Data {'updated' if is_update else 'stored'} successfully",
            is_update=is_update,
        )

    def get_user(self, user_id: str) -> UserLookupResponse:
        """
        Retrieve user data from the appropriate shard.

        Args:
            user_id: User identifier to look up

        Returns:
            UserLookupResponse with user data if found
        """
        shard_id = self.calculate_shard_id(user_id)
        shard = self.shards[shard_id]

        user_data = shard.get(user_id)
        found = user_data is not None

        logger.debug(
            f"User lookup for {user_id}: "
            f"{'found' if found else 'not found'} in shard {shard_id}"
        )

        return UserLookupResponse(
            found=found, user_id=user_id, shard_id=shard_id, data=user_data
        )

    async def get_user_async(self, user_id: str) -> UserLookupResponse:
        """
        Async version of get_user for better concurrency.

        Args:
            user_id: User identifier to look up

        Returns:
            UserLookupResponse with user data if found
        """
        loop = asyncio.get_running_loop()

        # Calculate shard in thread pool
        shard_id = await loop.run_in_executor(None, self.calculate_shard_id, user_id)
        shard = self.shards[shard_id]

        # Get data in thread pool (thread-safe with locks)
        user_data = await loop.run_in_executor(None, shard.get, user_id)
        found = user_data is not None

        logger.debug(
            f"User lookup for {user_id}: "
            f"{'found' if found else 'not found'} in shard {shard_id} (async)"
        )

        return UserLookupResponse(
            found=found, user_id=user_id, shard_id=shard_id, data=user_data
        )

    def get_shard_contents(
        self, shard_id: int, limit: Optional[int] = 100
    ) -> Dict[str, Dict[str, Any]]:
        """
        Get all users in a specific shard.

        Args:
            shard_id: Shard to query
            limit: Maximum number of users to return

        Returns:
            Dictionary of user data in the shard

        Raises:
            ValueError: If shard_id is invalid
        """
        if shard_id < 0 or shard_id >= self.num_shards:
            raise ValueError(f"Invalid shard_id: {shard_id}")

        return self.shards[shard_id].get_all_users(limit)

    def get_shard_stats(self, shard_id: int) -> ShardStats:
        """
        Get statistics for a specific shard.

        Args:
            shard_id: Shard to get stats for

        Returns:
            ShardStats object

        Raises:
            ValueError: If shard_id is invalid
        """
        if shard_id < 0 or shard_id >= self.num_shards:
            raise ValueError(f"Invalid shard_id: {shard_id}")

        return self.shards[shard_id].get_stats()

    def get_system_stats(self) -> SystemStats:
        """
        Get overall system statistics across all shards.

        Returns:
            SystemStats with aggregated information
        """
        shard_stats = [shard.get_stats() for shard in self.shards.values()]

        total_users = sum(stats.user_count for stats in shard_stats)
        total_requests = sum(stats.total_requests for stats in shard_stats)
        total_memory = sum(stats.memory_usage_bytes for stats in shard_stats)

        # Calculate distribution quality (coefficient of variation)
        if total_users > 0:
            user_counts = [stats.user_count for stats in shard_stats]
            avg_users = total_users / self.num_shards
            variance = (
                sum((count - avg_users) ** 2 for count in user_counts) / self.num_shards
            )
            std_dev = variance**0.5
            distribution_coefficient = std_dev / avg_users if avg_users > 0 else 0.0
        else:
            distribution_coefficient = 0.0

        uptime = time.time() - self.start_time

        return SystemStats(
            total_users=total_users,
            total_requests=total_requests,
            num_shards=self.num_shards,
            uptime_seconds=uptime,
            memory_usage_bytes=total_memory,
            distribution_coefficient=distribution_coefficient,
            shards=shard_stats,
        )

    async def get_system_stats_async(self) -> SystemStats:
        """
        Async version of get_system_stats - collects stats from all shards concurrently.

        Returns:
            SystemStats with aggregated information
        """
        loop = asyncio.get_running_loop()

        # Collect stats from all shards concurrently
        tasks = [
            loop.run_in_executor(None, shard.get_stats)
            for shard in self.shards.values()
        ]
        shard_stats = await asyncio.gather(*tasks)

        total_users = sum(stats.user_count for stats in shard_stats)
        total_requests = sum(stats.total_requests for stats in shard_stats)
        total_memory = sum(stats.memory_usage_bytes for stats in shard_stats)

        # Calculate distribution quality (coefficient of variation)
        if total_users > 0:
            user_counts = [stats.user_count for stats in shard_stats]
            avg_users = total_users / self.num_shards
            variance = (
                sum((count - avg_users) ** 2 for count in user_counts) / self.num_shards
            )
            std_dev = variance**0.5
            distribution_coefficient = std_dev / avg_users if avg_users > 0 else 0.0
        else:
            distribution_coefficient = 0.0

        uptime = time.time() - self.start_time

        return SystemStats(
            total_users=total_users,
            total_requests=total_requests,
            num_shards=self.num_shards,
            uptime_seconds=uptime,
            memory_usage_bytes=total_memory,
            distribution_coefficient=distribution_coefficient,
            shards=shard_stats,
        )

    def clear_all_data(self) -> None:
        """Clear all data from all shards (use with caution)."""
        for shard in self.shards.values():
            shard.clear()
        logger.warning("Cleared all data from all shards")

    def _enforce_resource_limits(self) -> None:
        """Enforce resource limits, raising exceptions when exceeded."""
        try:
            stats = self.get_system_stats()

            # Check memory usage - enforce hard limit
            try:
                memory_mb = stats.memory_usage_bytes / (1024 * 1024)
                if memory_mb > settings.max_memory_mb:
                    error_msg = (
                        f"Memory limit exceeded: {memory_mb:.1f}MB > {settings.max_memory_mb}MB. "
                        "Operation rejected to prevent OOM."
                    )
                    logger.error(error_msg)
                    raise MemoryError(error_msg)
                elif memory_mb > settings.max_memory_mb * 0.9:
                    logger.warning(
                        f"Memory usage ({memory_mb:.1f}MB) approaching limit "
                        f"({settings.max_memory_mb}MB)"
                    )
            except MemoryError:
                raise  # Re-raise MemoryError
            except (ZeroDivisionError, AttributeError) as e:
                logger.error(f"Failed to check memory usage: {e}")

            # Check users per shard - enforce hard limit
            try:
                if stats.shards and len(stats.shards) > 0:
                    max_users_in_shard = max(shard.user_count for shard in stats.shards)
                    if max_users_in_shard >= settings.max_users_per_shard:
                        error_msg = (
                            f"Shard capacity exceeded: {max_users_in_shard} users >= "
                            f"{settings.max_users_per_shard} limit. Operation rejected."
                        )
                        logger.error(error_msg)
                        raise ValueError(error_msg)
                    elif max_users_in_shard > settings.max_users_per_shard * 0.9:
                        logger.warning(
                            f"Shard has {max_users_in_shard} users, approaching limit "
                            f"({settings.max_users_per_shard})"
                        )
            except ValueError:
                raise  # Re-raise ValueError
            except AttributeError as e:
                logger.error(f"Failed to check shard user limits: {e}")

        except (MemoryError, ValueError):
            raise  # Re-raise resource limit exceptions
        except Exception as e:
            logger.error(f"Resource limit enforcement failed: {e}")

    def _check_resource_limits(self) -> None:
        """Check if we're approaching resource limits."""
        try:
            stats = self.get_system_stats()

            # Check shard balance
            try:
                if stats.shards and len(stats.shards) > 1:
                    user_counts = [
                        shard.user_count
                        for shard in stats.shards
                        if shard.user_count > 0
                    ]
                    if len(user_counts) > 1:
                        max_users = max(user_counts)
                        min_users = min(user_counts)
                        imbalance_ratio = (
                            max_users / min_users if min_users > 0 else float("inf")
                        )

                        if imbalance_ratio > settings.shard_imbalance_threshold:
                            logger.warning(
                                f"Shard imbalance detected: ratio {imbalance_ratio:.2f} "
                                f"exceeds threshold {settings.shard_imbalance_threshold} "
                                f"(max: {max_users} users, min: {min_users} users)"
                            )

                            # Log per-shard details
                            for shard in stats.shards:
                                percentage = (
                                    (shard.user_count / stats.total_users * 100)
                                    if stats.total_users > 0
                                    else 0
                                )
                                logger.info(
                                    f"Shard {shard.shard_id}: {shard.user_count} users ({percentage:.1f}%)"
                                )
            except (ValueError, AttributeError, ZeroDivisionError) as e:
                logger.error(f"Failed to check shard balance: {e}")

        except Exception as e:
            logger.error(f"Resource limit check failed: {e}")

    def health_check(self) -> Dict[str, bool]:
        """
        Perform health checks on the sharding engine.

        Returns:
            Dictionary of health check results
        """
        checks = {}

        # Check shard availability
        try:
            for shard_id in range(self.num_shards):
                self.shards[shard_id].get_stats()
            checks["shard_availability"] = True
        except Exception as e:
            logger.error(f"Shard availability check failed: {e}")
            checks["shard_availability"] = False

        # Check memory usage
        try:
            stats = self.get_system_stats()
            memory_mb = stats.memory_usage_bytes / (1024 * 1024)
            checks["memory_usage"] = memory_mb < settings.max_memory_mb
        except Exception as e:
            logger.error(f"Memory usage check failed: {e}")
            checks["memory_usage"] = False

        return checks
