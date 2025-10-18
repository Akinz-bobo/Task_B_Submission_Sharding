#!/usr/bin/env python3
"""
Comprehensive data ingestion test script for the Sharded Data Service.

This script demonstrates:
1. Basic CRUD operations
2. Load testing with concurrent requests
3. Metrics collection and analysis
4. Shard distribution verification
5. Error handling and edge cases
"""

import asyncio
import json
import random
import string
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Dict, List, Any

import httpx


class ShardedServiceTester:
    """Comprehensive tester for the Sharded Data Service."""
    
    def __init__(self, base_url: str = "http://localhost:8000"):
        self.base_url = base_url
        self.client = httpx.Client(timeout=30.0)
        self.async_client = httpx.AsyncClient(timeout=30.0)
        
    def __enter__(self):
        return self
        
    def __exit__(self, exc_type, exc_val, exc_tb):
        self.client.close()
        
    async def __aenter__(self):
        return self
        
    async def __aexit__(self, exc_type, exc_val, exc_tb):
        await self.async_client.aclose()

    def generate_user_data(self, size_kb: int = 1) -> Dict[str, Any]:
        """Generate realistic user data of specified size."""
        # Base user data
        data = {
            "name": f"User {random.randint(1000, 9999)}",
            "email": f"user{random.randint(1000, 9999)}@example.com",
            "age": random.randint(18, 80),
            "city": random.choice(["New York", "London", "Tokyo", "Paris", "Sydney"]),
            "preferences": {
                "theme": random.choice(["light", "dark"]),
                "language": random.choice(["en", "fr", "de", "es", "ja"]),
                "notifications": random.choice([True, False])
            },
            "created_at": time.time(),
            "last_login": time.time() - random.randint(0, 86400 * 30),  # Last 30 days
        }
        
        # Add padding data to reach desired size
        target_size = size_kb * 1024
        current_size = len(json.dumps(data).encode('utf-8'))
        
        if current_size < target_size:
            padding_size = target_size - current_size - 100  # Leave some buffer
            padding_data = ''.join(random.choices(string.ascii_letters + string.digits, 
                                                k=max(1, padding_size)))
            data["padding"] = padding_data
            
        return data

    def test_basic_operations(self) -> None:
        """Test basic CRUD operations."""
        print("🧪 Testing Basic Operations...")
        
        # Test 1: Store user data
        user_id = "test_user_123"
        user_data = self.generate_user_data(1)  # 1KB
        
        response = self.client.post(
            f"{self.base_url}/store",
            json={"userId": user_id, "data": user_data},
            headers={"Content-Type": "application/json"}
        )
        
        assert response.status_code == 200, f"Store failed: {response.text}"
        store_result = response.json()
        print(f"✅ Stored user {user_id} in shard {store_result['shard_id']}")
        
        # Test 2: Retrieve user data
        response = self.client.get(f"{self.base_url}/user/{user_id}")
        assert response.status_code == 200, f"Lookup failed: {response.text}"
        lookup_result = response.json()
        print(f"✅ Retrieved user {user_id} from shard {lookup_result['shard_id']}")
        
        # Test 3: Verify data integrity
        assert lookup_result["found"] == True
        assert lookup_result["data"]["name"] == user_data["name"]
        assert lookup_result["shard_id"] == store_result["shard_id"]
        print("✅ Data integrity verified")
        
        # Test 4: Update existing user
        updated_data = user_data.copy()
        updated_data["name"] = "Updated User"
        
        response = self.client.post(
            f"{self.base_url}/store",
            json={"userId": user_id, "data": updated_data}
        )
        
        assert response.status_code == 200
        update_result = response.json()
        assert update_result["is_update"] == True
        print("✅ User update verified")

    def test_concurrent_load(self, num_users: int = 100, num_threads: int = 10) -> Dict[str, Any]:
        """Test concurrent load with multiple threads."""
        print(f"🚀 Load Testing: {num_users} users with {num_threads} threads...")
        
        start_time = time.time()
        users_created = []
        errors = []
        
        def create_user(user_index: int) -> Dict[str, Any]:
            try:
                user_id = f"load_test_user_{user_index}"
                user_data = self.generate_user_data(random.randint(1, 5))  # 1-5KB
                
                response = self.client.post(
                    f"{self.base_url}/store",
                    json={"userId": user_id, "data": user_data}
                )
                
                if response.status_code == 200:
                    result = response.json()
                    return {
                        "user_id": user_id,
                        "shard_id": result["shard_id"],
                        "success": True,
                        "response_time": response.elapsed.total_seconds()
                    }
                else:
                    return {
                        "user_id": user_id,
                        "success": False,
                        "error": response.text,
                        "status_code": response.status_code
                    }
            except Exception as e:
                return {
                    "user_id": f"load_test_user_{user_index}",
                    "success": False,
                    "error": str(e)
                }
        
        # Execute concurrent requests
        with ThreadPoolExecutor(max_workers=num_threads) as executor:
            results = list(executor.map(create_user, range(num_users)))
        
        # Analyze results
        successful = [r for r in results if r.get("success")]
        failed = [r for r in results if not r.get("success")]
        
        end_time = time.time()
        total_time = end_time - start_time
        
        # Calculate statistics
        response_times = [r["response_time"] for r in successful if "response_time" in r]
        avg_response_time = sum(response_times) / len(response_times) if response_times else 0
        
        # Analyze shard distribution
        shard_distribution = {}
        for result in successful:
            shard_id = result.get("shard_id")
            if shard_id is not None:
                shard_distribution[shard_id] = shard_distribution.get(shard_id, 0) + 1
        
        load_stats = {
            "total_users": num_users,
            "successful": len(successful),
            "failed": len(failed),
            "success_rate": len(successful) / num_users * 100,
            "total_time": total_time,
            "requests_per_second": num_users / total_time,
            "avg_response_time": avg_response_time,
            "shard_distribution": shard_distribution
        }
        
        print(f"✅ Load test completed:")
        print(f"   📊 Success rate: {load_stats['success_rate']:.1f}%")
        print(f"   ⚡ Requests/sec: {load_stats['requests_per_second']:.1f}")
        print(f"   ⏱️  Avg response time: {avg_response_time*1000:.1f}ms")
        print(f"   🔄 Shard distribution: {shard_distribution}")
        
        if failed:
            print(f"❌ {len(failed)} failures:")
            for failure in failed[:5]:  # Show first 5 failures
                print(f"   - {failure.get('user_id')}: {failure.get('error', 'Unknown error')}")
        
        return load_stats

    def test_edge_cases(self) -> None:
        """Test edge cases and error conditions."""
        print("🔬 Testing Edge Cases...")
        
        # Test 1: Invalid user ID
        response = self.client.post(
            f"{self.base_url}/store",
            json={"userId": "invalid<script>", "data": {"test": "data"}}
        )
        assert response.status_code == 422, f"Expected validation error, got {response.status_code}"
        print("✅ Invalid user ID properly rejected")
        
        # Test 2: Large payload (should be rejected by our validation)
        large_data = {"large_field": "x" * (2 * 1024 * 1024)}  # 2MB
        response = self.client.post(
            f"{self.base_url}/store",
            json={"userId": "test_large", "data": large_data}
        )
        assert response.status_code == 422, f"Expected payload too large error, got {response.status_code}"
        print("✅ Large payload properly rejected")
        
        # Test 3: Missing required fields
        response = self.client.post(
            f"{self.base_url}/store",
            json={"data": {"test": "data"}}  # Missing userId
        )
        assert response.status_code == 422, f"Expected validation error, got {response.status_code}"
        print("✅ Missing fields properly rejected")
        
        # Test 4: Invalid content type
        response = self.client.post(
            f"{self.base_url}/store",
            data="invalid data",
            headers={"Content-Type": "text/plain"}
        )
        assert response.status_code == 415, f"Expected unsupported media type, got {response.status_code}"
        print("✅ Invalid content type properly rejected")

    def get_metrics(self) -> str:
        """Retrieve Prometheus metrics."""
        response = self.client.get(f"{self.base_url}/metrics")
        assert response.status_code == 200, f"Metrics failed: {response.text}"
        return response.text

    def get_system_stats(self) -> Dict[str, Any]:
        """Get system statistics."""
        response = self.client.get(f"{self.base_url}/stats")
        assert response.status_code == 200, f"Stats failed: {response.text}"
        return response.json()

    def test_shard_inspection(self) -> None:
        """Test shard inspection capabilities."""
        print("🔍 Testing Shard Inspection...")
        
        # Get system stats
        stats = self.get_system_stats()
        print(f"📈 System Overview:")
        print(f"   Total users: {stats['total_users']}")
        print(f"   Total requests: {stats['total_requests']}")
        print(f"   Number of shards: {stats['num_shards']}")
        print(f"   Distribution coefficient: {stats['distribution_coefficient']:.3f}")
        print(f"   Memory usage: {stats['memory_usage_bytes']/1024/1024:.1f}MB")
        
        # Inspect individual shards
        print(f"📊 Shard Details:")
        for shard in stats['shards']:
            print(f"   Shard {shard['shard_id']}: {shard['user_count']} users, "
                  f"{shard['memory_usage_bytes']/1024:.1f}KB")
            
            # Get shard contents for non-empty shards
            if shard['user_count'] > 0:
                response = self.client.get(f"{self.base_url}/shard/{shard['shard_id']}?limit=5")
                if response.status_code == 200:
                    shard_data = response.json()
                    print(f"      Sample users: {list(shard_data['users'].keys())[:3]}")

    def run_comprehensive_test(self) -> None:
        """Run the complete test suite."""
        print("🚀 Starting Comprehensive Sharded Service Test")
        print("=" * 60)
        
        # Check service health
        try:
            response = self.client.get(f"{self.base_url}/health")
            assert response.status_code == 200, f"Health check failed: {response.text}"
            health = response.json()
            print(f"✅ Service is healthy: {health['status']}")
            print(f"   Uptime: {health['uptime_seconds']:.1f}s")
            print()
        except Exception as e:
            print(f"❌ Service health check failed: {e}")
            return
        
        try:
            # Run tests
            self.test_basic_operations()
            print()
            
            load_stats = self.test_concurrent_load(100, 10)
            print()
            
            self.test_edge_cases()
            print()
            
            self.test_shard_inspection()
            print()
            
            # Show final metrics
            print("📊 Final Prometheus Metrics Sample:")
            metrics = self.get_metrics()
            # Show just a few key metrics
            for line in metrics.split('\n'):
                if any(metric in line for metric in ['sharded_service_requests_total', 
                                                   'sharded_service_shard_users', 
                                                   'sharded_service_memory_usage']):
                    print(f"   {line}")
            
            print()
            print("🎉 All tests completed successfully!")
            print("=" * 60)
            
        except Exception as e:
            print(f"❌ Test failed: {e}")
            raise


def main():
    """Main test runner."""
    import argparse
    
    parser = argparse.ArgumentParser(description="Sharded Service Tester")
    parser.add_argument("--url", default="http://localhost:8000", 
                       help="Base URL of the service")
    parser.add_argument("--users", type=int, default=100,
                       help="Number of users for load test")
    parser.add_argument("--threads", type=int, default=10,
                       help="Number of concurrent threads")
    
    args = parser.parse_args()
    
    with ShardedServiceTester(args.url) as tester:
        tester.run_comprehensive_test()


if __name__ == "__main__":
    main()