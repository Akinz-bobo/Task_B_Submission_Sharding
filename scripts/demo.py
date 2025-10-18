#!/usr/bin/env python3
"""
Demo script for the Sharded Data Service.

This script demonstrates all functionality of the service including:
- Data storage and retrieval
- Shard distribution
- Metrics collection
- Health checks
"""

import json
import time
import requests
import sys
from typing import Dict, Any

# Service configuration
BASE_URL = "http://localhost:8080"
DEMO_USERS = [
    ("alice123", {"name": "Alice Johnson", "email": "alice@example.com", "plan": "premium", "age": 28}),
    ("bob456", {"name": "Bob Smith", "email": "bob@example.com", "plan": "basic", "age": 35}),
    ("charlie789", {"name": "Charlie Brown", "email": "charlie@example.com", "plan": "premium", "age": 42}),
    ("diana101", {"name": "Diana Prince", "email": "diana@example.com", "plan": "enterprise", "age": 31}),
    ("eve202", {"name": "Eve Wilson", "email": "eve@example.com", "plan": "basic", "age": 29}),
    ("frank303", {"name": "Frank Miller", "email": "frank@example.com", "plan": "premium", "age": 38}),
    ("grace404", {"name": "Grace Hopper", "email": "grace@example.com", "plan": "enterprise", "age": 45}),
    ("henry505", {"name": "Henry Ford", "email": "henry@example.com", "plan": "basic", "age": 33}),
]


def check_service_health() -> bool:
    """Check if the service is running and healthy."""
    try:
        response = requests.get(f"{BASE_URL}/health", timeout=5)
        return response.status_code == 200
    except Exception:
        return False


def print_section(title: str) -> None:
    """Print a formatted section header."""
    print(f"\n{'=' * 60}")
    print(f" {title}")
    print('=' * 60)


def print_step(step: str, status: str = "") -> None:
    """Print a formatted step."""
    status_indicator = "✅" if status == "success" else "❌" if status == "error" else "🔄"
    print(f"{status_indicator} {step}")


def demonstrate_service_info() -> None:
    """Demonstrate service information endpoint."""
    print_section("SERVICE INFORMATION")
    
    try:
        response = requests.get(f"{BASE_URL}/")
        if response.status_code == 200:
            data = response.json()
            print_step("Service Information Retrieved", "success")
            print(f"   Service: {data['service']}")
            print(f"   Version: {data['version']}")
            print(f"   Status: {data['status']}")
            print(f"   Shards: {data['num_shards']}")
            print(f"   Endpoints: {', '.join(data['endpoints'].values())}")
        else:
            print_step(f"Failed to get service info: {response.status_code}", "error")
    except Exception as e:
        print_step(f"Error getting service info: {e}", "error")


def demonstrate_data_storage() -> None:
    """Demonstrate storing user data."""
    print_section("DATA STORAGE DEMONSTRATION")
    
    shard_distribution = {}
    
    for user_id, user_data in DEMO_USERS:
        try:
            response = requests.post(
                f"{BASE_URL}/store",
                json={"userId": user_id, "data": user_data},
                timeout=10
            )
            
            if response.status_code == 200:
                result = response.json()
                shard_id = result["shard_id"]
                is_update = result["is_update"]
                
                status = "UPDATED" if is_update else "STORED"
                print_step(f"{status}: {user_id} -> Shard {shard_id}", "success")
                
                # Track shard distribution
                if shard_id not in shard_distribution:
                    shard_distribution[shard_id] = 0
                shard_distribution[shard_id] += 1
                
            else:
                print_step(f"Failed to store {user_id}: {response.status_code}", "error")
                
        except Exception as e:
            print_step(f"Error storing {user_id}: {e}", "error")
    
    # Display distribution
    print(f"\n📊 Shard Distribution:")
    for shard_id in sorted(shard_distribution.keys()):
        count = shard_distribution[shard_id]
        print(f"   Shard {shard_id}: {count} users")


def demonstrate_data_retrieval() -> None:
    """Demonstrate retrieving user data."""
    print_section("DATA RETRIEVAL DEMONSTRATION")
    
    # Test successful lookups
    test_users = ["alice123", "bob456", "charlie789"]
    for user_id in test_users:
        try:
            response = requests.get(f"{BASE_URL}/user/{user_id}", timeout=5)
            
            if response.status_code == 200:
                result = response.json()
                if result["found"]:
                    print_step(f"Found {user_id} in Shard {result['shard_id']}", "success")
                    print(f"   Data: {result['data']['name']} ({result['data']['plan']})")
                else:
                    print_step(f"User {user_id} not found", "error")
            else:
                print_step(f"Failed to lookup {user_id}: {response.status_code}", "error")
                
        except Exception as e:
            print_step(f"Error looking up {user_id}: {e}", "error")
    
    # Test non-existent user
    try:
        response = requests.get(f"{BASE_URL}/user/nonexistent", timeout=5)
        if response.status_code == 200:
            result = response.json()
            if not result["found"]:
                print_step(f"Correctly handled non-existent user (Shard {result['shard_id']})", "success")
        else:
            print_step(f"Unexpected response for non-existent user: {response.status_code}", "error")
    except Exception as e:
        print_step(f"Error testing non-existent user: {e}", "error")


def demonstrate_shard_inspection() -> None:
    """Demonstrate shard content inspection."""
    print_section("SHARD INSPECTION DEMONSTRATION")
    
    try:
        # Get system stats first
        response = requests.get(f"{BASE_URL}/stats", timeout=5)
        if response.status_code == 200:
            stats = response.json()
            print_step("System Statistics Retrieved", "success")
            print(f"   Total Users: {stats['total_users']}")
            print(f"   Total Requests: {stats['total_requests']}")
            print(f"   Distribution Quality: {stats['distribution_coefficient']:.3f}")
            print(f"   Uptime: {stats['uptime_seconds']:.1f} seconds")
            
            # Inspect each shard
            print(f"\n🔍 Shard Details:")
            for shard in stats['shards']:
                shard_id = shard['shard_id']
                user_count = shard['user_count']
                
                if user_count > 0:
                    # Get shard contents
                    try:
                        shard_response = requests.get(f"{BASE_URL}/shard/{shard_id}?limit=5", timeout=5)
                        if shard_response.status_code == 200:
                            shard_data = shard_response.json()
                            users = list(shard_data['users'].keys())
                            truncated = shard_data['truncated']
                            
                            users_display = users[:3]  # Show first 3
                            if len(users) > 3:
                                users_display.append("...")
                            
                            print(f"   Shard {shard_id}: {user_count} users {users_display}")
                            if truncated:
                                print(f"      (showing first {len(shard_data['users'])} of {user_count})")
                        else:
                            print(f"   Shard {shard_id}: {user_count} users (inspection failed)")
                    except Exception as e:
                        print(f"   Shard {shard_id}: {user_count} users (error: {e})")
                else:
                    print(f"   Shard {shard_id}: empty")
                    
        else:
            print_step(f"Failed to get system stats: {response.status_code}", "error")
            
    except Exception as e:
        print_step(f"Error getting system stats: {e}", "error")


def demonstrate_metrics() -> None:
    """Demonstrate Prometheus metrics."""
    print_section("PROMETHEUS METRICS DEMONSTRATION")
    
    try:
        response = requests.get(f"{BASE_URL}/metrics", timeout=5)
        
        if response.status_code == 200:
            metrics_text = response.text
            
            print_step("Metrics Retrieved Successfully", "success")
            
            # Parse and display key metrics
            metrics_lines = metrics_text.split('\n')
            key_metrics = []
            
            for line in metrics_lines:
                if line.startswith('#') or not line.strip():
                    continue
                    
                # Look for specific metrics
                if any(metric in line for metric in [
                    'http_requests_total',
                    'shard_user_count',
                    'system_uptime_seconds',
                    'memory_usage_bytes'
                ]):
                    key_metrics.append(line)
            
            print(f"\n📈 Key Metrics Sample:")
            for metric in key_metrics[:10]:  # Show first 10
                print(f"   {metric}")
            
            if len(key_metrics) > 10:
                print(f"   ... and {len(key_metrics) - 10} more metrics")
                
        else:
            print_step(f"Failed to get metrics: {response.status_code}", "error")
            
    except Exception as e:
        print_step(f"Error getting metrics: {e}", "error")


def demonstrate_health_checks() -> None:
    """Demonstrate health check endpoints."""
    print_section("HEALTH CHECKS DEMONSTRATION")
    
    endpoints = [
        ("/health", "Comprehensive Health Check"),
        ("/ready", "Readiness Probe"),
        ("/liveness", "Liveness Probe")
    ]
    
    for endpoint, description in endpoints:
        try:
            response = requests.get(f"{BASE_URL}{endpoint}", timeout=5)
            
            if response.status_code == 200:
                print_step(f"{description}: HEALTHY", "success")
                
                if endpoint == "/health":
                    data = response.json()
                    print(f"   Status: {data['status']}")
                    print(f"   Version: {data['version']}")
                    print(f"   Uptime: {data['uptime_seconds']:.1f}s")
                    
                    checks = data.get('checks', {})
                    for check, status in checks.items():
                        status_icon = "✅" if status else "❌"
                        print(f"   {status_icon} {check}: {'PASS' if status else 'FAIL'}")
                        
            else:
                print_step(f"{description}: UNHEALTHY ({response.status_code})", "error")
                
        except Exception as e:
            print_step(f"{description}: ERROR ({e})", "error")


def demonstrate_performance() -> None:
    """Demonstrate performance with multiple requests."""
    print_section("PERFORMANCE DEMONSTRATION")
    
    print_step("Testing concurrent requests...", "")
    
    # Test multiple rapid requests
    start_time = time.time()
    successful_requests = 0
    failed_requests = 0
    
    for i in range(20):
        try:
            response = requests.post(
                f"{BASE_URL}/store",
                json={
                    "userId": f"perf_user_{i}",
                    "data": {"test": True, "index": i, "timestamp": time.time()}
                },
                timeout=2
            )
            
            if response.status_code == 200:
                successful_requests += 1
            else:
                failed_requests += 1
                
        except Exception:
            failed_requests += 1
    
    end_time = time.time()
    duration = end_time - start_time
    total_requests = successful_requests + failed_requests
    
    print_step(f"Performance Test Complete", "success" if failed_requests == 0 else "")
    print(f"   Total Requests: {total_requests}")
    print(f"   Successful: {successful_requests}")
    print(f"   Failed: {failed_requests}")
    print(f"   Duration: {duration:.2f} seconds")
    print(f"   Requests/second: {total_requests/duration:.2f}")


def main() -> None:
    """Run the complete demonstration."""
    print("🚀 SHARDED DATA SERVICE DEMONSTRATION")
    print("=" * 60)
    
    # Check if service is running
    if not check_service_health():
        print("❌ Service is not running or not healthy!")
        print("   Please start the service with: python -m sharded_service.main")
        print("   Or: uvicorn sharded_service.main:app --host 0.0.0.0 --port 8080")
        sys.exit(1)
    
    print("✅ Service is running and healthy!")
    
    try:
        demonstrate_service_info()
        demonstrate_data_storage()
        demonstrate_data_retrieval()
        demonstrate_shard_inspection()
        demonstrate_metrics()
        demonstrate_health_checks()
        demonstrate_performance()
        
        print_section("DEMONSTRATION COMPLETE")
        print("✅ All demonstrations completed successfully!")
        print("\n🔗 Useful Endpoints:")
        print(f"   Service Info: {BASE_URL}/")
        print(f"   API Documentation: {BASE_URL}/docs")
        print(f"   Health Check: {BASE_URL}/health")
        print(f"   Metrics: {BASE_URL}/metrics")
        print(f"   System Stats: {BASE_URL}/stats")
        
    except KeyboardInterrupt:
        print("\n\n⏹️  Demonstration interrupted by user")
    except Exception as e:
        print(f"\n\n❌ Demonstration failed: {e}")
        sys.exit(1)


if __name__ == "__main__":
    main()