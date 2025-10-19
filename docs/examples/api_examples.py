#!/usr/bin/env python3
"""
🚀 Sharded Data Service - Comprehensive API Examples

This script demonstrates all API endpoints with real-world examples,
error handling, and best practices for integration.

Usage:
    python api_examples.py --base-url http://localhost:8080
    python api_examples.py --base-url https://api.example.com --verbose
"""

import argparse
import json
import time
from typing import Any, Dict, List, Optional
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry


class ShardedDataServiceClient:
    """
    Production-ready client for the Sharded Data Service API.
    
    Features:
    - Automatic retries with exponential backoff
    - Request timeout handling
    - Comprehensive error handling
    - Request/response logging
    - Rate limit handling
    """
    
    def __init__(self, base_url: str, timeout: int = 30, verbose: bool = False):
        self.base_url = base_url.rstrip('/')
        self.timeout = timeout
        self.verbose = verbose
        
        # Configure session with retries
        self.session = requests.Session()
        retry_strategy = Retry(
            total=3,
            backoff_factor=1,
            status_forcelist=[429, 500, 502, 503, 504],
        )
        adapter = HTTPAdapter(max_retries=retry_strategy)
        self.session.mount("http://", adapter)
        self.session.mount("https://", adapter)
        
        # Set default headers
        self.session.headers.update({
            'Content-Type': 'application/json',
            'User-Agent': 'ShardedDataServiceClient/1.0.0',
            'Accept': 'application/json'
        })
    
    def _log_request(self, method: str, url: str, **kwargs):
        """Log request details if verbose mode is enabled."""
        if self.verbose:
            print(f"🔄 {method.upper()} {url}")
            if 'json' in kwargs:
                print(f"📤 Request: {json.dumps(kwargs['json'], indent=2)}")
    
    def _log_response(self, response: requests.Response):
        """Log response details if verbose mode is enabled."""
        if self.verbose:
            print(f"📥 Response: {response.status_code} {response.reason}")
            print(f"⏱️  Process Time: {response.headers.get('X-Process-Time', 'N/A')}s")
            print(f"🆔 Request ID: {response.headers.get('X-Request-ID', 'N/A')}")
            if response.headers.get('content-type', '').startswith('application/json'):
                try:
                    print(f"📄 Body: {json.dumps(response.json(), indent=2)}")
                except:
                    print(f"📄 Body: {response.text}")
            print("-" * 50)
    
    def _handle_response(self, response: requests.Response) -> Dict[str, Any]:
        """Handle API response with proper error handling."""
        self._log_response(response)
        
        if response.status_code == 429:
            retry_after = response.headers.get('Retry-After', '60')
            raise Exception(f"Rate limit exceeded. Retry after {retry_after} seconds.")
        
        if not response.ok:
            try:
                error_data = response.json()
                error_msg = error_data.get('message', 'Unknown error')
                raise Exception(f"API Error ({response.status_code}): {error_msg}")
            except json.JSONDecodeError:
                raise Exception(f"HTTP Error ({response.status_code}): {response.text}")
        
        return response.json()
    
    def store_user(self, user_id: str, data: Dict[str, Any]) -> Dict[str, Any]:
        """Store user data in the service."""
        url = f"{self.base_url}/store"
        payload = {"userId": user_id, "data": data}
        
        self._log_request("POST", url, json=payload)
        response = self.session.post(url, json=payload, timeout=self.timeout)
        return self._handle_response(response)
    
    def get_user(self, user_id: str) -> Optional[Dict[str, Any]]:
        """Retrieve user data by ID."""
        url = f"{self.base_url}/user/{user_id}"
        
        self._log_request("GET", url)
        response = self.session.get(url, timeout=self.timeout)
        result = self._handle_response(response)
        
        return result if result.get('found') else None
    
    def get_shard_contents(self, shard_id: int, limit: int = 100) -> Dict[str, Any]:
        """Get contents of a specific shard."""
        url = f"{self.base_url}/shard/{shard_id}"
        params = {"limit": limit}
        
        self._log_request("GET", url)
        response = self.session.get(url, params=params, timeout=self.timeout)
        return self._handle_response(response)
    
    def get_stats(self) -> Dict[str, Any]:
        """Get system statistics."""
        url = f"{self.base_url}/stats"
        
        self._log_request("GET", url)
        response = self.session.get(url, timeout=self.timeout)
        return self._handle_response(response)
    
    def get_health(self) -> Dict[str, Any]:
        """Get service health status."""
        url = f"{self.base_url}/health"
        
        self._log_request("GET", url)
        response = self.session.get(url, timeout=self.timeout)
        return self._handle_response(response)
    
    def get_metrics(self) -> str:
        """Get Prometheus metrics."""
        url = f"{self.base_url}/metrics"
        
        self._log_request("GET", url)
        response = self.session.get(url, timeout=self.timeout)
        
        if not response.ok:
            raise Exception(f"Failed to get metrics: {response.status_code}")
        
        return response.text


def demonstrate_basic_operations(client: ShardedDataServiceClient):
    """Demonstrate basic CRUD operations."""
    print("🔧 === Basic Operations Demo ===")
    
    # 1. Store simple user data
    print("\n1️⃣ Storing simple user data...")
    simple_user = {
        "name": "John Doe",
        "email": "john.doe@example.com",
        "age": 30
    }
    
    result = client.store_user("john.doe", simple_user)
    print(f"✅ Stored user in shard {result['shard_id']}")
    
    # 2. Retrieve user data
    print("\n2️⃣ Retrieving user data...")
    user_data = client.get_user("john.doe")
    if user_data:
        print(f"✅ Retrieved user: {user_data['data']['name']}")
    else:
        print("❌ User not found")
    
    # 3. Update user data
    print("\n3️⃣ Updating user data...")
    updated_user = {
        **simple_user,
        "age": 31,
        "department": "Engineering",
        "last_updated": time.strftime("%Y-%m-%d %H:%M:%S")
    }
    
    result = client.store_user("john.doe", updated_user)
    print(f"✅ Updated user (is_update: {result['is_update']})")


def demonstrate_complex_data(client: ShardedDataServiceClient):
    """Demonstrate storing complex, nested data structures."""
    print("\n🏗️ === Complex Data Demo ===")
    
    # Store user with complex nested data
    complex_user = {
        "personal": {
            "firstName": "Alice",
            "lastName": "Johnson",
            "email": "alice.johnson@company.com",
            "phone": "+1-555-0123",
            "address": {
                "street": "123 Main St",
                "city": "San Francisco",
                "state": "CA",
                "zipCode": "94105",
                "country": "USA"
            }
        },
        "professional": {
            "employeeId": "EMP-12345",
            "department": "Engineering",
            "title": "Senior Software Engineer",
            "manager": "bob.smith@company.com",
            "startDate": "2022-01-15",
            "salary": {
                "amount": 150000,
                "currency": "USD",
                "frequency": "annual"
            },
            "skills": ["Python", "JavaScript", "Docker", "Kubernetes"],
            "projects": [
                {
                    "name": "Sharded Data Service",
                    "role": "Lead Developer",
                    "status": "active"
                },
                {
                    "name": "API Gateway",
                    "role": "Contributor",
                    "status": "completed"
                }
            ]
        },
        "preferences": {
            "theme": "dark",
            "language": "en-US",
            "timezone": "America/Los_Angeles",
            "notifications": {
                "email": True,
                "push": False,
                "sms": True,
                "frequency": "daily"
            },
            "privacy": {
                "profileVisible": False,
                "shareData": False
            }
        },
        "metadata": {
            "source": "hr_system",
            "version": "2.1.0",
            "createdAt": time.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "tags": ["employee", "engineering", "senior", "full-time"],
            "customFields": {
                "badgeNumber": "B-4567",
                "parkingSpot": "A-23",
                "emergencyContact": {
                    "name": "Bob Johnson",
                    "relationship": "spouse",
                    "phone": "+1-555-0124"
                }
            }
        }
    }
    
    print("📦 Storing complex user data...")
    result = client.store_user("alice.johnson@company.com", complex_user)
    print(f"✅ Stored complex user in shard {result['shard_id']}")
    
    # Retrieve and verify
    retrieved = client.get_user("alice.johnson@company.com")
    if retrieved:
        user_data = retrieved['data']
        print(f"✅ Retrieved: {user_data['personal']['firstName']} {user_data['personal']['lastName']}")
        print(f"📧 Email: {user_data['personal']['email']}")
        print(f"🏢 Department: {user_data['professional']['department']}")
        print(f"💼 Title: {user_data['professional']['title']}")
        print(f"🛠️ Skills: {', '.join(user_data['professional']['skills'])}")


def demonstrate_email_userids(client: ShardedDataServiceClient):
    """Demonstrate using email addresses as user IDs."""
    print("\n📧 === Email UserID Demo ===")
    
    email_users = [
        ("john.doe@company.com", {"name": "John Doe", "dept": "Engineering"}),
        ("jane.smith@company.com", {"name": "Jane Smith", "dept": "Marketing"}),
        ("bob.wilson@company.com", {"name": "Bob Wilson", "dept": "Sales"}),
        ("alice.brown@company.com", {"name": "Alice Brown", "dept": "HR"}),
    ]
    
    # Store users with email IDs
    for email, data in email_users:
        print(f"📤 Storing user: {email}")
        result = client.store_user(email, data)
        print(f"   ✅ Stored in shard {result['shard_id']}")
    
    # Retrieve all users
    print("\n📥 Retrieving all users...")
    for email, _ in email_users:
        user_data = client.get_user(email)
        if user_data:
            data = user_data['data']
            print(f"   ✅ {email}: {data['name']} ({data['dept']})")


def demonstrate_shard_inspection(client: ShardedDataServiceClient):
    """Demonstrate shard inspection and data distribution."""
    print("\n🔍 === Shard Inspection Demo ===")
    
    # Get system stats first
    stats = client.get_stats()
    print(f"📊 System has {stats['num_shards']} shards with {stats['total_users']} total users")
    print(f"📈 Distribution coefficient: {stats['distribution_coefficient']:.3f}")
    
    # Inspect each shard
    for shard_info in stats['shards']:
        shard_id = shard_info['shard_id']
        user_count = shard_info['user_count']
        
        if user_count > 0:
            print(f"\n🗂️ Shard {shard_id} ({user_count} users):")
            shard_contents = client.get_shard_contents(shard_id, limit=5)
            
            for user_id, user_data in list(shard_contents['users'].items())[:3]:
                name = user_data.get('name', user_data.get('personal', {}).get('firstName', 'Unknown'))
                print(f"   👤 {user_id}: {name}")
            
            if shard_contents['truncated']:
                print(f"   ... and {user_count - len(shard_contents['users'])} more users")


def demonstrate_error_handling(client: ShardedDataServiceClient):
    """Demonstrate error handling scenarios."""
    print("\n🚨 === Error Handling Demo ===")
    
    # 1. Invalid user ID
    print("1️⃣ Testing invalid user ID...")
    try:
        client.store_user("invalid@user@id", {"name": "Invalid"})
    except Exception as e:
        print(f"   ✅ Caught expected error: {e}")
    
    # 2. Non-existent user lookup
    print("\n2️⃣ Testing non-existent user lookup...")
    result = client.get_user("nonexistent@example.com")
    if result is None:
        print("   ✅ Correctly returned None for non-existent user")
    
    # 3. Invalid shard ID
    print("\n3️⃣ Testing invalid shard ID...")
    try:
        client.get_shard_contents(999)
    except Exception as e:
        print(f"   ✅ Caught expected error: {e}")
    
    # 4. Large payload (if size limits are enforced)
    print("\n4️⃣ Testing large payload...")
    try:
        large_data = {"data": "x" * 1024 * 1024 * 2}  # 2MB of data
        client.store_user("large.user", large_data)
        print("   ⚠️ Large payload was accepted (no size limit enforced)")
    except Exception as e:
        print(f"   ✅ Caught expected error: {e}")


def demonstrate_monitoring(client: ShardedDataServiceClient):
    """Demonstrate monitoring and health check endpoints."""
    print("\n📊 === Monitoring Demo ===")
    
    # 1. Health check
    print("1️⃣ Checking service health...")
    health = client.get_health()
    print(f"   🏥 Status: {health['status']}")
    print(f"   ⏱️ Uptime: {health['uptime_seconds']:.1f} seconds")
    print(f"   ✅ All checks passed: {all(health['checks'].values())}")
    
    # 2. System statistics
    print("\n2️⃣ Getting system statistics...")
    stats = client.get_stats()
    print(f"   👥 Total users: {stats['total_users']}")
    print(f"   📈 Total requests: {stats['total_requests']}")
    print(f"   💾 Memory usage: {stats['memory_usage_bytes'] / 1024 / 1024:.1f} MB")
    print(f"   ⚖️ Distribution quality: {stats['distribution_coefficient']:.3f}")
    
    # 3. Prometheus metrics (sample)
    print("\n3️⃣ Getting Prometheus metrics (sample)...")
    metrics = client.get_metrics()
    metric_lines = [line for line in metrics.split('\n') if line and not line.startswith('#')][:10]
    for line in metric_lines:
        print(f"   📊 {line}")
    print(f"   ... and {len(metrics.split()) - 10} more metrics")


def run_comprehensive_demo(base_url: str, verbose: bool = False):
    """Run comprehensive API demonstration."""
    print(f"🚀 Sharded Data Service API Demo")
    print(f"🌐 Base URL: {base_url}")
    print("=" * 60)
    
    client = ShardedDataServiceClient(base_url, verbose=verbose)
    
    try:
        # Test service availability
        health = client.get_health()
        print(f"✅ Service is {health['status']} (v{health['version']})")
        
        # Run demonstrations
        demonstrate_basic_operations(client)
        demonstrate_complex_data(client)
        demonstrate_email_userids(client)
        demonstrate_shard_inspection(client)
        demonstrate_error_handling(client)
        demonstrate_monitoring(client)
        
        print("\n🎉 === Demo Complete ===")
        print("✅ All API endpoints demonstrated successfully!")
        
    except Exception as e:
        print(f"❌ Demo failed: {e}")
        return 1
    
    return 0


def main():
    """Main entry point."""
    parser = argparse.ArgumentParser(
        description="Comprehensive API examples for Sharded Data Service"
    )
    parser.add_argument(
        "--base-url",
        default="http://localhost:8080",
        help="Base URL of the service (default: http://localhost:8080)"
    )
    parser.add_argument(
        "--verbose", "-v",
        action="store_true",
        help="Enable verbose logging of requests/responses"
    )
    
    args = parser.parse_args()
    
    return run_comprehensive_demo(args.base_url, args.verbose)


if __name__ == "__main__":
    exit(main())