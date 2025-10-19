# 🚀 Deployment Guide - Sharded Data Service

This guide covers deploying the sharded data service using Docker and Kubernetes.

## 📋 Table of Contents
- [Docker Deployment](#-docker-deployment)
- [Kubernetes Deployment](#-kubernetes-deployment)
- [Testing & Verification](#-testing--verification)
- [Troubleshooting](#-troubleshooting)

---

## 🐳 Docker Deployment

### Prerequisites
- Docker installed and running
- Git repository cloned

### Quick Start

```bash
# 1. Build the Docker image
docker build -t sharded-service:latest .

# 2. Run the container
docker run -d \
  --name sharded-service \
  -p 8080:8080 \
  -e SHARDED_SERVICE_NUM_SHARDS=4 \
  -e SHARDED_SERVICE_RATE_LIMIT_PER_MINUTE=100 \
  sharded-service:latest

# 3. Verify it's running
docker ps
curl http://localhost:8080/health
```

### Docker Compose (Recommended)

```bash
# 1. Start the full stack (app + monitoring)
docker-compose up -d

# 2. Access services
# - API: http://localhost:8080
# - Swagger: http://localhost:8080/docs
# - Prometheus: http://localhost:9090
# - Grafana: http://localhost:3000

# 3. Stop services
docker-compose down
```

### Configuration Options

Set environment variables when running:

```bash
docker run -d \
  --name sharded-service \
  -p 8080:8080 \
  -e SHARDED_SERVICE_NUM_SHARDS=8 \
  -e SHARDED_SERVICE_RATE_LIMIT_PER_MINUTE=200 \
  -e SHARDED_SERVICE_MAX_PAYLOAD_SIZE_KB=2048 \
  -e SHARDED_SERVICE_DEBUG=false \
  sharded-service:latest
```

### Docker Commands Reference

```bash
# Build image
docker build -t sharded-service:latest .

# Run container
docker run -d --name sharded-service -p 8080:8080 sharded-service:latest

# View logs
docker logs sharded-service -f

# Stop container
docker stop sharded-service

# Remove container
docker rm sharded-service

# Shell into container
docker exec -it sharded-service /bin/bash
```

---

## ☸️ Kubernetes Deployment

### Prerequisites
- Kubernetes cluster (Minikube, Docker Desktop, or cloud)
- kubectl configured
- Docker image built

### Step-by-Step Deployment

#### 1. Verify Prerequisites
```bash
# Check cluster status
kubectl cluster-info
minikube status  # if using Minikube
```

#### 2. Build Image for Kubernetes
```bash
# For Minikube - build in Minikube's Docker
eval $(minikube docker-env)
docker build -t sharded-service:latest .

# For other clusters - push to registry
docker tag sharded-service:latest your-registry/sharded-service:latest
docker push your-registry/sharded-service:latest
```

#### 3. Deploy to Kubernetes
```bash
# Apply all manifests
kubectl apply -f k8s/

# Or step by step:
kubectl apply -f k8s/namespace.yaml
kubectl apply -f k8s/configmap.yaml
kubectl apply -f k8s/deployment.yaml
kubectl apply -f k8s/service.yaml
```

#### 4. Verify Deployment
```bash
# Check pods
kubectl get pods -n sharded-service

# Check services
kubectl get svc -n sharded-service

# Check deployment status
kubectl get deployment -n sharded-service
```

#### 5. Access the Application
```bash
# Option 1: Port forwarding (for testing)
kubectl port-forward -n sharded-service svc/sharded-service 8080:8080

# Option 2: Minikube service (external access)
minikube service sharded-service-lb -n sharded-service --url

# Option 3: NodePort (get the port)
kubectl get svc -n sharded-service sharded-service-lb
```

### Scaling Operations

```bash
# Scale up to 5 replicas
kubectl scale deployment sharded-service --replicas=5 -n sharded-service

# Enable auto-scaling (HPA)
kubectl apply -f k8s/hpa.yaml

# Check HPA status
kubectl get hpa -n sharded-service
```

### Kubernetes Commands Reference

```bash
# View resources
kubectl get all -n sharded-service

# Describe deployment
kubectl describe deployment sharded-service -n sharded-service

# View logs
kubectl logs -n sharded-service deployment/sharded-service --tail=50

# Follow logs
kubectl logs -n sharded-service -l app.kubernetes.io/name=sharded-data-service -f

# Delete deployment
kubectl delete -f k8s/

# Restart deployment
kubectl rollout restart deployment/sharded-service -n sharded-service
```

---

## 🧪 Testing & Verification

### Health Checks
```bash
# Basic health check
curl http://localhost:8080/health

# Readiness check
curl http://localhost:8080/ready

# System stats
curl http://localhost:8080/stats
```

### API Testing
```bash
# Store user data
curl -X POST http://localhost:8080/store \
  -H "Content-Type: application/json" \
  -d '{
    "userId": "test.user@example.com",
    "data": {
      "name": "Test User",
      "environment": "production"
    }
  }'

# Retrieve user data
curl http://localhost:8080/user/test.user@example.com

# Inspect shard contents
curl http://localhost:8080/shard/1?limit=10

# View metrics
curl http://localhost:8080/metrics
```

### Load Testing
```bash
# Run built-in load test
python test_data_ingestion.py --users 100 --threads 10

# Or use the management script
bash k8s-management.sh test
```

---

## 🔧 Troubleshooting

### Common Docker Issues

**Container won't start:**
```bash
# Check logs
docker logs sharded-service

# Check if port is in use
lsof -i :8080

# Run in foreground to see errors
docker run --rm -p 8080:8080 sharded-service:latest
```

**Permission errors:**
```bash
# Check if running as non-root user
docker exec sharded-service whoami

# Verify file permissions
docker exec sharded-service ls -la /app
```

### Common Kubernetes Issues

**Pods not starting:**
```bash
# Check pod status
kubectl describe pod -n sharded-service <pod-name>

# Check events
kubectl get events -n sharded-service --sort-by='.lastTimestamp'

# Check resource limits
kubectl top pods -n sharded-service
```

**Image pull errors:**
```bash
# For Minikube - ensure image is built in Minikube
eval $(minikube docker-env)
docker images | grep sharded-service

# Check image pull policy in deployment.yaml
# Should be: imagePullPolicy: IfNotPresent
```

**Service not accessible:**
```bash
# Check service endpoints
kubectl get endpoints -n sharded-service

# Test internal connectivity
kubectl run test-pod --rm -i --tty --image=busybox -- /bin/sh
# Inside pod: wget -qO- http://sharded-service.sharded-service:8080/health
```

### Performance Issues

**High memory usage:**
```bash
# Check resource usage
kubectl top pods -n sharded-service

# Adjust resource limits in deployment.yaml
resources:
  limits:
    memory: "1Gi"
    cpu: "1000m"
```

**Slow response times:**
```bash
# Check if pods are ready
kubectl get pods -n sharded-service

# Scale up if needed
kubectl scale deployment sharded-service --replicas=5 -n sharded-service

# Check shard distribution
curl http://localhost:8080/stats | jq '.shards'
```

### Useful Debug Commands

```bash
# Get shell in running container
kubectl exec -it -n sharded-service <pod-name> -- /bin/bash

# Port forward for debugging
kubectl port-forward -n sharded-service <pod-name> 8080:8080

# Copy files from pod
kubectl cp sharded-service/<pod-name>:/app/logs/app.log ./debug.log

# View resource usage
kubectl top pods -n sharded-service
kubectl top nodes
```

---

## 📊 Monitoring & Observability

### Prometheus Metrics
```bash
# Access Prometheus (if deployed)
kubectl port-forward -n monitoring svc/prometheus 9090:9090

# Key metrics to monitor:
# - http_requests_total
# - shard_user_count
# - memory_usage_bytes
# - http_request_duration_seconds
```

### Grafana Dashboards
```bash
# Access Grafana (if deployed)
kubectl port-forward -n monitoring svc/grafana 3000:3000

# Default credentials: admin/admin
# Import dashboard from monitoring/grafana/dashboards/
```

### Log Aggregation
```bash
# View aggregated logs
kubectl logs -n sharded-service -l app.kubernetes.io/name=sharded-data-service

# Stream logs from all pods
kubectl logs -n sharded-service -l app.kubernetes.io/name=sharded-data-service -f --tail=100
```

---

## 🎯 Quick Reference

### Environment Variables
| Variable | Default | Description |
|----------|---------|-------------|
| `SHARDED_SERVICE_NUM_SHARDS` | `4` | Number of data shards |
| `SHARDED_SERVICE_RATE_LIMIT_PER_MINUTE` | `100` | Rate limit per IP |
| `SHARDED_SERVICE_MAX_PAYLOAD_SIZE_KB` | `1024` | Max request size |
| `SHARDED_SERVICE_DEBUG` | `false` | Enable debug mode |

### Key Endpoints
| Endpoint | Method | Purpose |
|----------|--------|---------|
| `/health` | GET | Health check |
| `/ready` | GET | Readiness probe |
| `/store` | POST | Store user data |
| `/user/{userId}` | GET | Retrieve user |
| `/stats` | GET | System statistics |
| `/metrics` | GET | Prometheus metrics |
| `/docs` | GET | Swagger UI |

### Resource Requirements
| Component | CPU | Memory | Storage |
|-----------|-----|--------|---------|
| Single Pod | 250m | 256Mi | Ephemeral |
| Recommended | 500m | 512Mi | - |
| Minimum Cluster | 1 CPU | 2Gi | 10Gi |

---

*For more detailed information, see the [Complete Architecture Documentation](COMPLETE_ARCHITECTURE.md) and [API Documentation](docs/API_DOCUMENTATION.md).*