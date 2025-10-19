#!/bin/bash
set -e

# Comprehensive Testing Script for Sharded Data Service
# This script provides multiple testing scenarios and deployment options

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

# Configuration
SERVICE_PORT=${SERVICE_PORT:-8000}
SERVICE_HOST=${SERVICE_HOST:-localhost}
BASE_URL="http://${SERVICE_HOST}:${SERVICE_PORT}"

echo -e "${BLUE}🚀 Sharded Data Service - Comprehensive Testing Suite${NC}"
echo "=================================================="

# Function to check if service is running
check_service() {
    echo -e "${YELLOW}📡 Checking service health...${NC}"
    for i in {1..30}; do
        if curl -s "${BASE_URL}/health" > /dev/null 2>&1; then
            echo -e "${GREEN}✅ Service is healthy and responding${NC}"
            return 0
        fi
        echo "Waiting for service... (attempt $i/30)"
        sleep 2
    done
    echo -e "${RED}❌ Service is not responding after 60 seconds${NC}"
    return 1
}

# Function to run local tests
run_local_tests() {
    echo -e "${BLUE}🧪 Running Local Tests${NC}"
    echo "========================"
    
    # Kill any existing processes on the port
    echo -e "${YELLOW}🧹 Cleaning up existing processes...${NC}"
    pkill -f "kubectl port-forward" 2>/dev/null || true
    pkill -f "sharded_service.main" 2>/dev/null || true
    sleep 2
    
    # Start service if not running
    if ! curl -s "${BASE_URL}/health" > /dev/null 2>&1; then
        echo -e "${YELLOW}🔧 Starting local service...${NC}"
        source venv/bin/activate
        export SHARDED_SERVICE_PORT=${SERVICE_PORT}
        export SHARDED_SERVICE_HOST=0.0.0.0
        python -m sharded_service.main &
        SERVICE_PID=$!
        
        # Wait for service to start
        check_service || {
            echo -e "${RED}❌ Failed to start local service${NC}"
            kill $SERVICE_PID 2>/dev/null || true
            exit 1
        }
        
        # Cleanup function
        cleanup() {
            echo -e "${YELLOW}🧹 Cleaning up...${NC}"
            kill $SERVICE_PID 2>/dev/null || true
            wait $SERVICE_PID 2>/dev/null || true
        }
        trap cleanup EXIT
    fi
    
    # Install test dependencies
    source venv/bin/activate
    pip install httpx > /dev/null 2>&1
    
    # Run comprehensive tests
    echo -e "${YELLOW}🔬 Running comprehensive test suite...${NC}"
    python test_data_ingestion.py --url "${BASE_URL}" --users 100 --threads 10
}

# Function to run Docker tests
run_docker_tests() {
    echo -e "${BLUE}🐳 Running Docker Tests${NC}"
    echo "========================"
    
    # Build and start services
    echo -e "${YELLOW}🔨 Building and starting Docker services...${NC}"
    docker-compose down -v 2>/dev/null || true
    docker-compose build
    docker-compose up -d
    
    # Wait for services
    echo -e "${YELLOW}⏳ Waiting for services to be ready...${NC}"
    sleep 30
    
    # Check service health
    for i in {1..20}; do
        if docker-compose exec -T sharded-service curl -s http://localhost:8080/health > /dev/null 2>&1; then
            echo -e "${GREEN}✅ Docker service is healthy${NC}"
            break
        fi
        echo "Waiting for Docker service... (attempt $i/20)"
        sleep 3
    done
    
    # Run tests against Docker service from host
    echo -e "${YELLOW}🔬 Running tests against Docker service...${NC}"
    python test_data_ingestion.py --url "http://localhost:8000" --users 100 --threads 10
    
    # Show metrics
    echo -e "${YELLOW}📊 Collecting metrics...${NC}"
    echo "Prometheus metrics available at: http://localhost:9090"
    echo "Grafana dashboard available at: http://localhost:3000 (admin/admin123)"
    
    # Show service logs
    echo -e "${YELLOW}📜 Recent service logs:${NC}"
    docker-compose logs --tail=20 sharded-service
    
    # Cleanup
    read -p "Press Enter to stop Docker services and cleanup..."
    docker-compose down -v
}

# Function to run Kubernetes tests
run_k8s_tests() {
    echo -e "${BLUE}☸️  Running Kubernetes Tests${NC}"
    echo "============================="
    
    # Check if kubectl is available
    if ! command -v kubectl &> /dev/null; then
        echo -e "${RED}❌ kubectl is not installed or not in PATH${NC}"
        echo "Please install kubectl to run Kubernetes tests"
        return 1
    fi
    
    # Check if cluster is accessible
    if ! kubectl cluster-info &> /dev/null; then
        echo -e "${RED}❌ Cannot connect to Kubernetes cluster${NC}"
        echo "Please ensure you have access to a Kubernetes cluster"
        return 1
    fi
    
    echo -e "${YELLOW}🏗️  Building and pushing Docker image...${NC}"
    docker build -t sharded-data-service:1.0.0 .
    
    # If using a remote registry, tag and push
    # docker tag sharded-data-service:1.0.0 your-registry/sharded-data-service:1.0.0
    # docker push your-registry/sharded-data-service:1.0.0
    
    echo -e "${YELLOW}🚀 Deploying to Kubernetes...${NC}"
    # Deploy core service (ServiceMonitor optional - use Docker monitoring instead)
    kubectl apply -f k8s/namespace.yaml
    kubectl apply -f k8s/configmap.yaml
    kubectl apply -f k8s/deployment.yaml
    kubectl apply -f k8s/service.yaml
    kubectl apply -f k8s/hpa.yaml
    kubectl apply -f k8s/networkpolicy.yaml
    
    echo -e "${YELLOW}💡 For monitoring, use: ./run_tests.sh docker${NC}"
    
    echo -e "${YELLOW}⏳ Waiting for deployment to be ready...${NC}"
    kubectl wait --for=condition=available --timeout=300s deployment/sharded-service -n sharded-service
    
    # Get service endpoint
    SERVICE_URL=$(kubectl get service sharded-service -n sharded-service -o jsonpath='{.status.loadBalancer.ingress[0].ip}' 2>/dev/null || echo "localhost")
    SERVICE_PORT=$(kubectl get service sharded-service -n sharded-service -o jsonpath='{.spec.ports[0].nodePort}' 2>/dev/null || echo "30080")
    
    echo -e "${GREEN}✅ Service deployed successfully${NC}"
    echo "Service URL: http://${SERVICE_URL}:${SERVICE_PORT}"
    
    # Run tests
    echo -e "${YELLOW}🔬 Running tests against Kubernetes service...${NC}"
    
    # Port forward for testing
    kubectl port-forward -n sharded-service service/sharded-service 8080:8080 &
    PORTFORWARD_PID=$!
    
    sleep 5
    
    # Run tests
    python test_data_ingestion.py --url "http://localhost:8080" --users 50 --threads 5
    
    # Show pod status
    echo -e "${YELLOW}📊 Pod status:${NC}"
    kubectl get pods -n sharded-service -l app.kubernetes.io/name=sharded-data-service
    
    # Show logs
    echo -e "${YELLOW}📜 Recent logs:${NC}"
    kubectl logs -n sharded-service -l app.kubernetes.io/name=sharded-data-service --tail=20
    
    # Cleanup
    kill $PORTFORWARD_PID 2>/dev/null || true
    read -p "Press Enter to cleanup Kubernetes resources..."
    kubectl delete -f k8s/
}

# Function to run performance benchmarks
run_performance_tests() {
    echo -e "${BLUE}⚡ Running Performance Benchmarks${NC}"
    echo "=================================="
    
    check_service || {
        echo -e "${RED}❌ Service is not running. Please start the service first.${NC}"
        return 1
    }
    
    # Install additional dependencies
    source venv/bin/activate
    pip install httpx aiohttp > /dev/null 2>&1
    
    echo -e "${YELLOW}🔥 Running high-load performance test...${NC}"
    python test_data_ingestion.py --url "${BASE_URL}" --users 1000 --threads 50
    
    # Additional load testing with different patterns
    echo -e "${YELLOW}📈 Running sustained load test...${NC}"
    for i in {1..5}; do
        echo "Round $i/5:"
        python test_data_ingestion.py --url "${BASE_URL}" --users 200 --threads 20
        sleep 5
    done
}

# Function to show metrics
show_metrics() {
    echo -e "${BLUE}📊 Collecting and Displaying Metrics${NC}"
    echo "=================================="
    
    check_service || {
        echo -e "${RED}❌ Service is not running${NC}"
        return 1
    }
    
    echo -e "${YELLOW}🎯 System Statistics:${NC}"
    curl -s "${BASE_URL}/stats" | python -m json.tool
    
    echo -e "\n${YELLOW}📈 Prometheus Metrics:${NC}"
    curl -s "${BASE_URL}/metrics" | grep -E "(sharded_service_|http_)" | head -20
    
    echo -e "\n${YELLOW}🏥 Health Status:${NC}"
    curl -s "${BASE_URL}/health" | python -m json.tool
}

# Main menu
case "${1:-menu}" in
    "local")
        run_local_tests
        ;;
    "docker")
        run_docker_tests
        ;;
    "k8s"|"kubernetes")
        run_k8s_tests
        ;;
    "performance"|"perf")
        run_performance_tests
        ;;
    "metrics")
        show_metrics
        ;;
    "all")
        run_local_tests
        echo -e "\n${BLUE}Moving to Docker tests...${NC}"
        sleep 3
        run_docker_tests
        ;;
    "menu"|*)
        echo -e "${YELLOW}📋 Available test modes:${NC}"
        echo "  ./run_tests.sh local       - Run tests against local service"
        echo "  ./run_tests.sh docker      - Run tests with Docker Compose"
        echo "  ./run_tests.sh k8s         - Deploy and test on Kubernetes"
        echo "  ./run_tests.sh performance - Run performance benchmarks"
        echo "  ./run_tests.sh metrics     - Show current metrics"
        echo "  ./run_tests.sh all         - Run local and Docker tests"
        echo ""
        echo -e "${YELLOW}💡 Examples:${NC}"
        echo "  SERVICE_PORT=8080 ./run_tests.sh local"
        echo "  ./run_tests.sh docker"
        echo "  ./run_tests.sh k8s"
        echo ""
        echo -e "${YELLOW}🔧 Prerequisites:${NC}"
        echo "  - Python virtual environment with dependencies"
        echo "  - Docker and Docker Compose (for Docker tests)"
        echo "  - kubectl and K8s cluster access (for K8s tests)"
        ;;
esac

echo -e "${GREEN}🎉 Testing completed!${NC}"