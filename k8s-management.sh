#!/bin/bash

# Kubernetes Management Script for Sharded Data Service
# This script helps you manage your Kubernetes deployment

set -e

NAMESPACE="sharded-service"
SERVICE_NAME="sharded-service"
DEPLOYMENT_NAME="sharded-service"

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

print_header() {
    echo -e "${BLUE}================================${NC}"
    echo -e "${BLUE}  Sharded Data Service - K8s${NC}"
    echo -e "${BLUE}================================${NC}"
}

check_minikube() {
    if ! minikube status >/dev/null 2>&1; then
        echo -e "${RED}❌ Minikube is not running. Starting...${NC}"
        minikube start
    else
        echo -e "${GREEN}✅ Minikube is running${NC}"
    fi
}

deploy() {
    echo -e "${YELLOW}🚀 Deploying Sharded Data Service...${NC}"
    
    # Build image in Minikube
    echo "Building Docker image..."
    eval $(minikube docker-env)
    docker build -t sharded-service:latest .
    
    # Apply manifests
    echo "Applying Kubernetes manifests..."
    kubectl apply -f k8s/namespace.yaml
    kubectl apply -f k8s/configmap.yaml
    kubectl apply -f k8s/deployment.yaml
    kubectl apply -f k8s/service.yaml
    
    echo -e "${GREEN}✅ Deployment complete!${NC}"
}

status() {
    echo -e "${YELLOW}📊 Checking deployment status...${NC}"
    
    echo -e "\n${BLUE}Pods:${NC}"
    kubectl get pods -n $NAMESPACE -o wide
    
    echo -e "\n${BLUE}Services:${NC}"
    kubectl get svc -n $NAMESPACE
    
    echo -e "\n${BLUE}Deployment:${NC}"
    kubectl get deployment -n $NAMESPACE
}

logs() {
    echo -e "${YELLOW}📋 Fetching logs...${NC}"
    kubectl logs -n $NAMESPACE -l app.kubernetes.io/name=sharded-data-service --tail=50
}

test_api() {
    echo -e "${YELLOW}🧪 Testing API endpoints...${NC}"
    
    # Get service URL
    SERVICE_URL=$(minikube service -n $NAMESPACE sharded-service-lb --url 2>/dev/null | head -1)
    
    if [ -z "$SERVICE_URL" ]; then
        echo -e "${RED}❌ Could not get service URL${NC}"
        return 1
    fi
    
    echo -e "Service URL: ${GREEN}$SERVICE_URL${NC}"
    
    # Test health endpoint
    echo -e "\n${BLUE}Testing /health:${NC}"
    curl -s "$SERVICE_URL/health" | jq .
    
    # Test root endpoint
    echo -e "\n${BLUE}Testing /:${NC}"
    curl -s "$SERVICE_URL/" | jq .
    
    # Test stats
    echo -e "\n${BLUE}Testing /stats:${NC}"
    curl -s "$SERVICE_URL/stats" | jq .
}

port_forward() {
    echo -e "${YELLOW}🔗 Setting up port forwarding...${NC}"
    echo -e "Access the service at: ${GREEN}http://localhost:8080${NC}"
    echo -e "Swagger docs at: ${GREEN}http://localhost:8080/docs${NC}"
    echo -e "Press Ctrl+C to stop port forwarding"
    kubectl port-forward -n $NAMESPACE svc/$SERVICE_NAME 8080:8080
}

cleanup() {
    echo -e "${YELLOW}🧹 Cleaning up deployment...${NC}"
    kubectl delete -f k8s/ --ignore-not-found=true
    echo -e "${GREEN}✅ Cleanup complete!${NC}"
}

scale() {
    REPLICAS=${2:-3}
    echo -e "${YELLOW}📈 Scaling deployment to $REPLICAS replicas...${NC}"
    kubectl scale deployment/$DEPLOYMENT_NAME -n $NAMESPACE --replicas=$REPLICAS
    kubectl rollout status deployment/$DEPLOYMENT_NAME -n $NAMESPACE
    echo -e "${GREEN}✅ Scaling complete!${NC}"
}

restart() {
    echo -e "${YELLOW}🔄 Restarting deployment...${NC}"
    kubectl rollout restart deployment/$DEPLOYMENT_NAME -n $NAMESPACE
    kubectl rollout status deployment/$DEPLOYMENT_NAME -n $NAMESPACE
    echo -e "${GREEN}✅ Restart complete!${NC}"
}

monitor() {
    echo -e "${YELLOW}👀 Monitoring deployment (Press Ctrl+C to stop)...${NC}"
    watch -n 2 "kubectl get pods -n $NAMESPACE -o wide"
}

usage() {
    echo -e "${BLUE}Usage: $0 {deploy|status|logs|test|port-forward|cleanup|scale|restart|monitor}${NC}"
    echo ""
    echo -e "${YELLOW}Commands:${NC}"
    echo -e "  ${GREEN}deploy${NC}       - Build and deploy the service"
    echo -e "  ${GREEN}status${NC}       - Show deployment status"
    echo -e "  ${GREEN}logs${NC}         - Show application logs"
    echo -e "  ${GREEN}test${NC}         - Test API endpoints"
    echo -e "  ${GREEN}port-forward${NC} - Set up port forwarding to localhost:8080"
    echo -e "  ${GREEN}cleanup${NC}      - Remove all resources"
    echo -e "  ${GREEN}scale [N]${NC}    - Scale to N replicas (default: 3)"
    echo -e "  ${GREEN}restart${NC}      - Restart the deployment"
    echo -e "  ${GREEN}monitor${NC}      - Monitor pods in real-time"
}

# Main script
print_header
check_minikube

case "${1}" in
    deploy)
        deploy
        ;;
    status)
        status
        ;;
    logs)
        logs
        ;;
    test)
        test_api
        ;;
    port-forward|pf)
        port_forward
        ;;
    cleanup)
        cleanup
        ;;
    scale)
        scale "$@"
        ;;
    restart)
        restart
        ;;
    monitor)
        monitor
        ;;
    *)
        usage
        exit 1
        ;;
esac