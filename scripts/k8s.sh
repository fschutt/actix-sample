#!/bin/bash

# ==============================================================================
# Full Kubernetes Local Development & Deployment Script for VMS App
#
# Prerequisites:
#   - Homebrew (for checking dependencies)
#   - Docker Desktop for Mac
#   - Minikube
#
# Usage:
#   ./scripts/k8s.sh         # First-time setup: starts everything and provides the app URL.
#   ./scripts/k8s.sh deploy  # Redeploy: rebuilds & updates the app, then provides the URL.
#   ./scripts/k8s.sh url     # Just shows the URL of the running app.
#   ./scripts/k8s.sh cleanup # Stops the tunnel and deletes the minikube cluster.
# ==============================================================================

# Exit immediately if a command exits with a non-zero status.
set -e
# Exit if any command in a pipeline fails, not just the last one.
set -o pipefail

# --- Configuration ---
APP_IMAGE_NAME="vms-app:latest"
K8S_MANIFEST_FILE="scripts/k8s.yml"
KAFKA_TOPIC="vms_commands"
TUNNEL_PID_FILE=".minikube_tunnel.pid"

# --- Colors for better output ---
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

# --- Helper Functions ---
info() {
    echo -e "${BLUE}INFO:${NC} $1"
}

warn() {
    echo -e "${YELLOW}WARN:${NC} $1"
}

success() {
    echo -e "${GREEN}SUCCESS:${NC} $1"
}

# --- Core Functions ---

# 1. Check for required tools
check_prerequisites() {
    info "Checking for prerequisites..."
    if ! command -v brew &> /dev/null; then
        echo "Homebrew not found. Please install it from https://brew.sh/"
        exit 1
    fi
    if ! command -v docker &> /dev/null; then
        echo "Docker not found. Please install Docker Desktop for Mac."
        exit 1
    fi
    if ! command -v minikube &> /dev/null; then
        warn "Minikube not found. Attempting to install with Homebrew..."
        brew install minikube
    fi
    success "All prerequisites are met."
}

# 2. Start Minikube cluster and configure Docker environment
start_cluster() {
    info "Checking Minikube status..."
    if ! minikube status &> /dev/null; then
        info "Minikube is not running. Starting cluster..."
        minikube start --memory=6144 --cpus=2
    else
        success "Minikube is already running."
    fi

    info "Setting Docker environment to Minikube's daemon..."
    eval $(minikube -p minikube docker-env)
    success "Docker environment is now pointing to Minikube."
}

# 3. Build the Docker image and deploy/update all Kubernetes resources
build_and_deploy() {
    info "Building application Docker image ('${APP_IMAGE_NAME}')..."
    docker build -t "${APP_IMAGE_NAME}" .
    success "Docker image built."

    info "Applying Kubernetes manifests from '${K8S_MANIFEST_FILE}'..."
    kubectl apply -f "${K8S_MANIFEST_FILE}"
    success "Manifests applied."

    info "Waiting for all deployments and statefulsets to be ready..."
    kubectl rollout status statefulset/zookeeper --timeout=300s
    kubectl rollout status statefulset/kafka --timeout=300s
    kubectl wait --for=condition=available --timeout=180s deployment/redis-deployment
    kubectl wait --for=condition=available --timeout=180s deployment/vms-deployment

    success "All services are up and running!"
}

# 4. Create the Kafka topic if it doesn't already exist
create_kafka_topic() {
    info "Checking if Kafka topic '${KAFKA_TOPIC}' exists..."
    KAFKA_POD=$(kubectl get pods -l app=kafka -o jsonpath='{.items[0].metadata.name}')

    if ! kubectl exec "$KAFKA_POD" -- kafka-topics --bootstrap-server localhost:9092 --list | grep -q "^${KAFKA_TOPIC}$"; then
        warn "Topic not found. Creating '${KAFKA_TOPIC}'..."
        kubectl exec "$KAFKA_POD" -- kafka-topics --create \
            --topic "${KAFKA_TOPIC}" \
            --bootstrap-server localhost:9092 \
            --replication-factor 1 \
            --partitions 1
        success "Kafka topic created."
    else
        success "Kafka topic '${KAFKA_TOPIC}' already exists."
    fi
}

# 5. Starts the tunnel and prints the final application URL
start_tunnel_and_get_url() {
    # Check if a tunnel process is already running by checking for the PID file
    if [ -f "$TUNNEL_PID_FILE" ] && ps -p $(cat "$TUNNEL_PID_FILE") > /dev/null; then
        info "Minikube tunnel is already running."
    else
        info "Starting Minikube tunnel in the background..."
        # Start the tunnel and send its output to /dev/null
        nohup minikube tunnel >/dev/null 2>&1 &
        # Save the background process's PID to a file
        echo $! > "$TUNNEL_PID_FILE"
        info "Tunnel process started with PID $(cat $TUNNEL_PID_FILE)."
        info "Waiting for tunnel to stabilize..."
        sleep 5
    fi

    info "Fetching application URL..."
    # The --url flag is non-blocking and gets the URL once the tunnel is active
    VMS_URL=$(minikube service vms-service --url)

    echo
    echo "--------------------------------------------------------"
    success "Your deployed web app is available at:"
    echo -e "${YELLOW}${VMS_URL}${NC}"
    echo "--------------------------------------------------------"
    echo
    info "You can now test the endpoints, for example:"
    echo -e "curl -X POST -H \"Content-Type: application/json\" -d '{\"username\":\"k8s_user\",\"volume\":50,\"price\":20}' ${VMS_URL}/buy"
    echo -e "curl \"${VMS_URL}/allocation?username=k8s_user\""
    echo
}

# 6. Clean up the entire cluster and the background tunnel
cleanup() {
    warn "This will stop the tunnel and delete the entire Minikube cluster."
    read -p "Are you sure? (y/n) " -n 1 -r
    echo
    if [[ $REPLY =~ ^[Yy]$ ]]; then
        if [ -f "$TUNNEL_PID_FILE" ]; then
            info "Stopping background tunnel process..."
            kill $(cat "$TUNNEL_PID_FILE") || true
            rm "$TUNNEL_PID_FILE"
            success "Tunnel stopped."
        fi
        info "Deleting Minikube cluster..."
        minikube delete --all
        info "Unsetting Docker environment..."
        eval $(minikube docker-env -u)
        success "Cleanup complete."
    else
        info "Cleanup cancelled."
    fi
}

# --- Main script logic ---
main() {
    case "$1" in
        "deploy")
            start_cluster
            build_and_deploy
            create_kafka_topic
            start_tunnel_and_get_url
            ;;
        "cleanup")
            cleanup
            ;;
        "url")
            start_tunnel_and_get_url
            ;;
        "")
            check_prerequisites
            start_cluster
            build_and_deploy
            create_kafka_topic
            start_tunnel_and_get_url
            ;;
        *)
            echo "Usage: $0 {deploy|url|cleanup}"
            exit 1
            ;;
    esac
}

main "$@"