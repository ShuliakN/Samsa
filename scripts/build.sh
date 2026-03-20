#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
PROJECT_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
cd "$PROJECT_DIR"

NAMESPACE="samsa"
RELEASE="samsa"
CHART="./helm/samsa-platform"

GREEN='\033[0;32m'
BOLD='\033[1m'
NC='\033[0m'

info() { echo -e "${GREEN}[OK]${NC} $*"; }
step() { echo -e "\n${BOLD}==> $*${NC}"; }

# ── JARs ──────────────────────────────────────
step "Building JARs"
./gradlew :samsa-server:bootJar :samsa-demo:bootJar --no-daemon -x test
info "JARs built"

# ── Docker images (inside minikube) ───────────
step "Building Docker images (inside minikube)"
eval "$(minikube docker-env)"
docker build -t samsa-server:latest .
info "samsa-server:latest"
docker build -f samsa-demo/Dockerfile -t samsa-demo:latest .
info "samsa-demo:latest"

# ── Helm upgrade ──────────────────────────────
step "Helm upgrade"
helm upgrade "$RELEASE" "$CHART" \
    --namespace "$NAMESPACE" \
    --wait \
    --timeout 10m
info "Helm upgraded"

# ── Force rollout (pick up new local image) ───
step "Rolling restart"
kubectl -n "$NAMESPACE" rollout restart deployment/demo-consumer
kubectl -n "$NAMESPACE" rollout restart deployment/samsa-server
kubectl -n "$NAMESPACE" rollout status deployment/demo-consumer --timeout=10m
kubectl -n "$NAMESPACE" rollout status deployment/samsa-server --timeout=2m
info "All pods running new image"
