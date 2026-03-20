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

# ── Minikube ──────────────────────────────────
step "Minikube"

if minikube status --format='{{.Host}}' 2>/dev/null | grep -q Running; then
    info "Already running"
else
    minikube start --cpus=8 --memory=11000
    info "Started"
fi

# ── Docker images ─────────────────────────────
step "Building Docker images (inside minikube)"

eval "$(minikube docker-env)"

docker build -t samsa-server:latest .
info "samsa-server:latest"

docker build -f samsa-demo/Dockerfile -t samsa-demo:latest .
info "samsa-demo:latest"

# ── Helm install ──────────────────────────────
step "Helm install ($RELEASE -> $NAMESPACE)"

helm upgrade --install "$RELEASE" "$CHART" \
    --namespace "$NAMESPACE" \
    --create-namespace \
    --wait \
    --timeout 5m

info "All components ready"

# ── Summary ───────────────────────────────────
step "Done"
echo ""
kubectl -n "$NAMESPACE" get pods
echo ""

GRAFANA_URL="$(minikube service grafana -n "$NAMESPACE" --url 2>/dev/null || echo "kubectl -n $NAMESPACE port-forward svc/grafana 3000")"
echo -e "${BOLD}Grafana:${NC}  $GRAFANA_URL"
echo -e "${BOLD}Producer:${NC} ./scripts/produce.sh --rate 200 --duration 300"
echo -e "${BOLD}Restart:${NC}  kubectl -n $NAMESPACE rollout restart deployment/demo-consumer"
echo -e "${BOLD}Teardown:${NC} ./scripts/teardown.sh"
