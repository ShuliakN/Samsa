#!/usr/bin/env bash
set -euo pipefail

NAMESPACE="samsa"

GREEN='\033[0;32m'
BOLD='\033[1m'
NC='\033[0m'

info() { echo -e "${GREEN}[OK]${NC} $*"; }
step() { echo -e "\n${BOLD}==> $*${NC}"; }

step "Rolling restart demo-consumer"
kubectl -n "$NAMESPACE" rollout restart deployment/demo-consumer
kubectl -n "$NAMESPACE" rollout status  deployment/demo-consumer --timeout=10m
info "demo-consumer pods running new image"
