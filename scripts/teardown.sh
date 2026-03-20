#!/usr/bin/env bash
set -euo pipefail

NAMESPACE="samsa"
RELEASE="samsa"

echo "Uninstalling Helm release '$RELEASE'..."
helm uninstall "$RELEASE" -n "$NAMESPACE" 2>/dev/null || true

echo "Deleting namespace '$NAMESPACE'..."
kubectl delete namespace "$NAMESPACE" --ignore-not-found

echo "Cleaning up cluster-scoped resources..."
kubectl delete clusterrole "${NAMESPACE}-prometheus" --ignore-not-found
kubectl delete clusterrolebinding "${NAMESPACE}-prometheus" --ignore-not-found

echo "Done."
