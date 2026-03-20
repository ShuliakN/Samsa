#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"

# ── Defaults (overridable via flags) ──────────
RATE=200
DURATION=300
USER_ID_MIN=1
USER_ID_MAX=10000

usage() {
    cat <<EOF
Usage: $(basename "$0") [OPTIONS]

Runs the Kafka producer inside the K8s cluster.

Options:
  --rate NUM         Messages per second   (default: $RATE)
  --duration SECS    Simulation length      (default: $DURATION)
  --user-id-min NUM  Min user ID key        (default: $USER_ID_MIN)
  --user-id-max NUM  Max user ID key        (default: $USER_ID_MAX)
  -h, --help         Show this help

Examples:
  $(basename "$0")                                    # 200 msg/s for 5 min
  $(basename "$0") --rate 500 --duration 60           # burst: 500 msg/s for 1 min
  $(basename "$0") --user-id-min 1 --user-id-max 10   # narrow key range
EOF
    exit 0
}

# ── Parse flags ───────────────────────────────
while [[ $# -gt 0 ]]; do
    case "$1" in
        --rate)         RATE="$2";         shift 2 ;;
        --duration)     DURATION="$2";     shift 2 ;;
        --user-id-min)  USER_ID_MIN="$2";  shift 2 ;;
        --user-id-max)  USER_ID_MAX="$2";  shift 2 ;;
        -h|--help)      usage ;;
        *)              echo "Unknown option: $1"; usage ;;
    esac
done

echo "Producer config: rate=${RATE} msg/s, duration=${DURATION}s, user-ids=[${USER_ID_MIN}..${USER_ID_MAX}]"

# ── Upload script as ConfigMap ────────────────
kubectl -n samsa create configmap producer-script \
    --from-file=producer.py="${SCRIPT_DIR}/producer.py" \
    --dry-run=client -o yaml | kubectl apply -f -

# ── Clean previous run ────────────────────────
kubectl -n samsa delete job/producer --ignore-not-found 2>/dev/null || true
sleep 1

# ── Launch Job ────────────────────────────────
cat <<EOF | kubectl apply -f -
apiVersion: batch/v1
kind: Job
metadata:
  name: producer
  namespace: samsa
spec:
  template:
    spec:
      containers:
        - name: producer
          image: python:3.12-slim
          command: ["bash", "-c"]
          args:
            - |
              pip install -q kafka-python 2>/dev/null
              python -u /scripts/producer.py \\
                --bootstrap-servers kafka-0.kafka-headless.samsa.svc.cluster.local:9092 \\
                --topic user-events \\
                --rate ${RATE} \\
                --duration ${DURATION} \\
                --user-id-min ${USER_ID_MIN} \\
                --user-id-max ${USER_ID_MAX}
          volumeMounts:
            - name: script
              mountPath: /scripts
      volumes:
        - name: script
          configMap:
            name: producer-script
      restartPolicy: Never
  backoffLimit: 3
EOF

# ── Stream logs ───────────────────────────────
echo "Waiting for producer pod to start..."
kubectl -n samsa wait --for=condition=ready pod -l job-name=producer --timeout=120s 2>/dev/null || true
kubectl -n samsa logs -f job/producer
