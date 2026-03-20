#!/usr/bin/env bash
set -euo pipefail

NAMESPACE="samsa"
OUTDIR="./stats/$(date +%Y%m%d-%H%M%S)"
mkdir -p "$OUTDIR"

BOLD='\033[1m'
GREEN='\033[0;32m'
NC='\033[0m'

info() { echo -e "${GREEN}[OK]${NC} $*"; }
step() { echo -e "\n${BOLD}==> $*${NC}"; }

# ── Prometheus endpoint ──────────────────────
PROM_POD=$(kubectl -n "$NAMESPACE" get pod -l app=prometheus -o jsonpath='{.items[0].metadata.name}')
prom_query() {
    local query="$1"
    local file="$2"
    kubectl -n "$NAMESPACE" exec "$PROM_POD" -- wget -qO- \
        "http://localhost:9090/api/v1/query?query=$(python3 -c "import urllib.parse; print(urllib.parse.quote('''$query'''))")" \
        2>/dev/null | python3 -m json.tool > "$OUTDIR/$file" 2>/dev/null || true
}

prom_query_range() {
    local query="$1"
    local file="$2"
    local end_ts
    end_ts=$(date +%s)
    local start_ts=$((end_ts - 600))
    kubectl -n "$NAMESPACE" exec "$PROM_POD" -- wget -qO- \
        "http://localhost:9090/api/v1/query_range?query=$(python3 -c "import urllib.parse; print(urllib.parse.quote('''$query'''))")&start=${start_ts}&end=${end_ts}&step=15" \
        2>/dev/null | python3 -m json.tool > "$OUTDIR/$file" 2>/dev/null || true
}

# ── 1. Collect demo consumer logs (rebalance events) ──
step "Collecting demo consumer logs (rebalance events)"

DEMO_PODS=$(kubectl -n "$NAMESPACE" get pods -l app=demo-consumer -o jsonpath='{.items[*].metadata.name}')
for pod in $DEMO_PODS; do
    kubectl -n "$NAMESPACE" logs "$pod" > "$OUTDIR/logs-${pod}.txt" 2>/dev/null || true
done
info "Saved logs for $(echo "$DEMO_PODS" | wc -w | tr -d ' ') demo pods"

# Extract rebalance-related lines
grep -h -i -E "rebalanc|assign|revok|partition|ConsumerCoordinator|samsa.*lease|join.group|sync.group" \
    "$OUTDIR"/logs-*.txt > "$OUTDIR/rebalance-events.txt" 2>/dev/null || true
REBALANCE_COUNT=$(wc -l < "$OUTDIR/rebalance-events.txt" | tr -d ' ')
info "Extracted $REBALANCE_COUNT rebalance-related log lines"

# ── 2. Collect Prometheus metrics ──────────────
step "Collecting Prometheus metrics"

# Kafka consumer lag
prom_query 'kafka_consumer_lag' 'metric-consumer-lag.json'
info "Consumer lag (instant)"

prom_query_range 'sum(kafka_consumer_lag) by (partition)' 'metric-consumer-lag-range.json'
info "Consumer lag (range)"

# Samsa lease metrics
prom_query 'samsa_lease_active' 'metric-lease-active.json'
info "Active leases"

prom_query_range 'samsa_lease_active' 'metric-lease-active-range.json'
info "Active leases (range)"

prom_query 'samsa_lease_acquired_total' 'metric-lease-acquired.json'
info "Lease acquisitions"

prom_query 'samsa_lease_released_total' 'metric-lease-released.json'
info "Lease releases"

prom_query 'samsa_lease_expired_total' 'metric-lease-expired.json'
info "Lease expirations"

# Rebalance duration / timing
prom_query_range 'kafka_consumer_rebalance_duration_seconds' 'metric-rebalance-duration-range.json'
info "Rebalance duration (range)"

prom_query 'kafka_consumer_rebalance_total' 'metric-rebalance-total.json'
info "Rebalance count"

# Processing rates
prom_query_range 'sum(rate(demo_events_processed_total[1m]))' 'metric-processing-rate-range.json'
info "Processing rate (range)"

prom_query_range 'histogram_quantile(0.99, sum(rate(demo_event_processing_seconds_bucket[1m])) by (le))' \
    'metric-processing-p99-range.json'
info "Processing p99 latency (range)"

# ── 3. Kafka cluster info ────────────────────
step "Collecting Kafka cluster info"

KAFKA_POD="kafka-0"
kubectl -n "$NAMESPACE" exec "$KAFKA_POD" -c kafka -- \
    /opt/kafka/bin/kafka-metadata.sh --snapshot /var/lib/kafka/data/__cluster_metadata-0/00000000000000000000.log \
    --cluster-id "$(kubectl -n "$NAMESPACE" get statefulset kafka -o jsonpath='{.spec.template.spec.containers[?(@.name=="kafka")].args[0]}' | grep -oP 'MkU3OEVBNTcwNTJENDM2Qg')" \
    > "$OUTDIR/kafka-metadata.txt" 2>/dev/null || true

kubectl -n "$NAMESPACE" exec "$KAFKA_POD" -c kafka -- \
    /opt/kafka/bin/kafka-consumer-groups.sh \
    --bootstrap-server localhost:9092 \
    --describe --group demo-consumers \
    > "$OUTDIR/consumer-group-describe.txt" 2>/dev/null || true
info "Consumer group description"

kubectl -n "$NAMESPACE" exec "$KAFKA_POD" -c kafka -- \
    /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server localhost:9092 \
    --describe --topic user-events \
    > "$OUTDIR/topic-describe.txt" 2>/dev/null || true
info "Topic description"

# ── 4. Pod status ────────────────────────────
step "Collecting pod status"

kubectl -n "$NAMESPACE" get pods -o wide > "$OUTDIR/pods.txt"
info "Pod list"

kubectl -n "$NAMESPACE" top pods > "$OUTDIR/pod-resources.txt" 2>/dev/null || true
info "Pod resource usage"

# ── Summary ──────────────────────────────────
step "Stats collected in $OUTDIR"
echo ""
ls -la "$OUTDIR/"
echo ""
echo -e "${BOLD}Key files:${NC}"
echo "  rebalance-events.txt  — all rebalance-related log lines"
echo "  consumer-group-describe.txt — partition assignments"
echo "  metric-*-range.json   — time-series data (last 10 min)"
