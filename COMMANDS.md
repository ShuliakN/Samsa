# Samsa — Command Reference

All commands are run from the project root unless noted.

---

## 1. Start the Environment (first time or after teardown)

```bash
./scripts/start.sh
```

Does everything: starts minikube (8 CPU, 12GB RAM), builds Docker images inside minikube, installs the Helm chart, waits for all pods to be ready.

Access Grafana (NodePort 30300):
```bash
minikube service grafana -n samsa --url
# or port-forward:
kubectl -n samsa port-forward svc/grafana 3000:3000
```
Grafana credentials: `admin / admin`

---

## 2. Teardown

```bash
./scripts/teardown.sh
```

Removes the Helm release, deletes the `samsa` namespace, and removes cluster-scoped RBAC resources.

---

## 3. Build JARs Only

```bash
./scripts/build.sh
```

Runs `./gradlew :samsa-server:bootJar :samsa-demo:bootJar --no-daemon -x test`.

---

## 4. Update Samsa Server or Demo (code change)

Build JARs → rebuild Docker images inside minikube → Helm upgrade:

```bash
./scripts/build.sh

eval "$(minikube docker-env)"
docker build -t samsa-server:latest .
docker build -f samsa-demo/Dockerfile -t samsa-demo:latest .

helm upgrade samsa ./helm/samsa-platform \
    -n samsa \
    --wait \
    --timeout 10m
```

Use `--timeout 10m` (not 5m) when deploying 30 demo pods.

---

## 5. Config-Only Change (values.yaml / Helm templates, no rebuild)

```bash
helm upgrade samsa ./helm/samsa-platform \
    -n samsa \
    --wait \
    --timeout 10m
```

### Common config toggles in `helm/samsa-platform/values.yaml`

| Field | Values | Purpose |
|---|---|---|
| `demo.samsaEnabled` | `true` / `false` | Enable/disable samsa lease management |
| `demo.replicas` | `12` / `30` | Number of consumer pods |
| `kafka.replicas` | `3` / `6` | Number of Kafka brokers |
| `kafka.networkLatencyMs` | `50` | Simulated cross-AZ latency (ms) |
| `kafka.topic.partitions` | `1024` | Topic partition count |

---

## 6. Run the Simulation

### Step 1 — Start the producer
```bash
./scripts/produce.sh --rate 200 --duration 300
# rate: messages per second; duration: seconds
# streams logs live; runs inside K8s as a Job
```

### Step 2 — Trigger a rolling restart (while producer is running)
```bash
kubectl -n samsa rollout restart deployment/demo-consumer
```

### Step 3 — Watch rollout progress
```bash
kubectl -n samsa rollout status deployment/demo-consumer --watch
# or watch all pods:
kubectl -n samsa get pods -w
```

### Step 4 — Collect stats after rollout completes
```bash
./scripts/collect-stats.sh
# saves logs + Prometheus metrics to ./stats/<timestamp>/
```

---

## 7. Useful Monitoring Commands

```bash
# All pods
kubectl -n samsa get pods

# Pod logs (streaming)
kubectl -n samsa logs -f <pod-name>

# Logs from all demo-consumer pods (requires stern)
stern -n samsa demo-consumer

# Consumer group state (assignments, lag)
kubectl -n samsa exec kafka-0 -c kafka -- \
    /opt/kafka/bin/kafka-consumer-groups.sh \
    --bootstrap-server localhost:9092 \
    --describe --group demo-consumers

# Topic info
kubectl -n samsa exec kafka-0 -c kafka -- \
    /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server localhost:9092 \
    --describe --topic user-events

# Port-forward Prometheus UI
kubectl -n samsa port-forward svc/prometheus 9090:9090

# Pod resource usage
kubectl -n samsa top pods
```

---

## 8. Grafana Dashboard

- URL: `http://$(minikube ip):30300` or `http://localhost:3000` (if port-forwarded)
- Dashboard: **Samsa Platform**
- Key panels:
  - **Messages Processed per Second** — bars, 5s rate window, threshold: red<50, yellow<150, green≥150
  - **Processing Latency p95/p99** — rolling restart impact
  - **Active Leases** — should equal `demo.replicas` during steady state

---

## 9. Simulation Workflow (samsa disabled vs enabled comparison)

```bash
# Baseline (no samsa):
# 1. Set demo.samsaEnabled: false in values.yaml
helm upgrade samsa ./helm/samsa-platform -n samsa --wait --timeout 10m

# 2. Run simulation
./scripts/produce.sh --rate 200 --duration 300 &
kubectl -n samsa rollout restart deployment/demo-consumer
kubectl -n samsa rollout status deployment/demo-consumer --watch
./scripts/collect-stats.sh

# Samsa enabled:
# 3. Set demo.samsaEnabled: true in values.yaml + rebuild if code changed
./scripts/build.sh
eval "$(minikube docker-env)"
docker build -t samsa-server:latest .
docker build -f samsa-demo/Dockerfile -t samsa-demo:latest .
helm upgrade samsa ./helm/samsa-platform -n samsa --wait --timeout 10m

# 4. Run simulation again
./scripts/produce.sh --rate 200 --duration 300 &
kubectl -n samsa rollout restart deployment/demo-consumer
kubectl -n samsa rollout status deployment/demo-consumer --watch
./scripts/collect-stats.sh
```
