# StreamState

![Python](https://img.shields.io/badge/Python-3.11%2B-blue?logo=python&logoColor=white)
![Redpanda](https://img.shields.io/badge/Redpanda-Kafka--compatible-red?logo=apachekafka&logoColor=white)
![Redis](https://img.shields.io/badge/Redis-7-red?logo=redis&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)
![Prometheus](https://img.shields.io/badge/Prometheus-metrics-E6522C?logo=prometheus&logoColor=white)
![Grafana](https://img.shields.io/badge/Grafana-dashboard-F46800?logo=grafana&logoColor=white)

A stateful stream processor built around per-key ordering guarantees and Redis-backed session state. A Python client produces ordered numeric events to Redpanda (Kafka-compatible); a worker consumes them, maintains an exponential moving average per session entirely in Redis, and publishes results back — all observable end-to-end through a pre-wired Prometheus/Grafana stack.

Built to explore stateful stream processing, out-of-order event handling, and the path from a local Docker Compose setup to a full AWS production architecture.

---

## Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                        Host Machine                             │
│                                                                 │
│   ┌─────────────┐                        ┌──────────────────┐  │
│   │  client.py  │──── produce ──────────►│  input-topic     │  │
│   │             │◄─── consume ───────────│  output-topic    │  │
│   └─────────────┘                        └──────┬───────────┘  │
│        :19092 (host listener)                   │              │
│ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ┼ ─ ─ ─ ─ ─ ─ │
│                    Docker Compose               │              │
│                                                 │              │
│   ┌─────────────────────────────────────────────▼──────────┐  │
│   │                    Redpanda (Kafka-compatible)          │  │
│   │        :9092 internal  │  :19092 host  │  :9644 admin  │  │
│   └─────────────────────────────────────────────┬──────────┘  │
│                                                 │              │
│   ┌─────────────────────────────────────────────▼──────────┐  │
│   │                      worker.py                         │  │
│   │  poll input-topic → compute y_t → produce output-topic │  │
│   │  out-of-order → dead-letter-topic                      │  │
│   └─────────────────────────────────────────────┬──────────┘  │
│                                                 │              │
│   ┌─────────────────────────────────────────────▼──────────┐  │
│   │                  Redis (session state)                  │  │
│   │          key: session_state:{session_id}                │  │
│   │          fields: y_t, seq                               │  │
│   └────────────────────────────────────────────────────────┘  │
│                                                                 │
│   ┌────────────────────────────────────────────────────────┐   │
│   │           Redpanda Console  →  http://localhost:8080   │   │
│   └────────────────────────────────────────────────────────┘   │
└─────────────────────────────────────────────────────────────────┘
```

### Event flow

1. `client.py` produces events to `input-topic` (keyed by `session_id`)
2. `worker.py` consumes, loads previous state from Redis, computes `y_t`, saves state back to Redis
3. `worker.py` produces the result to `output-topic`
4. `client.py` consumes `output-topic` and prints the `y_t` responses

### Topics

| Topic | Purpose |
|---|---|
| `input-topic` | Raw events from clients |
| `output-topic` | Computed results from the worker |
| `dead-letter-topic` | Out-of-order or malformed events |

---

## Stateful Formula

For each `session_id`, starting with `y_0 = 0.0`:

```
y_t = 0.8 × y_(t-1) + 0.2 × x_t
```

This is a first-order IIR / exponential moving average filter. State (`y_t`, `seq`) lives entirely server-side in Redis — the client is stateless and carries no recurrence history.

---

## Event Schema

**Input** (client → `input-topic`):
```json
{ "session_id": "sessionA", "seq": 1, "x_t": 10.0 }
```

**Output** (worker → `output-topic`):
```json
{ "session_id": "sessionA", "seq": 1, "y_t": 2.0 }
```

---

## Ordering & State

### Per-session ordering guarantee

Every event is produced with `key=session_id`. Kafka hash-routes the same key to the same partition, so all events for a given session arrive at the worker in the exact order they were sent — no application-level sorting needed.

```
sessionA events  →  hash("sessionA") % N  →  partition 2  →  worker (in order)
sessionB events  →  hash("sessionB") % N  →  partition 0  →  worker (in order)
```

Global ordering across sessions is not required and not guaranteed — each session is an independent ordered stream.

### Out-of-order handling

The worker stores `last_seq` per session in Redis. On each event:

```
if seq <= last_seq:
    route to dead-letter-topic  (duplicate or late arrival)
else:
    compute y_t, update Redis, produce to output-topic
```

Out-of-order events are never processed — reprocessing would corrupt the recurrence formula. They land in `dead-letter-topic` for audit, replay, or alerting.

### State persistence

```
key:    session_state:{session_id}
fields: y_t   → last computed value
        seq   → last processed sequence number
```

Redis persistence survives container restarts. The worker is deployment-stateless — any restart picks up exactly where it left off.

---

## Project Structure

```
.
├── docker-compose.yml            # Redpanda, Redis, Worker, Console, Prometheus, Grafana
├── Makefile                      # All commands (setup, client, stress, up, down, clean)
├── worker/
│   ├── worker.py                 # Stateful stream processor + Prometheus metrics
│   ├── requirements.txt
│   └── Dockerfile
├── client/
│   ├── client.py                 # Producer + consumer (runs on host)
│   └── requirements.txt
├── stress_test/
│   ├── load_test.py              # Concurrent load test with latency reporting
│   └── report_*.txt              # Timestamped test reports (gitignored)
├── prometheus/
│   └── prometheus.yml            # Scrape config (worker:8000 every 5s)
├── grafana/
│   └── provisioning/             # Auto-provisioned datasource + Worker Metrics dashboard
├── scripts/
│   └── create_topics.sh          # Creates input/output/dead-letter topics via rpk
└── diagrams/
    ├── aws_arch/
    │   └── aws_arch.drawio.png   # AWS production architecture diagram
    └── stress_test_monitoring.png# Grafana dashboard during stress test
```

---

## Requirements

- Docker + Docker Compose
- Python 3.10+
- Make

---

## Run

### One-command setup (fresh start)

```bash
make setup
```

Creates the virtualenv, installs dependencies, starts all Docker services, waits for Redpanda, and creates the Kafka topics.

### Run the client

```bash
make client
```

Expected output:
```
[SEND] {'session_id': 'sessionA', 'seq': 1, 'x_t': 10}
[SEND] {'session_id': 'sessionA', 'seq': 2, 'x_t': 20}
...
[Waiting for output...]

[RECV] {'session_id': 'sessionA', 'seq': 1, 'y_t': 2.0}
[RECV] {'session_id': 'sessionA', 'seq': 2, 'y_t': 5.6}
...
```

### Run the stress test

```bash
make stress
```

Override defaults via env vars:
```bash
SESSIONS=100 EVENTS_PER_SESSION=50 make stress
```

A timestamped report is saved to `stress_test/report_<timestamp>.txt`.

### All make targets

| Command | What it does |
|---|---|
| `make setup` | Full setup from scratch (venv + install + up + topics) |
| `make client` | Run client.py |
| `make stress` | Run stress test |
| `make up` | Start all Docker services |
| `make down` | Stop all Docker services |
| `make logs` | Follow all container logs |
| `make topics` | Create Kafka topics manually |
| `make clean` | Stop containers, remove volumes, delete venv |

### Monitor via UI

| URL | Service |
|---|---|
| http://localhost:8080 | Redpanda Console — topics, messages, consumer lag |
| http://localhost:3000 | Grafana — Worker Metrics dashboard (admin/admin) |
| http://localhost:9090 | Prometheus — raw metrics explorer |

### Reset state between runs

```bash
docker exec redis redis-cli FLUSHALL
```

---

## Worker Resource Limits

```yaml
mem_limit: 1g
cpus: 1.0
```

---

## Stress Test Results

> Machine: Intel Core i7-10510U @ 1.80GHz · 8 cores · 19.3 GB RAM
> Load: 50 concurrent sessions × 20 events = 1,000 total events

| Metric | Value |
|---|---|
| Input throughput | 5,030 events/sec |
| Output throughput | 1,205 events/sec |
| Success rate | **100%** (0 errors, 0 lost) |
| p50 latency | 384 ms |
| p95 latency | 614 ms |
| p99 latency | 630 ms |
| Min latency | 11 ms |

**Bottleneck:** The single-threaded worker with `producer.flush()` on every event is the limiting factor — input throughput is 4× higher than output. The high latency is queue wait, not processing time — the 11 ms min proves the actual computation is fast.

### Live Monitoring (Grafana)

![Grafana Stress Test Dashboard](diagrams/stress_test_monitoring.png)

Throughput spike to ~35 req/s, p50 internal processing time of 0.693 ms, p95 at 4.30 ms, and the latency heatmap concentrated in the 0.01–0.50 ms buckets during the burst.

---

## Assumptions & Trade-offs

| Decision | Reason |
|---|---|
| Redpanda over Kafka | Kafka-compatible, simpler single-binary setup, no ZooKeeper |
| Redis for state | Sub-millisecond reads, persistent by default, fits session hash perfectly |
| `producer.flush()` per event in worker | Correctness over throughput — ensures output is produced before offset advances |
| `auto.offset.reset = latest` in client | Client only cares about responses to its own run, not historical output |
| Dead-letter on out-of-order (not retry) | Out-of-order events cannot be safely reprocessed without corrupting the recurrence formula |
| Dual Kafka listeners (`:9092` internal, `:19092` host) | Containerised worker and host client each connect using the correct advertised address |

---

## Scalability Discussion

### If throughput is below target — first 3 fixes

The worker is the bottleneck: client pushes at 5k/s, worker drains at 1.2k/s (4× gap). The observed latency is almost entirely queue wait — the 11 ms min proves the actual work is fast.

**1. Drop `producer.flush()` per event**
The worker blocks waiting for a Kafka ACK before touching the next message. Switching to async produce with periodic flushing (or `producer.poll(0)`) gives 2–3× throughput with no other changes.

**2. Add partitions + parallel workers**
One partition means only one consumer. Creating the topic with 8–16 partitions and running matching worker replicas (`docker compose --scale worker=4`) gives near-linear scaling — Kafka key-based routing keeps per-session ordering intact across workers.

**3. Merge the two Redis round-trips** ✓ *implemented*
`r.hgetall()` fetches both `y_t` and `seq` in a single round-trip instead of two separate `r.hget()` calls.

### Scalability tiers

**< 1k/sec — current setup**
Single worker, single partition, standalone Redis. Already 100% reliable.

**1k–20k/sec**
8–16 partitions, matching worker replicas via `docker compose --scale`. No code changes — Kafka rebalances automatically, Redis handles ~100k ops/sec comfortably on a single node.

**20k–200k/sec**
Redpanda cluster (3 brokers, 32+ partitions), worker fleet on Kubernetes with autoscaling on consumer lag, Redis Cluster (3–6 shards). Async produce with delivery callbacks instead of per-event flush.

**200k+/sec**
Workers keep a local in-memory LRU cache of hot session state, write back to Redis async — cuts Redis load by 80–90%. Alternatively, replace Redis with Kafka log-compacted topics as the state store to remove the external dependency entirely.

---

## AWS Production Design

![AWS Architecture](diagrams/aws_arch/aws_arch.drawio.png)

| Service | Why |
|---|---|
| **CloudFront + Auth/Rate Limit** | Edge layer — DDoS protection, auth, and rate limiting before traffic enters the VPC |
| **Amazon MSK** | Managed Kafka, 3 brokers, 32 partitions, RF=3, multi-AZ — no config changes to worker |
| **EKS Worker Fleet** | Kafka consumer pods per AZ, HPA auto-scales on MSK `SumOffsetLag` metric |
| **ElastiCache Redis** | Sub-ms latency per AZ, automatic failover, cluster sharding by session key |
| **SQS Dead Letter Queue** | Durable, decoupled handling of out-of-order and failed events |
| **S3 Data Lake + Athena** | Three layers (raw / processed / curated); Kafka Connect S3 sink streams all events; Athena for SQL analytics |
| **CloudWatch** | Metrics, traces, and lag-based autoscaling alarms |

Workers are stateless (all state in Redis), so a pod crash is safe — it reprocesses at most one in-flight message on restart.

---

## Connect With Me

- Mahmoudian.m1991@gmail.com
- [LinkedIn](https://linkedin.com/in/mostafa-mahmoudian-854473164)
- [Kaggle](https://www.kaggle.com/mostafamahmoudian)
- [Medium](https://medium.com/@mahmoudian.m)
- [GitHub](https://github.com/mahmoudian-m) 

