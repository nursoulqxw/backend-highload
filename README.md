# T7 Like & View Counter

Course: Backend for Highloaded Environment.

A service that counts **likes and views** of posts under high load:

- **~20,000 increments/s** (likes + views);
- **50M posts**, 20M likes;
- **eventual consistency**: a new count is visible in **≤ 2 s**.

The project grew step by step, one SIS at a time:

| SIS | Topic | Report | Main result |
|---|---|---|---|
| #1 | System design | [docs/system-design.png](docs/system-design.png) | Redis for live counters, Postgres for storage, gRPC inside |
| #2 | Protocol, idempotency, timeouts, retries | [SIS2.md](SIS2.md) | **20,001 increments/s**, 0 errors, p99 13 ms; Protobuf 3.2× smaller than JSON |
| #3 | Database tuning | [SIS3.md](SIS3.md) | indexes by EXPLAIN, HASH partitions, PgBouncer, read replica (read p99 173 → 50 ms) |
| #4 | Scale-out and resilience | [SIS4.md](SIS4.md) | L1 cache, Kafka, circuit breaker, Kubernetes + HPA; bottleneck = shared CPU of one node |

Slides-style walkthrough of SIS #2 and #3: [PRESENTATION.md](PRESENTATION.md).

---

## Architecture

```mermaid
flowchart LR
    C1["Browser / mobile"] -- "REST / JSON :8000" --> REST["rest-api"]
    C2["Internal services"] -- "gRPC / Protobuf :50051" --> GRPC["grpc-api"]
    REST --> CORE["app/core<br/>one copy of the logic"]
    GRPC --> CORE
    CORE -- "live counters<br/>Lua scripts" --> REDIS[("Redis")]
    CORE -- "likes" --> PG[("Postgres")]
    CORE -- "post X changed" --> KAFKA[["Kafka<br/>post-changed"]]
    KAFKA --> CONSUMER["consumer"]
    CONSUMER -- "save counters" --> PG
    WORKER["sync-worker<br/>every 5 s (fallback)"] -- "dirty_posts" --> REDIS
    WORKER --> PG
```

How one increment travels:

1. A like or a view comes in through **REST** or **gRPC**. Both call the same code in [app/core/](app/core/).
2. **Redis** gets +1 in **one Lua script** (one round trip, atomic). The post id also goes into `dirty_posts`.
3. The API sends **"post X changed"** to **Kafka** and does not wait for an answer.
4. The **consumer** reads the event and saves the current Redis value to **Postgres**.
5. If Kafka is down, the **circuit breaker** stops calling it, and the **sync worker** saves the posts from `dirty_posts`.
6. Reads come from the **L1 cache** in the process (1 s), then Redis, then Postgres.

Safety rules:
- **Idempotent writes:** a like is a primary key `(user_id, post_id)`, and a view is deduped with `SET NX` for 1 hour. So retries never count twice.
- **Timeouts everywhere:** the client deadline is 0.5 s, and the server waits at most 200 ms for Postgres or Redis.
- **Retries** use exponential backoff with jitter.

---

## Project structure

```
proto/counter.proto        gRPC contract
app/
  config.py                all settings (env vars)
  core/                    the logic, used by REST and gRPC
    likes.py, views.py     like / unlike / view / batch of views
    counters.py            read counters: L1 -> Redis -> Postgres
    cache.py               Redis Lua scripts, cold key rule
    local_cache.py         L1 in-process cache (SIS #4)
    events.py              Kafka producer (SIS #4)
    breaker.py             circuit breaker (SIS #4)
    metrics.py             Prometheus metrics
    resources.py, errors.py, faults.py
  rest/                    FastAPI layer
  grpc_api/                gRPC layer (generated/ = code from the .proto)
  worker/                  sync worker: dirty_posts -> Postgres
  consumer/                Kafka consumer: events -> Postgres (SIS #4)
clients/                   REST and gRPC clients with deadline + retries
migrations/                Alembic: tables, SIS #3 tuning (partitions, fillfactor)
db/                        SIS #3: seed, EXPLAIN script, Postgres / PgBouncer / replica config
k8s/                       SIS #4: Kubernetes manifests (kind), HPA, k6 load test Job
loadtest/                  k6 scripts
benchmark/                 benchmarks, raw results (JSON / CSV), charts
monitoring/                Prometheus + Grafana dashboard
tests/                     67 integration and unit tests
```

---

## How to run

You need **Docker**. For tests and tools you also need **Python 3.12** and **Poetry**.

### 1. Docker Compose (everything on one machine)

```bash
docker compose up --build -d --wait
```

| Container | What it does | Port |
|---|---|---|
| `postgres` | likes + saved copy of the counters | 5432 |
| `redis` | live counters | 6379 |
| `kafka` (+ `kafka-init`) | event log, topic `post-changed` with 6 partitions | 29092 |
| `rest-api` | REST / JSON (FastAPI), runs migrations first | 8000 |
| `grpc-api` | gRPC | 50051 |
| `consumer` | Kafka → Postgres | – |
| `sync-worker` | `dirty_posts` → Postgres every 5 s | – |
| `prometheus`, `grafana` | metrics and dashboard | 9090, 3000 |

Try it:

```bash
curl -X PUT  -H "X-User-Id: 1" localhost:8000/api/v1/posts/42/like
curl -X POST -H "X-User-Id: 1" localhost:8000/api/v1/posts/42/view
curl -H "X-User-Id: 1" "localhost:8000/api/v1/counters?post_ids=42,43"
```

- Swagger: http://localhost:8000/docs
- Grafana: http://localhost:3000/d/t7-counter

With the SIS #3 database setup (PgBouncer + read replica):

```bash
export COMPOSE_FILE=docker-compose.yml:docker-compose.db.yml
docker compose up -d --wait
```

Stop: `docker compose down` (add `-v` to delete the data).

### 2. Kubernetes (kind)

```bash
kind create cluster --config k8s/kind.yaml
docker build -t t7-app:1 . && kind load docker-image t7-app:1 --name t7
kubectl apply -f k8s/namespace.yaml
kubectl apply -f k8s/postgres.yaml -f k8s/redis.yaml -f k8s/kafka.yaml -f k8s/config.yaml
kubectl apply -f k8s/migrate.yaml
kubectl -n t7 wait --for=condition=complete job/migrate job/kafka-init --timeout=180s
kubectl apply -f k8s/rest-api.yaml -f k8s/workers.yaml -f k8s/hpa.yaml
curl -H "X-User-Id: 1" "localhost:8080/api/v1/counters?post_ids=42"
```

HPA needs metrics-server (on kind, with `--kubelet-insecure-tls`). The load test and the details are in [SIS4.md](SIS4.md).
Delete the cluster: `kind delete cluster --name t7`.

---

## Tests and tools

The tests start real Postgres and Redis in Docker (testcontainers), so Docker must be running.

```bash
make install   # poetry install
make test      # 67 tests
make lint      # ruff check + ruff format --check
make fix       # fix style automatically
make proto     # regenerate gRPC code after changing proto/counter.proto
make bench     # SIS #2 benchmark: REST vs gRPC (inside Docker)
```

| Tests | What they check |
|---|---|
| `test_rest.py`, `test_grpc.py` | all operations, and that REST and gRPC return the same data |
| `test_reliability.py` | idempotency, retries, timeouts, for both protocols |
| `test_batch.py` | batch of views: counting, duplicates, retry after a lost answer |
| `test_metrics.py` | Prometheus metrics |
| `test_breaker.py`, `test_local_cache.py` | circuit breaker states, L1 cache TTL and LRU (SIS #4) |

---

## Key numbers

| What | Result | Where |
|---|---|---|
| 20K increments/s (Compose, gRPC) | 20,001/s, 0 failed, p99 12.9 ms, lag p99 15 ms | [SIS2.md](SIS2.md) |
| Payload, batch of 100 views | JSON 4,182 B vs Protobuf 1,293 B | [SIS2.md](SIS2.md) |
| Sync worker: `unnest` vs 1000 statements | p99 44 → 23 ms | [SIS3.md](SIS3.md) |
| Partition pruning HASH(user_id) × 16 | reads 1 of 16 partitions | [SIS3.md](SIS3.md) |
| DROP partition vs DELETE | 9 ms vs 1,131 ms | [SIS3.md](SIS3.md) |
| Read replica | read p99 173 → 50 ms | [SIS3.md](SIS3.md) |
| HPA | 1 → 2 → 4 → 8 pods, back to 1 after ~60 s | [SIS4.md](SIS4.md) |
| k8s load test, one laptop | 1 pod 369/s, 8 pods 127/s; node CPU 77–87% | [SIS4.md](SIS4.md) |

Everything was measured on one laptop (M2, Docker 8 CPU / ~4 GB), so treat the numbers as trends, not limits of the design.

## AI use

Claude (Anthropic) was used as a working tool: to write and refactor code, tests, load-test
scripts and configs, and to draft the docs. The design decisions and every number were checked
and explained by the author. All numbers come from measurements in `benchmark/`.
