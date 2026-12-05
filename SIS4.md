# SIS #4: Scale-out and resilience

Task: add caching, asynchronous processing (Kafka) and resilience patterns, deploy to Kubernetes
with horizontal pod autoscaling, run a load test and analyse the bottleneck.

Earlier reports: [README.md](README.md) (SIS #2), [SIS3.md](SIS3.md) (SIS #3).
Raw results of this SIS: [benchmark/k8s/](benchmark/k8s/).

---

## 1. What was added

| Part | Where | What it does |
|---|---|---|
| L1 cache in the process | [app/core/local_cache.py](app/core/local_cache.py) | counters of hot posts are kept in memory for 1 s (LRU, max 100K entries). Order: L1 → Redis → Postgres. Metric `local_cache_lookups_total{result=hit/miss}` |
| Kafka producer | [app/core/events.py](app/core/events.py) | after every counted like / unlike / view the API sends "post X changed" to topic `post-changed` (6 partitions, key = post_id, so events of one post stay in order) |
| Kafka consumer | [app/consumer/kafka_sync.py](app/consumer/kafka_sync.py) | group `counter-sync` reads the events and saves the current Redis value to Postgres in one `unnest` statement |
| Circuit breaker | [app/core/breaker.py](app/core/breaker.py) | 5 Kafka failures in a row → OPEN for 5 s (no calls to Kafka) → HALF_OPEN (one try) → CLOSED |
| Fallback path | [app/worker/sync.py](app/worker/sync.py) | every change is also in `dirty_posts`; the sync worker saves it even when Kafka is down |
| Tests | [tests/test_breaker.py](tests/test_breaker.py), [tests/test_local_cache.py](tests/test_local_cache.py) | 67 tests in total (`make test`) |

From SIS #2 (still in place): client timeouts (0.5 s), retries with exponential backoff and jitter,
idempotent like / view.

### Why each piece is safe

- **L1 cache.** A count can be up to 1 s old. The requirement allows 2 s, so it fits.
  It is off by default (TTL 0) so the tests always read fresh values.
- **Kafka, at-least-once.** The consumer commits the offset only **after** the database write. If the
  write fails, it moves back (`seek`) and reads the same events again. An event read twice is harmless
  because the consumer writes the **current** value from Redis, not "+1" (idempotent write).
- **The hot path never waits for Kafka.** `send()` only puts the message into a buffer
  (`linger_ms=10` collects a batch). The whole send has a 50 ms timeout. When Kafka is down, the breaker
  opens and the API stops trying. Nothing is lost: the post is already in `dirty_posts`.

Checked by hand: the consumer's LAG went 3 → 0 after it was restarted (likes 22 → 25). With Kafka stopped
the breaker logged `circuit kafka OPEN after 5 failures`, and after Kafka came back, `CLOSED again`.

---

## 2. Kubernetes

Local cluster with [kind](https://kind.sigs.k8s.io/) (one node, inside Docker: 8 CPU, ~4 GB RAM).
Manifests: [k8s/](k8s/).

| File | What |
|---|---|
| [kind.yaml](k8s/kind.yaml) | cluster `t7`, port 30080 → `localhost:8080` |
| [postgres.yaml](k8s/postgres.yaml), [redis.yaml](k8s/redis.yaml), [kafka.yaml](k8s/kafka.yaml) | data services. Postgres and Kafka keep data on a PersistentVolumeClaim |
| [config.yaml](k8s/config.yaml) | ConfigMap: URLs, `DB_POOL_MAX=5`, `LOCAL_CACHE_TTL_SECONDS=1.0` |
| [migrate.yaml](k8s/migrate.yaml) | Job: `alembic upgrade head` |
| [rest-api.yaml](k8s/rest-api.yaml) | Deployment + NodePort Service |
| [workers.yaml](k8s/workers.yaml) | Kafka consumer and sync worker |
| [hpa.yaml](k8s/hpa.yaml) | autoscaler for rest-api |
| [loadtest.yaml](k8s/loadtest.yaml) | k6 as a Job inside the cluster |

Decisions:

- **One process per pod.** We scale with more pods, not with `--workers`. Then HPA sees the real load
  of each process.
- **Readiness ≠ liveness.** Readiness = `/health` (Postgres and Redis answer). If it fails, the pod gets
  no traffic. Liveness = TCP port only. If Postgres is down, restarting every API pod would not help and
  would make things worse (cascading failure).
- **Connections fit.** 8 pods × pool 5 = 40 Postgres connections, below `max_connections = 100`.
- **Requests / limits:** CPU 200m / 500m, memory 128Mi / 256Mi per API pod.

### HPA

CPU target 60% of the request (200m). Scale up at most ×2 every 15 s, scale down after 60 s of low load.

Observed in the first HPA run (load from inside the cluster):

| CPU (of request) | Pods |
|---|---|
| 106% | 1 → 2 |
| 250% | 2 → 4 (limited by the ×2 rule) |
| 232% | 4 → 8 (limited by `maxReplicas: 8`) |
| load stopped | 8 → 1 after ~60 s |

250% is the highest a pod can show: limit 500m / request 200m.

---

## 3. Load test

k6 inside the cluster, REST, views in batches of 100, 5% likes, target **20,000 increments/s**
(≈ 200 calls/s plus reads, ~1,190 calls/s in total), 180 s, client timeout 0.5 s, fixed arrival rate.

| Run | Setup | achieved incr/s | failed calls | dropped calls | p50 | p95 | p99 |
|---|---|---:|---:|---:|---:|---:|---:|
| 0 | no volumes ([run_0](benchmark/k8s/run_0_failed_no_volumes.json)) | **0** | 105,696 | 108,665 | 498 ms | 512 ms | 577 ms |
| A | cold, 1 pod, HPA on ([run_a](benchmark/k8s/run_a_cold_1pod.json)) | **369** | 94,723 | 116,601 | 0 ms* | 504 ms | 634 ms |
| B | warm, 8 pods ([run_b](benchmark/k8s/run_b_warm_8pods.json)) | **127** | 55,618 | 158,478 | 500 ms | 870 ms | 1,601 ms |

\* p50 = 0 in run A: most iterations were never sent (`dropped`), k6 counts them as 0 ms.

For comparison: in SIS #2 (Docker Compose, no CPU limits, no Kafka) the same test reached **20,001/s**
with p99 12 ms.

The consistency lag could not be measured: the probe reads also timed out, so every probe hit the 5 s cap.

---

## 4. Bottleneck analysis

### 4.1 More pods made it worse

1 pod → 369/s, 8 pods → 127/s. If the API pod's CPU were the limit, 8 pods would be ~8× faster.
So the limit is something **all pods share**.

### 4.2 The shared thing is the node CPU

`kubectl top` every 15 s during run B ([run_b_top.txt](benchmark/k8s/run_b_top.txt)):

- the node used **6.2–7.0 of 8 cores (77–87%)** for the whole test;
- one sample (10:40:28) split by pod:

| Who | CPU |
|---|---:|
| 8 × rest-api | 3.07 cores (each 0.30–0.44) |
| **k6 (the load generator)** | **1.77 cores** |
| Redis | 0.60 (peak 0.94) |
| Postgres | 0.41 |
| Kafka + consumer + sync worker | 0.21 |
| Kubernetes itself, metrics-server, rest | ~0.9 |
| **Node total** | **6.97 of 8** |

What it means:

1. **Everything runs on one 8-core VM**, including the load generator. k6 alone takes about a quarter
   of the machine.
2. The API pods mostly run **below** their 500m limit. They are not stopped by their own limit, they
   wait for a free core (neighbours take it).
3. In SIS #2 each of 8 Python processes could use a full core. Here 8 pods × 0.5 = **at most 4 cores**
   for the API, and in practice ~3.
4. **Redis reached 0.94 core.** Redis runs commands on one thread, so ~1 core is its ceiling. It is the
   next wall after CPU.
5. **Wasted work (likely, not measured directly).** The client gives up after 0.5 s, but the server still
   finishes the request. Redis and Postgres stay busy with work nobody waits for, while "achieved" is
   tiny. This is a queue collapse: once the queue is longer than the timeout, almost everything fails.

**Conclusion:** the bottleneck is CPU, shared on one machine by the API, the data services and the load
generator. Adding pods on the same node adds competition, not capacity.

### 4.3 HPA is too slow for a sudden peak

Run A started at 20K/s on 1 pod. For ~4 minutes the HPA logged
`did not receive metrics for targeted pods` / `no metrics returned from resource metrics API`:
metrics-server could not get the CPU numbers from an overloaded node. Scaling happened only at the end
(1 → 2 → 4). Even Postgres's own probe timed out (`pg_isready timed out after 1s`).

Lesson: autoscaling needs **working metrics and time**. A step from 0 to full load must be handled by
pods that already run (`minReplicas` sized for the normal load), HPA is for slower changes.

### 4.4 Incidents found on the way

- **Data loss on restart (run 0).** Docker restarted overnight. Postgres and Kafka had no volume, so
  the tables and the topic were gone (`relation "post_counters" does not exist`), and the consumer was in
  CrashLoopBackOff. Fixed: PersistentVolumeClaim for both, `strategy: Recreate`. Checked by deleting
  the Postgres pod twice: the tables stayed.
- **Shallow readiness check.** During that incident `/health` (`SELECT 1`) still said "ready", so
  traffic went to pods that could not serve a single request. A better check would also touch the
  schema (for example, read one row from `post_counters`).

### 4.5 Memory

Kafka uses the most memory (445–477Mi). The node used 72–78% of ~4 GB during the test.
Memory was not the limit here, but it is why the cluster cannot get much bigger on this laptop.

### 4.6 Not checked

The Kafka producer is on the hot path: one batch call of 100 views sends up to 100 messages. Its CPU cost
was not separated from the rest. Next experiment: run B with `KAFKA_BOOTSTRAP=""` (Kafka off) and compare.

---

## 5. What would fix it

| Problem | Fix |
|---|---|
| load generator on the same node | run k6 on another machine |
| one node for everything | several nodes; data services on their own nodes |
| 0.5 core per Python process | request = limit = 1 core per pod (a Python process uses at most one core anyway) |
| Redis near 1 core | Redis Cluster (shard by post_id) |
| queue collapse | load shedding: answer `503` at once when the queue is full, instead of timing out after 0.5 s |
| HPA too slow | higher `minReplicas`; scale on requests/s (custom metric), not CPU only |
| many Kafka messages per batch | one message per batch call with all post ids |
| shallow readiness | readiness reads the real schema |

---

## 6. Honest limits

- One laptop (M2, Docker VM 8 CPU / ~4 GB). The numbers show **this** setup, not the design's ceiling.
- `kubectl top` is an average over ~15 s windows, so short peaks are not visible.
- Each run was done once. The trend (more pods → worse) is clear, the exact numbers are not stable.

---

## 7. How to reproduce

```bash
kind create cluster --config k8s/kind.yaml
docker build -t t7-app:1 . && kind load docker-image t7-app:1 --name t7
kubectl apply -f k8s/namespace.yaml
kubectl apply -f k8s/postgres.yaml -f k8s/redis.yaml -f k8s/kafka.yaml -f k8s/config.yaml
kubectl apply -f k8s/migrate.yaml
kubectl -n t7 wait --for=condition=complete job/migrate job/kafka-init --timeout=180s
kubectl apply -f k8s/rest-api.yaml -f k8s/workers.yaml -f k8s/hpa.yaml

# HPA needs metrics-server (on kind: with --kubelet-insecure-tls)

# load test
kubectl -n t7 create configmap k6-script --from-file=loadtest/increments.js
kubectl apply -f k8s/loadtest.yaml
kubectl -n t7 wait --for=condition=complete job/loadtest --timeout=300s
kubectl -n t7 logs job/loadtest | grep '^{'
```
