# SIS #4 — Scale-out and Resilience: Polls & Voting (T8)

**Student:** Alnur Kunbolov (`23B031111`)
**Topic:** T8. Polls & Voting (~3,000 peak voting RPS, 15,000–30,000 result reads/s, 100k active polls, p99 latency < 100 ms)
**Stack:** the Go service of SIS #2/#3 on Kubernetes 1.34 (kind, 3 nodes), HPA + metrics-server 0.8, Redis 7, Apache Kafka 4.1 (KRaft), PostgreSQL 16, Prometheus 3.5

> SIS #4 builds on the SIS #3 code (`../high load sis3`). The database work of SIS #3 (schema, indexes, partitions, replica, PgBouncer) is not repeated; its migrations are reused unchanged.

## Contents

1. [The assignment and where each part is](#1-the-assignment-and-where-each-part-is)
2. [Results](#2-results)
3. [Architecture](#3-architecture)
4. [How it was measured](#4-how-it-was-measured)
5. [Caching](#5-caching)
6. [Asynchronous processing with Kafka](#6-asynchronous-processing-with-kafka)
7. [Resilience patterns](#7-resilience-patterns)
8. [Kubernetes and horizontal pod autoscaling](#8-kubernetes-and-horizontal-pod-autoscaling)
9. [Bottleneck analysis](#9-bottleneck-analysis)
10. [Decisions and trade-offs](#10-decisions-and-trade-offs)
11. [Limitations](#11-limitations)
12. [Reproducing](#12-reproducing)

---

## 1. The Assignment and Where Each Part Is

> **SIS #4 — Scale-out and resilience.** Extend the service with caching, asynchronous processing (Kafka) and resilience patterns, deploy it to Kubernetes with horizontal pod autoscaling, run a load test and submit a bottleneck analysis.

| Requirement | What was done | Main evidence | Section | Files |
| :--- | :--- | :--- | :--- | :--- |
| Caching | L1 (1 s) + singleflight from SIS #2, now with **stale-if-error** (30 s), a **PostgreSQL read cache** (2 s) and a bounded janitor | E5: −84% to −89% of Redis poll reads, −13% to −18% API CPU per request | [5](#5-caching) | [`l1_cache.go`](internal/storage/l1_cache.go), [`poll_service.go`](internal/service/poll_service.go) |
| Asynchronous processing (Kafka) | Votes go Redis → Kafka → batch worker → PostgreSQL; **dead-letter topic**, **consumer-lag metric**, worker **HPA** | PostgreSQL down 30 s: users unaffected; 94,858 events of lag drained ≤ 10 s after recovery | [6](#6-asynchronous-processing-with-kafka) | [`kafka.go`](internal/kafkabus/kafka.go), [`cmd/worker`](cmd/worker/main.go) |
| Resilience patterns | Timeouts, circuit breakers, retry budget, bulkheads with load shedding, graceful degradation, connection caps, probes, graceful drain, PDB | Redis stalled 20 s: 0 failed requests, against 30,809 timeouts without the guards | [7](#7-resilience-patterns) | [`internal/resilience/`](internal/resilience), [`resilient.go`](internal/service/resilient.go) |
| Kubernetes + HPA | kind cluster, manifests for all components, HPA 2–6 pods on CPU 60%, worker HPA 1–3, Prometheus | E2: 3,600 → 30,000 req/s, 2 → 4 pods, read p99 ≤ 12.8 ms in every stage | [8](#8-kubernetes-and-horizontal-pod-autoscaling) | [`k8s/`](k8s) |
| Load test | Open-loop generator in the cluster, ramps up to 54,000 req/s, failure injection, 3 repeats of the capacity test | Every acknowledged vote was found in PostgreSQL after every run | [4](#4-how-it-was-measured), [8](#8-kubernetes-and-horizontal-pod-autoscaling) | [`cmd/loadtest`](cmd/loadtest/main.go), [`scripts/`](scripts) |
| Bottleneck analysis | 7 bottlenecks found and explained by a second measurement; 4 removed and measured again, 1 mitigated with a measured next step, 2 are limits of the lab setup | Table in §2 | [9](#9-bottleneck-analysis) | [`results/`](results) |

---

## 2. Results

| Question | Answer | Evidence |
| :--- | :--- | :--- |
| Does the service meet SIS #1 at its peak (3,000 votes/s + 15,000 reads/s)? | Yes, with 3 pods: read p99 6.1 ms, vote p99 20.5 ms (stage medians), every acknowledged vote stored | E2 stage 3 |
| …and at the upper bound (3,000 votes/s + 30,000 reads/s)? | Yes: 30,000 req/s with 4 pods, read p99 8.6 ms, vote p99 15.0 ms | E2 stage 5 |
| How far does it go here? | **≈ 42,000 req/s within the SLO** with 5 pods (read p99 23 ms, vote 31 ms); beyond that the shared host and the client's connection pool run out, not the service | E6, §9.7 |
| How fast does the HPA react? | 24–26 s from a load step to a new pod, almost all of it the metrics pipeline (15 s + 15 s); 2 → 4 pods and back to 2 | E2, §8.2 |
| One pod's capacity? | 12,600 req/s with read p99 4.7 ms at 1 CPU (median of 3 runs); the knee is CFS throttling | E1, §8.1 |
| What does the cache buy? | −84% (uniform) to −89% (Zipf) of Redis poll reads, −20% to −31% Redis CPU, −13% to −18% API CPU per request | E5, §5 |
| Redis stalls for 20 s? | **0 failed requests**; reads served degraded at p99 ~6 ms, votes fail fast with 503. Without the guards: 30,809 timeouts, p99 2 s | E4, §7 |
| Kafka down for 30 s? | Reads unaffected; votes 503 within one 5 s window and **not counted in Redis**; 0.9% client timeouts | E4, §6 |
| PostgreSQL down for 30 s? | Users unaffected (0 errors); lag 94,858 events, drained ≤ 10 s after recovery | E4, §6 |
| A pod killed / all pods replaced under load? | 2 / 1 failed requests out of 2.16 million | E4, §7 |
| Votes lost? | **None.** 23 runs, 14,327,614 acknowledged votes, all found in PostgreSQL with matching counters | every run |

### Bottlenecks found and what was done

| # | Bottleneck | Measured effect | Fix | After |
| ---: | :--- | :--- | :--- | :--- |
| 1 | Pod memory + unbounded connections | OOMKilled 4× at 9,000 req/s, cascade | `GOMEMLIMIT`, connection caps, Little's-law bulkheads | 0 errors to 14,400 req/s per pod; 28,800 req/s survived |
| 2 | Redis RDB forks under a 1-CPU limit | p99 spikes on all pods every ~60 s; ramp read p99 236 ms | AOF only, 2 CPUs, clean state per run | ramp read p99 25 ms |
| 3 | Circuit breaker opening on healthy Redis | 503s and degraded reads during scale-up | ratio-only rule (≥ 50% of ≥ 50 calls in 2 s) | no false opens from short stalls |
| 4 | CFS throttling at the pod's CPU limit | p99 4.7 → 31 ms past 12,600 req/s | HPA target 60%; `GOMAXPROCS=1` measured as next step | E1b: 21 ms at 16,200 req/s |
| 5 | Client / ingress connection pool | client sees ~1 s while the server sees 25 ms | sizing rule: connections ≥ req/s × round trip | explained |
| 6 | Connection-level load balancing | new pod got **0 requests**; HPA blind to it | `Connection: close` after 30 s | all pods loaded, read p99 at 30k: 38 → 8.6 ms |
| 7 | Shared host CPU; next: single Redis | served rate falls past 48,000 req/s | (hardware) — Redis Cluster by `{poll_id}` | ceiling of this lab |

---

## 3. Architecture

What SIS #4 added to the SIS #3 service is in **bold**.

```mermaid
flowchart LR
    lg["loadgen pod<br/>open loop, ≤ 400 connections<br/>(like an ingress upstream pool)"] --> svc{{"Service polls-api<br/>kube-proxy picks a pod<br/>per TCP connection"}}
    svc --> api1["polls-api pod<br/>1 CPU, 256 MiB"]
    svc --> api2["polls-api pod"]
    svc --> apin["… up to 6<br/><b>HPA: CPU 60%</b>"]
    api1 --> redis[("Redis<br/>who may vote, live counters")]
    api1 -- "VoteCast, acks=all" --> kafka[["Kafka<br/>votes-events · 6 partitions<br/><b>votes-events-dlq</b>"]]
    api1 -- "create / close,<br/><b>fallback reads</b>" --> pg[("PostgreSQL<br/>SIS #3 schema")]
    kafka --> worker["polls-worker<br/><b>HPA 1–3</b><br/>batch ≤ 2,000 / 500 ms"]
    worker -- W1 batch --> pg
    worker -. "<b>rejected rows</b>" .-> kafka
    prom["<b>Prometheus 5 s<br/>+ cAdvisor</b>"] -.-> api1
    prom -.-> worker
    ms["<b>metrics-server 15 s</b>"] -.-> hpa["<b>HPA</b>"] -.-> api1
```

Inside one API pod, a request passes these layers:

```mermaid
flowchart LR
    req[request] --> lim["<b>bulkhead of its class</b><br/>vote 64 · read 128 · write 64<br/>full for 20 ms → 503 + Retry-After"]
    lim --> dl["<b>deadline</b><br/>vote 2 s · read 500 ms"]
    dl --> l1{"L1 cache<br/>fresh ≤ 1 s"}
    l1 -- hit --> resp[response]
    l1 -- miss --> sf["singleflight:<br/>1 fetch per poll"]
    sf --> rg["<b>Redis guard</b><br/>timeout 100 ms (reads) / 250 ms (vote)<br/>breaker · 1 retry within a 10% budget"]
    rg -- "unavailable" --> st{"<b>L1 entry ≤ 30 s old?</b>"}
    st -- yes --> deg["<b>degraded answer</b><br/>has_voted unknown"]
    st -- no --> db["<b>PostgreSQL via db cache 2 s</b><br/>+ singleflight + bulkhead 8"]
    db --> deg
```

The vote path checks the **Kafka breaker before Redis**: while Kafka is known to be down, a vote is refused before Redis counts it, so the "counted but not published" case of SIS #3 §10 cannot be produced by an outage that is already known.

## 4. How It Was Measured

| Item | Setting |
| :--- | :--- |
| Host | Apple M1 Pro; Docker Desktop VM with **10 CPUs, 7.7 GiB** |
| Cluster | kind 0.30, Kubernetes 1.34: 1 control-plane + 2 worker nodes. All three are containers in the same VM, so every node reports 10 allocatable CPUs while **the real total is 10** |
| API pod | requests = limits = **1 CPU, 256 MiB** (Guaranteed QoS), `GOMEMLIMIT=200MiB`; Go 1.25 sets `GOMAXPROCS=2` from the 1-CPU limit |
| Dependencies | Redis 2 CPU limit (1 before §9.2), Kafka 2, PostgreSQL 2, worker 0.5 (not autoscaled, except the worker HPA) |
| Load generator | `cmd/loadtest` as a pod on the control-plane node, through the `polls-api` Service like any client. **Open loop**: requests start on schedule whether or not earlier ones finished, latency counts from the planned start (no coordinated omission). At most 400 connections, like the upstream pool of an ingress proxy |
| Workload | 1 vote per 5 reads (SIS #1: 3,000 votes/s with 15,000 reads/s), 1,000 polls with 5 options, a new user per vote; Zipf popularity in E5 |
| Client metrics | per kind every 5 s: served/s, 503, errors, p50/p95/p99/max. Tables give the **median of the 5 s windows** of a stage (the first one or two windows of a stage, the transition, are skipped) |
| Server metrics | Prometheus scrapes every pod every 5 s (`internal/obs`): requests, latency histograms, dependency calls and latency, breaker states, cache hits, shed requests, worker lag; cAdvisor gives CPU and **CPU throttling** of every container |
| Correctness | after every run the generator waits for the worker and checks that **every acknowledged vote is a row in PostgreSQL** and the counters match |
| Repeats | E1 (capacity) 3 runs, median per step. The other experiments are single runs (12-minute ramps; each has 100+ 5-second windows) |

- **p95 / p99:** 95% / 99% of the successful requests in the window finished within this time.
- **503:** the service answered "try again" on purpose (a full bulkhead or an open breaker). **Errors:** the client got no valid answer (timeout, connection error) or anything else.
- **Degraded:** a 200 answer marked `"degraded"`: Redis could not be used and the result came from a stale L1 entry or PostgreSQL.

---

## 5. Caching

| | |
| :--- | :--- |
| **Problem** | Every result read needs the poll (title, options, counters) and the caller's own vote. At 15,000–30,000 reads/s all of it would go to one single-threaded Redis |
| **Change** | Kept from SIS #2: L1 cache in every pod (1 s), singleflight. **SIS #4:** stale-if-error (an entry may be served up to 30 s old while Redis is unavailable), a separate 2 s cache for polls read from PostgreSQL, a janitor that deletes old entries (SIS #3 never did), hit/miss metrics, `-l1-ttl` to switch it off |
| **Gain** | E5: −84% to −89% of Redis poll reads, −20% to −31% Redis CPU, −13% to −18% API CPU per request, read p50 −31% (uniform) |
| **Price** | Counters up to 1 s old (SIS #1 allows 1–2 s); memory per pod; the caller's own vote is still read from Redis on every request |

### What is cached and what is not

| Data | Where | Freshness | Why |
| :--- | :--- | :--- | :--- |
| Poll + counters | L1 per pod | 1 s | SIS #1 allows results to be 1–2 s old |
| The same, when Redis is unavailable | L1 (stale) | ≤ 30 s, marked `degraded` | an old answer is better than none (§7) |
| Poll read from PostgreSQL | `db` cache per pod | 2 s | protects PostgreSQL when Redis is down: one query per poll per 2 s per pod instead of every read |
| Caller's own vote (`has_voted`) | **not cached** | exact | a user who just voted must see it; a cached "not voted" would invite a second vote attempt |
| Vote check | **not cached** | exact | the 1-vote rule is decided only by the Lua script in Redis |

### E5: L1 on and off

2 API pods fixed, 2,000 votes/s + 10,000 reads/s for 90 s, 1,000 polls, uniform or Zipf (s = 1.1) popularity.

| Popularity | L1 TTL | Read p50 / p99 ms | Vote p99 ms | L1 hit ratio | Redis get_poll calls/s | Redis CPU | API CPU (both pods) | API CPU per 1,000 req/s |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| uniform | 0 | 2.02 / 5.6 | 16.9 | 0.0% | 10,006 | 0.30 | 1.32 | 0.110 |
| uniform | 1s | 1.40 / 4.9 | 18.3 | 72.8% | 1,582 | 0.24 | 1.15 | 0.096 |
| zipf | 0 | 1.57 / 4.6 | 17.9 | 0.0% | 8,824 | 0.32 | 1.32 | 0.110 |
| zipf | 1s | 1.42 / 4.4 | 18.5 | 82.6% | 931 | 0.22 | 1.08 | 0.090 |

- **Hit ratio follows from the arithmetic, not from luck.** A pod sees 10,000 / 2 = 5,000 reads/s spread over 1,000 polls, i.e. 5 reads per poll per 1 s TTL: the first misses, the next 4 hit, so at most 80%. Measured: 72.8% (entries expire between reads). With Zipf popularity the hot polls get many reads per second and the ratio rises to 82.6%. At SIS #1 scale (100,000 active polls, 30,000 reads/s, 6 pods) a uniform load would give only 30,000 / 6 / 100,000 = 0.05 reads per poll per second per pod, and the L1 would hit almost never. **The L1 works because popularity is skewed**: it pays off for the polls that are read many times per second, which are also the ones that would make a Redis shard hot.
- **Redis CPU falls less than Redis calls** (−20% vs −84% uniform). A read still asks Redis for the caller's own vote (`HGET`), and votes still run the Lua script; the L1 removes only the heavier `MULTI / HGETALL ×2 / EXEC`.
- **Singleflight** collapses concurrent misses of the same poll: with the L1 off, Zipf reads made 8,824 Redis poll fetches/s for 10,000 reads/s (−12%), uniform reads 10,006 (no effect). It matters for hot polls, as designed in SIS #1.
- **What it buys at the limit:** Redis CPU per 1,000 req/s is 0.020 cores with the L1 and 0.025 without, so the single Redis would saturate at roughly 50,000 instead of 40,000 req/s (§9.7).
- Latency gain is small at this load (read p99 5.6 → 4.9 ms uniform), because Redis is far from saturated at 12,000 req/s: the cache is a capacity measure here, not a latency one.

---

## 6. Asynchronous Processing with Kafka

| | |
| :--- | :--- |
| **Problem** | A vote must be answered within 100 ms, but PostgreSQL stores only ~2,100 single-vote transactions/s (SIS #3 §7), less than the 3,000 votes/s peak |
| **Change** | Kept from SIS #3: the API answers once Redis has counted the vote **and** Kafka has stored the event (`acks=all`); `polls-worker` writes batches of up to 2,000 every 500 ms. **SIS #4:** consumer-lag metric, dead-letter topic, worker metrics and HPA, startup that waits for its dependencies, and the Kafka breaker checked *before* Redis counts a vote |
| **Gain** | PostgreSQL is not on the request path: stopping it for 30 s at 3,000 votes/s left the users unaffected (E4) |
| **Price** | A vote reaches PostgreSQL 0.5–1 s after the answer (2.6 s at 9,000 votes/s, §9.7); one more system to run; Kafka is the second-largest CPU user per vote |

Delivery stays at-least-once end to end, as in SIS #3. The API answers only after `acks=all`; the worker commits offsets only after PostgreSQL has the batch; `ON CONFLICT DO NOTHING` absorbs duplicates. Every load test of SIS #4 checks this at the end: **in all 23 runs, every acknowledged vote was a row in PostgreSQL** and the counters matched (14,327,614 votes in total).

### PostgreSQL down for 30 s (E4)

| | During the outage | After |
| :--- | :--- | :--- |
| Votes answered | 119,985 of 119,985 (0 503, 0 errors), p99 ≤ 24 ms | — |
| Reads | 599,945 of 599,945, p99 ≤ 6 ms | — |
| Worker | could not write; Kafka kept the events: lag 1,100 → **94,858** (= 31.6 s × 3,000 votes/s) | lag back below one batch (623) **≤ 10 s** after PostgreSQL was ready |
| Votes in PostgreSQL after the run | | 359,975 = all acknowledged |

This is the reason for the queue. Kafka absorbs the outage as lag, and the worker drains it at its batch rate (~9,000 votes/s, §9.7), about 3× the arrival rate.

### Kafka down for 30 s (E4)

![Kafka](results/charts/e4_kafka_down.png)

- **Reads did not notice** (675,000 served, p99 ≤ 6.9 ms): reads do not touch Kafka, and votes waiting for it cannot take their slots (separate bulkheads).
- **Votes failed fast.** Within one 5 s window the Kafka breaker had opened on every pod, and from then on votes got an immediate **503** (`Retry-After: 1`) without waiting for Kafka, 115,389 in total. Because the breaker is checked before the Lua script, these votes were **not counted in Redis**. A client can retry them later without leaving a counted-but-unstored vote behind (the SIS #3 dual-write gap).
- **1,152 votes (0.9% of the window) timed out on the client** instead: those in flight when Kafka went away, and a steady ~38/s afterwards. The steady part did not stop when the breaker opened. The likely cause is that the producer waits for broker metadata longer than the record timeout when the broker's DNS name does not resolve at all (the StatefulSet pod is gone); this was not isolated.
- **Recovery:** Kafka was ready 35 s after it was stopped; votes were fully back 10 s later (half-open probes, then the producer's reconnect). The worker lag stayed below 1,700 events: there was nothing new to consume.

### Dead-letter topic

A vote that PostgreSQL rejects permanently (SQLSTATE class 22 or 23, for example a poll that does not exist) is isolated by halving the batch (SIS #3) and is now **published to `votes-events-dlq`** with the error in a record header, instead of only being logged. It is counted in `polls_worker_votes_total{result="dead_lettered"}`. No load test produced such a row, which is expected: the API only publishes votes that Redis accepted.

### Why the worker scales on CPU, and only to 3

Consumer lag is the right signal and is exported (`polls_worker_consumer_lag`), but the HPA can only use it through an external-metrics adapter (KEDA or prometheus-adapter), which was not installed. CPU is a weak proxy: the worker spends most of its time waiting for PostgreSQL (0.06–0.18 CPU in E6). More workers would not make PostgreSQL faster either, since all of them update the same counter rows. The topic has 6 partitions, so up to 6 workers could consume; one already kept up with 8,900 votes/s in E6, 3× the SIS #1 peak.

---

## 7. Resilience Patterns

| | |
| :--- | :--- |
| **Problem** | SIS #3 had none of these: a slow Redis held every request for up to 3 s (the go-redis default), a Kafka outage still counted votes in Redis, and nothing limited how much work a pod accepted |
| **Change** | 14 patterns, listed below, each with its number and the measurement it rests on |
| **Gain** | Redis stalled for 20 s at 18,000 req/s: **0 failed requests** with the guards, against **30,809 timeouts** without them (E4) |
| **Price** | Degraded answers (`has_voted` unknown, counters up to 30 s old) and 503s that a client has to retry |

### Patterns and where they are

| Pattern | Setting | Why this value | Code |
| :--- | :--- | :--- | :--- |
| **Timeout per dependency call** | Redis reads 100 ms, vote script 250 ms, Kafka ack 1 s, PostgreSQL 500 ms | Redis p99 inside a healthy pod is 1–20 ms (E1); 100 ms is the whole SIS #1 budget, so a call that takes longer has already failed the user. `ContextTimeoutEnabled` was added to the Redis client: by default go-redis ignores the caller's deadline and waits up to 3 s | [`resilient.go`](internal/service/resilient.go), [`redisstore/store.go`](internal/redisstore/store.go) |
| **Request deadline** | vote 2 s, read 500 ms | Bounds the total of all calls, retries included | [`restserver/server.go`](internal/transport/restserver/server.go) |
| **Circuit breaker** (Redis, Kafka, PostgreSQL) | opens at ≥ 50% failures of ≥ 50 calls in a 2 s window; 2 s cool-down, 3 probes | A dependency that is down costs microseconds instead of a timeout, and gets room to recover. Only failures of the dependency count ("not found" never opens it). The first version also opened after 10 consecutive failures and tripped on healthy Redis (§9.3) | [`breaker.go`](internal/resilience/breaker.go) |
| **Retry with jitter and a retry budget** | idempotent Redis reads only: 1 retry, 0–10 ms full jitter, at most 10% of calls | Retries at two layers multiply; the client already retries votes with its idempotency key. The budget keeps a slow Redis from receiving more than 1.1× its normal load from retries | [`retry.go`](internal/resilience/retry.go) |
| **Bulkhead + load shedding** | per pod: 128 reads, 64 votes, 64 create/close in flight; a request waits ≤ 20 ms for a slot, then **503 + `Retry-After: 1`** | Little's law: one pod serves ~14,000 req/s (E1), so 192 slots mean ≤ 14 ms of queueing inside the pod. Separate classes keep a read flood from taking the slots of votes | [`bulkhead.go`](internal/resilience/bulkhead.go) |
| **Graceful degradation** | Redis unavailable → stale L1 (≤ 30 s) → PostgreSQL (2 s cache, singleflight, 8 concurrent per pod) → 503 | Results may be 1–2 s old by SIS #1, so a slightly older answer is better than none. The caller's own vote is not looked up then: it would make every read an exact query on the primary | [`poll_service.go`](internal/service/poll_service.go) |
| **Fail before side effects** | vote refused before Redis while the Kafka breaker is open | Avoids counting votes that cannot be published | [`poll_service.go`](internal/service/poll_service.go) |
| **Connection cap + memory limit** | ≤ 2,048 connections per pod, `GOMEMLIMIT=200MiB` of a 256 MiB limit | Without them, one pod was OOMKilled 4 times in E0 (§9.1) | [`cmd/server`](cmd/server/main.go), [`api.yaml`](k8s/app/api.yaml) |
| **Connection recycling** | `Connection: close` after 30 s (+0–20% jitter) | kube-proxy balances connections, not requests: without it, new pods get almost no traffic from existing keep-alive connections (E3) | [`restserver/server.go`](internal/transport/restserver/server.go) |
| **Probes that do not cascade** | readiness = "not draining"; liveness `/healthz` with 3 s timeout × 3 | Readiness does not check Redis or Kafka: they are shared, so a failed check would remove **all** pods at once and turn a degraded service into no service. A strict liveness probe restarts busy pods and moves their load to the others | [`api.yaml`](k8s/app/api.yaml) |
| **Graceful shutdown** | SIGTERM → `/readyz` fails → 5 s drain → stop accepting → finish in-flight (≤ 10 s) | Endpoints are removed asynchronously; a pod that closes at once loses requests already routed to it (E4 pod kill vs rolling restart) | [`cmd/server`](cmd/server/main.go) |
| **PodDisruptionBudget, spread, rollout** | `minAvailable: 1`, spread over both nodes, `maxUnavailable: 0` | A node drain or a rollout never removes all capacity at once | [`api.yaml`](k8s/app/api.yaml) |
| **Dead-letter topic** | `votes-events-dlq` with the error in a header | A vote PostgreSQL rejects permanently is kept for inspection instead of only being logged (SIS #3 limitation) | [`cmd/worker`](cmd/worker/main.go), [`sink.go`](internal/pgstore/sink.go) |
| **Startup waits for dependencies** | capped exponential backoff, ≤ 2 min | Replaces a crash loop whose restart delay grows to minutes | [`startup.go`](internal/resilience/startup.go) |


### Failure injection (E4)

3 API pods fixed (HPA off), the SIS #1 peak of 3,000 votes/s + 15,000 reads/s for 120 s, the fault at t = 30 s. Overload: 1 pod offered 28,800 req/s, 2× its E1 capacity. "Fault window" runs from the first to the last event, plus 5 s.

| Scenario | Fault window | Reads 200 / degraded / 503 / errors | Votes 200 / 503 / errors | Read p99 in fault (max of 5 s) | Vote p99 in fault | Recovered after fault end |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| kafka_down | 36 s | 674,980 / 0 / 0 / 0 | 18,430 / 115,389 / 1,152 | 6.9 ms | 72.6 ms | 10 s |
| overload_noshed | 60 s | 1,369,550 / 1,284,946 / 0 / 120,476 | 38,395 / 259,599 / 0 | 491.1 ms | 643.0 ms | ≤ 5 s |
| overload_shed | 60 s | 764,520 / 682,519 / 620,414 / 105,086 | 28,140 / 269,868 / 0 | 417.7 ms | 525.0 ms | ≤ 5 s |
| pod_kill | 0 s | 75,020 / 0 / 0 / 0 | 15,000 / 0 / 0 | 6.1 ms | 20.2 ms | 6 s |
| postgres_down | 32 s | 599,945 / 0 / 0 / 0 | 119,985 / 0 / 0 | 6.0 ms | 24.3 ms | 18 s |
| redis_hang | 20 s | 447,195 / 321,439 / 0 / 2,817 | 25,165 / 64,834 / 0 | 418.1 ms | 17.1 ms | ≤ 5 s |
| redis_hang_noguard | 20 s | 126,535 / 59,804 / 0 / 244,468 | 13,350 / 30,686 / 26,973 | 2002.2 ms | 20.7 ms | 6 s |
| rolling_restart | 3 s | 149,970 / 0 / 0 / 0 | 29,995 / 0 / 0 | 6.0 ms | 18.2 ms | 8 s |

#### Redis stalls for 20 s: guards on vs off

| During the 20 s stall | Guards on | Guards off (`-guards=false`, no bulkheads, no deadlines) |
| :--- | ---: | ---: |
| Reads answered | 447,195 (321,439 of them degraded) | 126,535 |
| Reads that failed or could not be sent | 0 failed; 2,817 not sent (generator backlog in the first window) | **244,468** |
| Read p99 (worst 5 s window) | 418 ms (first window), then **6–7 ms** | **2,002 ms** (= the client timeout) |
| Votes | 64,834 × 503 (immediate, no wait for Redis), 0 errors | 30,686 × 503, **26,973 errors/timeouts** |
| Back to normal after Redis returned | ≤ 5 s | 6 s |

![Redis guarded](results/charts/e4_redis_hang.png)
![Redis unguarded](results/charts/e4_redis_hang_noguard.png)

- **With guards** the first Redis calls time out after 100 ms (reads) or 250 ms (votes). Within the first 5 s window the breaker opens on every pod, and from then on no request waits for Redis at all. Reads are answered from the stale L1 entries (≤ 30 s old, marked `"degraded": "l1_stale"`) at the normal p99 of ~6 ms, and votes get an immediate 503. The worst window (418 ms) is the transition, before the breakers opened.
- **Without guards** every request waits for Redis until the client gives up after 2 s. Each waiting request holds a connection, so the generator's pool fills and 235,000 more requests could not even be sent ("missed"). The service's degradation code is still there, but it only runs once an error comes back, after the client has already left.
- Recovery after Redis returned took about the same time in both cases (≤ 5 s vs 6 s): with guards it is one cool-down (2 s) plus the probes. In both cases no acknowledged vote was lost.

#### Pod failures and rollouts

| | Requests in the run | Failed | Note |
| :--- | ---: | ---: | :--- |
| One pod killed with SIGKILL (no drain) | 2,160,104 | **2** (`server closed idle connection`) | its connections broke; kube-proxy removed the endpoint; the Deployment started a replacement |
| All 3 pods replaced (rolling restart) | 2,160,089 | **1** (`EOF`) | `maxUnavailable: 0`, readiness turned off 5 s before the server stops accepting, in-flight requests finished |

The rolling restart replaced all three pods within ~10 s (old pods served until t = 39 s, new ones from t = 44 s) with one failed request out of 2.16 million. A kill without drain cost only 2, because at 5,000 req/s per pod only the few requests in flight on the killed pod's connections are lost, and the client reconnects to a live pod at once. (Clients that do not retry a POST on a broken connection, as here, see exactly those.)

#### Overload: one pod at 2× its capacity

| 60 s at 28,800 req/s offered, 1 pod | Load shedding on | Off (no bulkheads) |
| :--- | ---: | ---: |
| Reads answered per second | 11,866 | 21,925 |
| Reads answered degraded | 672,496 | 1,270,903 |
| Reads shed (503) | 620,414 | 0 |
| Votes answered per second / 503 | 327 / 267,862 | 503 / 256,138 |
| Vote p99 (median of 5 s windows) | ~450 ms | ~520 ms |
| Pod restarts, errors | **0, 0** | **0, 0** |

This experiment did **not** go as designed, and the reason is instructive:

1. **The circuit breaker became the real load shedder in both runs.** With its CPU saturated, the pod could not finish Redis calls within 100 ms, so the Redis breaker opened (in 9–10 of 28 samples). Votes then got 503s, and reads were answered from the stale L1 without touching Redis. A degraded read costs almost nothing, so the pod could answer many more of them.
2. **The fixed read bulkhead was sized for the normal service time** (Little's law with ~14 ms per request). In degraded mode the service time collapses, but the limit of 128 did not adapt. It rejected 620,414 reads that the pod could have answered from memory, so without shedding the pod served 85% more reads. Shedding still lowered the vote tail (~450 vs ~520 ms).
3. **The real gain is against E0.** In E0 one pod was killed by OOM at **9,000 req/s**. Here one pod received **28,800 req/s** for a minute and kept answering, with no restart and no error. The memory and connection limits, `GOMEMLIMIT`, the breaker and the cheap degraded path did that together.

**Consequence.** A fixed concurrency limit is right while the cost per request is stable. A service with a cheap degraded mode needs an *adaptive* limit, one that follows the measured latency (for example an AIMD or gradient concurrency limiter), or a much higher read limit. Not implemented; see §11.

---

## 8. Kubernetes and Horizontal Pod Autoscaling

### What is deployed

| Object | Kind | Replicas | CPU request / limit | Memory | Notes |
| :--- | :--- | ---: | :--- | :--- | :--- |
| `polls-api` | Deployment + **HPA** + PDB | 2–6 | 1 / 1 | 256 Mi | `GOMEMLIMIT=200MiB`; spread over both worker nodes; rolling update with `maxUnavailable: 0` |
| `polls-worker` | Deployment + **HPA** | 1–3 | 0.25 / 0.5 | 128 Mi | `/metrics` with consumer lag, `/healthz` |
| `redis` | StatefulSet + PVC | 1 | 1 / 2 | 1 Gi | AOF `everysec`, **no RDB snapshots**, `noeviction`, maxmemory 800 MB |
| `kafka` | StatefulSet + PVC | 1 | 0.5 / 2 | 1 Gi | KRaft, `votes-events` with 6 partitions, `votes-events-dlq`, 30 min retention |
| `postgres` | StatefulSet + PVC | 1 | 0.5 / 2 | 1 Gi | SIS #3 migrations 000–003 from a ConfigMap |
| `prometheus` | Deployment | 1 | 0.2 / 1 | 768 Mi | on the control-plane node; scrapes pods and cAdvisor every 5 s |
| `metrics-server` | Deployment (kube-system) | 1 | — | — | official v0.8.0 manifest + `--kubelet-insecure-tls` (kind) |

Files: [`k8s/app/api.yaml`](k8s/app/api.yaml) (API, worker, both HPAs, PDB), [`k8s/app/data.yaml`](k8s/app/data.yaml) (Redis, Kafka, PostgreSQL), [`k8s/observability/prometheus.yaml`](k8s/observability/prometheus.yaml), [`k8s/metrics-server/`](k8s/metrics-server), [`k8s/kind-config.yaml`](k8s/kind-config.yaml), [`Dockerfile`](Dockerfile) (`FROM scratch`, the three static binaries).

### 8.1 Capacity of one pod (E1), the input of the HPA settings

One API pod (1 CPU), HPA off, load rising in 30 s steps at 1 vote per 5 reads. **Median of 3 runs**; every run started from empty Redis and PostgreSQL.

| Offered req/s | Served req/s | 503 (sum) | Errors (sum) | API CPU (cores) | Throttled periods | Read p50 ms | Read p99 ms | Vote p99 ms |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1,800 | 1,800 | 0 | 0 | 0.29 | 14% | 2.52 | 5.6 | 9.4 |
| 3,600 | 3,600 | 0 | 0 | 0.43 | 0% | 2.02 | 5.1 | 8.4 |
| 5,400 | 5,400 | 0 | 0 | 0.52 | 0% | 1.89 | 4.8 | 10.2 |
| 7,200 | 7,201 | 0 | 0 | 0.64 | 0% | 1.73 | 4.7 | 14.6 |
| 9,000 | 9,000 | 0 | 0 | 0.74 | 0% | 1.62 | 4.4 | 16.1 |
| 10,800 | 10,800 | 0 | 0 | 0.86 | 0% | 1.60 | 4.7 | 17.8 |
| 12,600 | 12,600 | 0 | 0 | 0.95 | 5% | 1.53 | 4.7 | 20.5 |
| 14,400 | 14,400 | 0 | 0 | 1.00 | 46% | 1.98 | 31.4 | 34.8 |
| 16,200 | 15,214 | 23,975 | 0 | 1.00 | 100% | 39.88 | 78.0 | 78.5 |
| 18,000 | 14,806 | 46,491 | 33,540 | 1.00 | 100% | 273.46 | 314.7 | 311.6 |

![E1](results/charts/e1_capacity.png)

- **CPU grows almost linearly**: about 0.065 cores per 1,000 req/s above a base of ~0.2 cores.
- **Latency is flat up to 12,600 req/s** (read p99 4.4–5.6 ms, 0.95 CPU). At 14,400 req/s the pod hits its 1-CPU limit: 46% of the 100 ms CFS periods are throttled and p99 jumps to 31 ms. One step further the bulkheads start shedding (503), and beyond that the client's connection pool overflows (errors).
- **What a 60% target means here.** 0.6 CPU is reached at about 6,600 req/s. A pod at the target can therefore take **1.9× its load** (up to 12,600 req/s) with no change in latency while the HPA reacts. The SIS #1 ramp doubles traffic in steps, so a higher target (80% = ~9,800 req/s, only 1.3× headroom) would saturate pods during every step.
- **maxReplicas 6** comes from the other side: E6 (§9.7) shows that past 5–6 pods the 10 shared CPUs, not the number of pods, set the limit: the 6th pod added no throughput.

### 8.2 The HPA under a ramp (E2)

3,600 → 9,000 → 18,000 (SIS #1 peak) → 24,000 → 30,000 req/s (SIS #1 upper read bound), then down to 6,000 and 3,600. HPA 2–6 pods, connections recycled after 30 s.

| Stage | Offered req/s | Served req/s | 503 | Errors | Pods (end of stage) | HPA CPU % | Read p50 / p99 ms | Vote p50 / p99 ms | CPU: API / Redis / Kafka / loadgen / all |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 3,600 | 3,600 | 0 | 0 | 2 | 23 | 1.88 / 4.2 | 3.62 / 11.9 | 0.39 / 0.11 / 0.47 / 0.30 / 1.39 |
| 2 | 9,000 | 9,000 | 0 | 0 | 2 | 51 | 1.53 / 3.8 | 2.35 / 16.5 | 0.93 / 0.21 / 0.70 / 0.67 / 2.79 |
| 3 | 18,000 | 17,966 | 1,766 | 870 | 3 | 59 | 1.51 / 6.1 | 2.19 / 20.5 | 1.60 / 0.38 / 0.96 / 1.14 / 4.51 |
| 4 | 24,000 | 23,819 | 64 | 19,873 | 4 | 59 | 1.69 / 12.8 | 2.70 / 21.1 | 2.26 / 0.50 / 1.07 / 1.48 / 5.90 |
| 5 | 30,000 | 30,000 | 0 | 0 | 4 | 65 | 1.75 / 8.6 | 2.79 / 15.0 | 2.50 / 0.57 / 1.14 / 1.66 / 6.51 |
| 6 | 6,000 | 6,000 | 0 | 2 | 3 | 27 | 1.67 / 3.9 | 2.95 / 12.2 | 1.31 / 0.28 / 0.74 / 0.74 / 3.39 |
| 7 | 3,600 | 3,600 | 0 | 0 | 2 | 29 | 2.10 / 4.2 | 3.59 / 7.4 | 0.75 / 0.14 / 0.51 / 0.39 / 1.97 |

![E2](results/charts/e2_hpa.png)

**Scale events.**

| Load step at | Step | HPA decision | Seconds | Pods |
| ---: | :--- | ---: | ---: | :--- |
| t = 150 s | 9,000 → 18,000 | t = 174 s | 24 | 2 → 3 |
| t = 240 s | 18,000 → 24,000 | t = 266 s | 26 | 3 → 4 |
| t = 360 s | 24,000 → 30,000 | none | — | stays 4 (CPU 65%) |
| t = 480 s | 30,000 → 6,000 | t = 553 s | 73 | 4 → 3 → 2 by t = 594 s |

- **Reaction time 24–26 s** = up to 15 s until metrics-server has a new CPU sample (its resolution) + up to 15 s until the HPA controller's next sync + the 1–2 s for a Go pod to start and pass `/readyz`. The pod start is negligible here; the metrics pipeline is the delay. During those seconds the existing pods carried the extra load inside their 1.9× headroom: read p99 stayed at 6–13 ms in the stage medians.
- **No 5th pod at 30,000 req/s.** 4 pods ran at 65% against a 60% target. The HPA ignores deviations within ±10% (its default tolerance), so 54–66% means "no change". This is intended: it prevents flapping. The pods served 7,500 req/s each, still below the 12,600 req/s of E1.
- **Scale-down took 73 s** for the first pod: 60 s stabilization window + one sync, then one pod per 15–30 s, as configured.
- **Correctness:** 1,699,188 votes acknowledged, 1,699,188 rows in PostgreSQL, counters equal.

**What failed.** Over 12 minutes and 10.2 million requests: 0 failed reads, 2 failed votes (`EOF` on a connection closed while a pod was removed at t = 555 s), 1,830 votes answered 503, and 20,743 reads "missed" (not sent because the generator already had 4,000 requests in flight). The 503s and misses come from three ~1 s windows; §9.5 shows that most of that waiting happened in the client's connection pool, not in the service.

### 8.3 Graceful scale-down and rollout

A pod being removed gets SIGTERM; it then fails `/readyz` for 5 s while still serving, so kube-proxy stops sending new connections before the pod stops accepting them. Measured in E4 (§7): replacing all 3 pods under the SIS #1 peak load failed 1 request out of 2.16 million; killing one pod without a drain failed 2.

---

## 9. Bottleneck Analysis

Each bottleneck below was found in a measurement, explained with a second, independent measurement (server-side metrics, cAdvisor, Redis `INFO`), and where possible removed and measured again. They are listed in the order they were met; the order is also the order in which a real deployment of this service would hit them.

| # | Bottleneck | Symptom | Proven by | Fix | After |
| ---: | :--- | :--- | :--- | :--- | :--- |
| 9.1 | Pod memory and unbounded connections | OOMKilled 4×, cascade at 9,000 req/s | `lastState: OOMKilled`, exit 137 | `GOMEMLIMIT`, connection caps, Little's-law bulkheads | 0 errors to 14,400 req/s on one pod |
| 9.2 | Redis persistence forks under a 1-CPU limit | p99 spikes to ~250 ms every ~60 s on **all** pods | Redis p99 = server p99; 84 forks; Redis throttled up to 33% | no RDB snapshots, Redis limit 2 CPUs | E2 read p99 236 → 25 ms |
| 9.3 | Circuit breaker too sensitive | Breaker opened on healthy Redis, 503s and degraded reads | breaker transitions vs. Redis latency | ratio-only rule | no false opens in E2 |
| 9.4 | CPU limit (CFS throttling) of the API pod | p99 4.7 → 31 ms between 12,600 and 14,400 req/s | 46% throttled periods | HPA keeps pods at 60% | — (E1b: 21 ms at 16,200) |
| 9.5 | Connection pool of the client / ingress | ~1 s stalls seen by the client, 25–100 ms in the server | client p99 vs. server p99 | sizing rule: connections ≥ req/s × round trip | explained, not removed |
| 9.6 | Connection-level load balancing | new pods get little traffic | per-pod req/s (E3) | `Connection: close` after 30 s | all pods loaded; read p99 at 30k: 38 → 8.6 ms |
| 9.7 | The shared host (10 CPUs) and the single Redis/Kafka | served rate falls past 48,000 req/s while server p99 < 35 ms | cAdvisor CPU of every container (E6) | — | the ceiling of this lab |

### 9.1 Memory and connections of one pod (E0 → E1)

| | E0: first capacity sweep | E1: after the fix |
| :--- | :--- | :--- |
| Memory limit / `GOMEMLIMIT` | 128 MiB / none | 256 MiB / 200 MiB |
| Connections | unlimited on both sides | client ≤ 400, server ≤ 2,048 |
| Bulkheads per pod | 512 reads + 256 votes | 128 reads + 64 votes |
| Liveness probe timeout | 1 s | 3 s |
| Result at 9,000 req/s | **OOMKilled** (4 restarts in the run); 30,138 failed votes and 147,369 failed reads in that 30 s step; 0 requests served at 10,800 req/s | 0 errors, read p99 4.4 ms |

**Chain of events** ([`results/e0_capacity_oom/`](results/e0_capacity_oom)). Near 9,000 req/s a short slowdown made the client open more connections: Go's HTTP client dials a new one whenever all existing ones are busy. Each connection costs the server a goroutine and its buffers, and with 768 handler slots allowed, the requests in flight kept their memory too. The pod passed 128 MiB and was killed. Its clients then reconnected all at once to the restarted pod, which pushed it over again. Meanwhile the overloaded pod could not finish Redis calls within 100 ms, so its Redis breaker opened although Redis was healthy (4,203 degraded reads in the same step). It was **a cascade started by memory, not by CPU**.

**Why each part of the fix matters.** `GOMEMLIMIT` makes the Go GC work harder *before* the kernel limit instead of being killed at it. The connection caps bound the per-connection memory. The smaller bulkheads (Little's law: 14,000 req/s × 14 ms ≈ 192 requests in flight) bound the in-flight memory and turn the excess into a cheap 503. The longer liveness timeout keeps a pod that is busy, but alive, from being restarted. After the fix the same sweep had no error up to 14,400 req/s (§8.1).

### 9.2 Redis persistence forks (E2 before → after)

The first full HPA ramp ([`results/e2_hpa_rdb/`](results/e2_hpa_rdb)) had p99 spikes of 200–1,000 ms every 60–90 s, and its overall read p99 was 236 ms.

**Locating it.** During each spike the API pods were *not* throttled (≤ 5% of periods) and not saturated, but the Redis latency measured by every pod rose from ~5 ms to ~55 ms **at the same time**, and the server-side p99 rose by the same amount. One shared component on the request path was slow for everyone: Redis.

**Explaining it.** `INFO` on Redis showed `total_forks: 84`: 61 RDB snapshots and 23 AOF rewrites. The `redis` image keeps the default `save 3600 1 300 100 60 10000` (a snapshot after 10,000 changes in 60 s) even with AOF on, so at 5,000 votes/s it forked a ~400 MB process about every minute. The fork child then competes with Redis's main thread for the container's 1-CPU quota: cAdvisor showed the Redis container throttled in 13–33% of periods exactly in those windows. A second, separate problem was found at the same time: `used_memory` had reached the 400 MB `maxmemory` with `noeviction`, because voters of earlier runs were never removed, so writes were about to fail.

**Fix.** `--save ""` (AOF `everysec` is the durability mechanism, as designed in SIS #3; snapshots added nothing but forks), a 2-CPU limit for Redis so that an AOF rewrite child has its own core, maxmemory 800 MB, and every experiment now starts from an empty Redis and PostgreSQL ([`scripts/lib.sh`](scripts/lib.sh) `reset_state`). The SIS #3 compose file has the same default; it may explain part of the run-to-run variance noted there (not tested).

| E2 ramp | Before (RDB on, 1 CPU) | After |
| :--- | ---: | ---: |
| Read p99 over the whole run | 235.9 ms | **25.4 ms** |
| Vote p99 over the whole run | 259.5 ms | **42.6 ms** |
| Vote p95 | 95.7 ms | 10.0 ms |
| Reads not sent (generator backlog) | 113,304 | 20,743 |
| Degraded reads | 31,170 | 6,715 |
| Redis forks during the run | 84 in the session (61 RDB) | 24 (AOF rewrites only, 0 RDB) |
| Read p99 at 30,000 req/s (stage median) | 30.1 ms | 8.6 ms |

![E2 before the Redis fix](results/charts/e2_hpa_rdb.png)

The 3 capacity runs taken after the fix also agree much better with each other (served rate within 1% at every step) than the ones taken before it.

### 9.3 A circuit breaker that tripped on a healthy dependency

The breaker originally also opened after **10 consecutive failures**. In the first HPA ramp it opened 4 times on Redis, while Redis itself was fine, and each time served up to 2,360 degraded reads/s and rejected ~570 votes/s for several seconds. (That run's files were later overwritten; these numbers are from its Prometheus export at the time.)

At 5,000 Redis calls per second per pod, 10 consecutive failures are **2 ms** of failures. Any stall of the pod itself (a new pod starting, a GC pause, CPU throttling) times out every concurrent Redis call at once, which is more than enough. The breaker then turned a 100 ms hiccup into seconds of errors: the "protection" was the cause of the outage.

The fix ([`breaker.go`](internal/resilience/breaker.go)) opens only on a failure *ratio*: ≥ 50% of ≥ 50 calls in a 2 s window. A real outage still opens it in a fraction of a second (in E4 every pod had opened it within the first 5 s window of a Redis stall), while a 100 ms stall fails about 5% of a window and does not. A unit test reproduces both cases (`TestShortStallDoesNotOpenTheBreaker`, `TestOpenBreakerFailsFastInsteadOfWaitingForTimeouts`). In the E2 run after the fix the Redis breaker opened once, for one 5 s sample at t = 240 s, during one of the stalls of §9.5.

---

### 9.4 The CPU limit of a pod (E1 vs E1b)

Between 12,600 and 14,400 req/s one pod's read p99 jumps from 4.7 to 31 ms while its CPU only goes from 0.95 to 1.00. The cause is **CFS throttling**: Go 1.25 sets `GOMAXPROCS=2` for a 1-CPU limit, so two threads can use the 100 ms quota in 50 ms, and then the whole process waits for the next period. cAdvisor shows 5% throttled periods at 12,600 req/s and 46% at 14,400.

The HPA target keeps pods far from this point in normal operation (60% CPU ≈ 6,600 req/s per pod). Setting `GOMAXPROCS=1` removes the cause, and was measured with 3 runs as well:

| Offered req/s | CPU, GOMAXPROCS 2 / 1 | Throttled, 2 / 1 | Read p99 ms, 2 / 1 | Vote p99 ms, 2 / 1 | 503, 2 / 1 |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1,800 | 0.29 / 0.24 | 14% / 11% | 5.6 / 5.1 | 9.4 / 9.0 | 0 / 0 |
| 3,600 | 0.43 / 0.33 | 0% / 0% | 5.1 / 4.9 | 8.4 / 10.2 | 0 / 0 |
| 5,400 | 0.52 / 0.41 | 0% / 0% | 4.8 / 6.0 | 10.2 / 12.4 | 0 / 0 |
| 7,200 | 0.64 / 0.51 | 0% / 0% | 4.7 / 5.2 | 14.6 / 15.1 | 0 / 0 |
| 9,000 | 0.74 / 0.61 | 0% / 0% | 4.4 / 5.2 | 16.1 / 15.6 | 0 / 0 |
| 10,800 | 0.86 / 0.73 | 0% / 0% | 4.7 / 7.5 | 17.8 / 23.2 | 0 / 1,069 |
| 12,600 | 0.95 / 0.80 | 5% / 1% | 4.7 / 6.0 | 20.5 / 22.5 | 0 / 193 |
| 14,400 | 1.00 / 0.86 | 46% / 1% | 31.4 / 16.4 | 34.8 / 24.5 | 0 / 1,296 |
| 16,200 | 1.00 / 0.94 | 100% / 1% | 78.0 / 21.2 | 78.5 / 26.3 | 23,975 / 45 |
| 18,000 | 1.00 / 0.99 | 100% / 10% | 314.7 / 304.4 | 311.6 / 302.2 | 46,491 / 1,119 |

With one thread the process can never exceed its quota, so throttling disappears (≤ 1% of periods up to 16,200 req/s), and **CPU per request drops by 18%** (0.61 vs 0.74 cores at 9,000 req/s): fewer threads mean less scheduling and less work-stealing between them. One pod then keeps read p99 at 21 ms up to 16,200 req/s, where the default had already started shedding. The price is that a single thread runs the network poller, the GC and every handler: a short burst cannot be absorbed by a second thread, which shows as more small groups of 503s at medium load (1,069 at 10,800 req/s vs 0) and a slightly higher vote p99 there (23 vs 18 ms).

**Decision.** The ramps E2–E6 were run with the default, and the manifest keeps the default so that it matches the measurements. On this evidence `GOMAXPROCS=1` (or a 2-CPU limit) is the next change to make: with the HPA on CPU it means about 18% fewer pods for the same traffic. It would also change what 60% CPU means, so the HPA target would have to be measured again.

### 9.5 The client's connection pool (E2, E6)

In E2 three short windows still had client p99 of 300–950 ms. In the same 5 s windows the **server-side** p99 was only 25–30 ms for reads and ~100 ms for votes. Most of the waiting happened before the request reached a pod.

The generator, like an ingress proxy, keeps at most 400 connections to the service. By Little's law it can have at most 400 requests in flight, so at 30,000 req/s the mean time per request, network included, must stay below 400 / 30,000 = **13 ms**. With a p50 of ~2 ms that holds on average, but a short slowdown on a few pods (a pod starting, an AOF rewrite) briefly pushes the mean past 13 ms. Requests then queue *in the client* for a free connection, and this queue empties only at the rate the pool allows. That is how 25 ms in the server becomes 950 ms for the client.

E6 shows the same effect at full strength: at 48,000 req/s the limit is 400 / 48,000 = 8.3 ms per request. The client p50 jumped to 94 ms while the server-side read p99 was 16 ms (table in §9.7). **In production this pool is the ingress or service mesh**, and its size has to be planned with the same formula: connections ≥ peak req/s × worst acceptable round trip.

### 9.6 Connection-level load balancing (E2 vs E3)

A Kubernetes Service (kube-proxy) chooses a pod **per TCP connection**, not per request. E3 repeated the E2 ramp with keep-alive connections never closed (`-max-conn-age=0`):

| Stage | Offered req/s | Pods E2 / E3 | Pods with traffic E2 / E3 | Req/s per serving pod, E2 | Req/s per serving pod, E3 | Read p99 ms E2 / E3 | Vote p99 ms E2 / E3 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 3,600 | 2 / 2 | 2 / 2 | 1,302 – 2,304 | 1,120 – 2,460 | 4.2 / 4.0 | 11.9 / 8.1 |
| 2 | 9,000 | 2 / 2 | 2 / **1** | 4,071 – 5,041 | **0 – 8,999** | 3.8 / 3.6 | 16.5 / 14.9 |
| 3 | 18,000 | 3 / 3 | 3 / 2 | 5,756 – 6,521 | 5,337 – 12,650 | 6.1 / 12.3 | 20.5 / 20.4 |
| 4 | 24,000 | 4 / 3 | 4 / 2 | 3,937 – 8,117 | 8,195 – 15,794 | 12.8 / 33.7 | 21.1 / 38.6 |
| 5 | 30,000 | 4 / 3 | 4 / 2 | 6,473 – 9,385 | 12,929 – 17,085 | 8.6 / 38.3 | 15.0 / 44.0 |
| 6 | 6,000 | 3 / 2 | 4 / 2 | 834 – 2,293 | 57 – 5,946 | 3.9 / 4.3 | 12.2 / 9.4 |
| 7 | 3,600 | 2 / 2 | 2 / 2 | 1,563 – 2,035 | 690 – 2,928 | 4.2 / 5.0 | 7.4 / 7.3 |

- Already with 2 pods, at 9,000 req/s, **one pod served all 8,999 req/s and the other none**: the few connections the generator kept open happened to land on one pod.
- The HPA then added a 3rd pod at 18,000 req/s, but **that pod received 0 requests** for the rest of the ramp (Prometheus has no request series for it at all). The generator's 400 connections had been opened while 2 pods existed and were never re-balanced.
- The two old pods carried 12,400–17,600 req/s each, above the single-pod knee of E1, so read p99 at 24,000–30,000 req/s was **34–38 ms instead of 9–13 ms**.
- **The HPA was blind to it.** It averages CPU over pods: two pods near their limit plus one idle pod averaged 52–62%, inside the tolerance band, so no 4th pod was added. More pods would not have helped anyway, since they would have stayed idle as well.
- With `Connection: close` after 30 s (+0–20% jitter) each connection is re-opened twice a minute and lands on a random pod. In E2 the per-pod spread at 24,000–30,000 req/s was 3,900–9,400 req/s (coefficient of variation 0.16–0.29): every pod served traffic, and the HPA added a 4th pod when the average rose. The cost is about 13 new TCP connections per second for 400 connections, negligible next to 30,000 requests per second.
![E3 per pod](results/charts/e3_pod_share.png)
![E2 per pod](results/charts/e2_pod_share.png)

- The same applies to gRPC (HTTP/2, one long connection per client): that is why the gRPC server of SIS #2 would need `MaxConnectionAge` or client-side balancing behind a headless Service.

### 9.7 The ceiling of this setup (E6)

E6 raised the load past the SIS #1 range in 90 s steps, HPA 2–6 pods.

| Stage | Offered req/s | Served req/s | 503 | Errors | Pods (end of stage) | HPA CPU % | Read p50 / p99 ms | Vote p50 / p99 ms | CPU: API / Redis / Kafka / loadgen / all |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 18,000 | 18,000 | 0 | 0 | 3 | 47 | 1.71 / 15.2 | 2.58 / 25.9 | 0.88 / 0.27 / 0.73 / 0.87 / 3.06 |
| 2 | 30,000 | 30,000 | 0 | 0 | 4 | 67 | 1.79 / 8.1 | 2.97 / 15.6 | 2.24 / 0.56 / 1.05 / 1.55 / 6.00 |
| 3 | 36,000 | 36,000 | 0 | 0 | 5 | 64 | 1.97 / 12.4 | 3.48 / 17.9 | 2.93 / 0.64 / 1.06 / 1.71 / 6.96 |
| 4 | 42,000 | 42,000 | 0 | 0 | 5 | 64 | 2.49 / 23.2 | 4.72 / 30.9 | 3.10 / 0.73 / 0.98 / 1.87 / 7.31 |
| 5 | 48,000 | 47,238 | 18 | 59,065 | 6 | 64 | 93.91 / 172.0 | 99.97 / 178.8 | 3.47 / 0.82 / 0.86 / 2.14 / 7.92 |
| 6 | 54,000 | 43,938 | 12 | 795,631 | 6 | 58 | 215.19 / 323.0 | 224.71 / 331.7 | 3.43 / 0.81 / 0.76 / 2.29 / 7.96 |

![E6](results/charts/e6_limit.png)
![E6 CPU](results/charts/e6_cpu.png)

| Stage (offered) | Server p99 read / vote | API CPU per pod | Redis CPU | Kafka CPU | loadgen CPU | `polls` namespace CPU |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| 30,000 | 4.5 / 14.1 ms | 0.42–0.77 | 0.56 | 1.05 | 1.55 | 6.07 |
| 42,000 | 12.0 / 25.3 ms | 0.62–0.67 | 0.73 | 0.98 | 1.87 | 7.32 |
| 48,000 | 16.1 / 32.9 ms | 0.48–0.69 | 0.82 | 0.86 | 2.14 | 7.94 |
| 54,000 | 19.4 / 33.6 ms | 0.54–0.64 | 0.81 | 0.76 | 2.29 | 7.97 |

**The service is not what stops at 48,000 req/s.** Server-side p99 stays inside the 100 ms budget at every step. The API pods sit at 0.5–0.7 CPU with no throttling, and adding the 6th pod did not raise the served rate (47,238 → 43,938 req/s). What runs out is the **shared host**: the `polls` namespace alone uses 7.9–8.0 of the 10 CPUs (cAdvisor), and the three kubelets, the API server, etcd, kube-proxy and the kernel's network stack (≈ 100,000 packets/s through veth and iptables, not attributed to any container) use the rest. A sign of it: Kafka's CPU *drops* from 1.06 to 0.76 cores while it receives more votes (8,900/s), so it is being starved, not idle. The 400-connection pool of §9.5 then turns that CPU shortage into client-side queueing.

**Measured capacity:** about **42,000 req/s within the SLO** (read p99 23 ms, vote p99 31 ms, client side) with 5 API pods, i.e. 1.3× the SIS #1 upper bound of 33,000 req/s (3,000 votes/s + 30,000 reads/s). Every one of the 3,321,022 acknowledged votes was in PostgreSQL afterwards.

**Which component would be the limit on real hardware?** Extrapolated linearly from E6 (and not tested):

| Component | Measured | Would saturate at | Because |
| :--- | :--- | ---: | :--- |
| API pods | 0.065 CPU per 1,000 req/s | — | stateless: add pods (and hosts) |
| **Redis** | 0.82 CPU at ~47,000 req/s | **~55,000 req/s** | one thread per instance; the next limit |
| Kafka (1 broker) | ~1.0 CPU at 7,000–8,000 votes/s | ~15,000 votes/s with 2 CPUs | per-message cost with a 2 ms linger; partitions and brokers scale it |
| Worker + PostgreSQL | lag rose from 4,400 to 23,000 events (~2.6 s) at 8,900 votes/s | ~9,000 votes/s for one batch writer | one statement per batch on the same counter rows (SIS #3 §7); 3× the SIS #1 peak |

Redis is the first component that cannot be scaled by adding pods. The SIS #1 design already plans the way out, a Redis Cluster sharded by `{poll_id}` (every key of a poll carries the hash tag). The L1 cache delays the moment by taking most of the `GET` traffic off Redis (§5).

---

## 10. Decisions and Trade-offs

| Decision | Alternative | Why this one | What it costs | Evidence |
| :--- | :--- | :--- | :--- | :--- |
| API pod = 1 CPU, requests = limits | Burstable (request < limit) or no limit | One pod's capacity is a fixed, measured number, and the HPA percentage means the same thing on every pod | CFS throttling once a pod passes ~0.9 CPU | E1 |
| HPA on CPU at 60% | 80%, or requests/s per pod | Latency is flat up to 0.95 CPU (12,600 req/s); 60% (≈ 6,600 req/s) leaves 1.9× headroom for the 24–26 s it takes to add a pod | ~40% of each pod's CPU idle at steady state | E1, E2 |
| `GOMAXPROCS` default (2), kept | `GOMAXPROCS=1` | The ramps were measured with it, so the manifest matches the data | E1b: GOMAXPROCS=1 needs 18% less CPU and holds p99 21 ms to 16,200 req/s (default: 31 ms at 14,400). **Recommended next change** | E1 vs E1b |
| maxReplicas 6 | More | The 10 shared CPUs, not the pod count, end the scaling | — | E6 |
| scale-down window 60 s, 1 pod / 30 s | default 300 s | Fast enough to show in a 12-minute test; slow enough not to remove a pod in a dip | A short burst after a drop meets fewer pods | E2 |
| Breaker on a failure ratio only | + consecutive failures | The consecutive rule tripped on healthy Redis 4 times in one ramp | A real outage is detected after 50 calls, not 10 (≈ 10 ms at this rate) | §9.3 |
| Retry only idempotent reads, ≤ 10% | Retry everything | Retries at two layers multiply; votes are retried by the client with its idempotency key | A Redis blip can fail a vote that one retry would have saved | design |
| Fixed bulkheads, 503 + Retry-After | No limit / adaptive limit | Bounded memory and queueing in normal operation (E0 → E1) | In degraded mode they shed cheap reads: −46% reads served at 2× overload | E4 overload |
| Readiness ignores Redis/Kafka | Readiness checks dependencies | A shared dependency failing would take every pod out at once | A pod that cannot reach Redis still receives traffic (and degrades) | design |
| Recycle connections every 30 s | Long-lived keep-alive | New pods get traffic within ~30 s | One TCP handshake per connection per 30 s (≈ 13/s for 400 connections) | E3 |
| Stale-if-error 30 s | Fail when Redis is down | 0 failed reads during a 20 s Redis stall | Counters up to 30 s old, `has_voted` unknown | E4 Redis |
| Kafka checked before Redis | Count then publish | 115,389 votes refused during the Kafka outage, none counted in Redis | A vote is refused although Redis is fine | E4 Kafka, unit test |
| Stateful services not autoscaled | Redis Cluster, more Kafka brokers | Not the first limit at the SIS #1 rates; scaling state is a different design | Single points of failure (§11) | E6 |
| Worker HPA on CPU | KEDA on consumer lag | No extra component | CPU barely reflects lag | §6 |
| Redis: AOF only, 2 CPUs | Image default (AOF + RDB), 1 CPU | Read p99 of the ramp 236 → 25 ms | Redis may use a second core during AOF rewrites | §9.2 |
| Memory 256 Mi + `GOMEMLIMIT` + connection caps | 128 Mi, no caps | E0 OOM cascade at 9,000 req/s | 2× the memory per pod | §9.1 |

---

## 11. Limitations

- **One laptop.** All three Kubernetes nodes, the load generator, Prometheus and every dependency share one Docker VM with 10 CPUs. Scaling out adds pods, not hardware: the numbers compare configurations with each other and locate bottlenecks, they do not predict production capacity.
- **The load generator is part of the system under test.** It uses up to ~2.3 CPUs at the top of E6 and its 400-connection pool limits what it can measure (§9.5). Client-side tail latency includes waiting in that pool.
- **Single instances of the stateful services.** Redis, Kafka (replication factor 1, so `acks=all` is one copy) and PostgreSQL each run once. Their failures were injected (§7) but not survived without a short outage. A production design needs Redis Sentinel or Cluster, 3 Kafka brokers with `min.insync.replicas=2`, and the SIS #3 replica with automatic failover.
- **HPA on CPU only.** Request rate or latency would be closer to the goal but needs a custom-metrics adapter (prometheus-adapter or KEDA), which was not installed. The worker scales on CPU, which barely reflects its real signal, consumer lag.
- **Single runs** for E2–E6 (E1 is a median of 3). Each ramp has 100+ five-second windows, so the stage medians are stable, but run-to-run variance of the tails was not measured outside E1.
- **Unretried 503 after Redis counted a vote** (SIS #3 §10) is still possible if Kafka fails *during* a call, before its breaker opens. The Kafka-first check closes only the case of a known outage. An outbox written in the same Lua script would close it fully.
- **Lab security.** No TLS and no authentication on Redis, Kafka or PostgreSQL inside the cluster.

## 12. Reproducing

Needs Docker Desktop (8 GB of memory for the VM), Go 1.25, `kubectl`, and kind:

```bash
go install sigs.k8s.io/kind@v0.30.0
```

Create the cluster and deploy everything (idempotent; first run about 5 minutes):

```bash
scripts/k8s_up.sh
```

Run every experiment (about 2 hours; each one replaces only its own `results/<name>/` folder), then the charts and the tables:

```bash
scripts/run_sis4.sh
```

```bash
python3 scripts/report_tables.py
```

Single experiments: `scripts/exp_capacity.sh`, `scripts/exp_hpa.sh e2_hpa`, `scripts/exp_hpa.sh e3_no_recycle -max-conn-age=0`, `scripts/exp_limit.sh`, `scripts/exp_cache.sh`, `scripts/exp_resilience.sh <scenario>` (scenarios are listed at the top of the script).

Unit tests (no cluster needed):

```bash
go test -race ./...
```

To watch it live: `kubectl -n polls get hpa -w` in one terminal and, while a ramp runs, `kubectl -n polls top pods`. Prometheus is at `kubectl -n polls port-forward svc/prometheus 9090` (e.g. `sum by (pod) (rate(polls_http_requests_total[15s]))`).

Delete the cluster:

```bash
kind delete cluster --name polls
```

### Layout

```text
cmd/server/                 API service: flags for every SIS #4 setting
cmd/worker/                 Batch Aggregator Worker: metrics, lag, dead-letter topic
cmd/loadtest/               open-loop generator: stages, 5 s reports, Zipf, verification in PostgreSQL
internal/resilience/        circuit breaker, bulkhead, retry budget, startup wait (+ tests)
internal/service/resilient.go  guards for Redis, Kafka and PostgreSQL; degraded reads (+ tests)
internal/storage/l1_cache.go   L1 cache with stale-if-error and a janitor
internal/obs/               Prometheus metrics
internal/transport/restserver/ bulkheads, deadlines, connection recycling, /healthz /readyz /metrics
k8s/                        kind config, manifests, HPA, PDB, metrics-server, Prometheus
scripts/                    k8s_up, k8s_build, exp_* experiments, collect/analyze/charts/report_tables
results/                    one folder per experiment: load.csv, hpa.csv, prom_*.csv, events.txt; charts/
```

The SIS #3 code (database benchmark `cmd/dbbench`, `docker-compose.yml`, migrations) is kept so that the service still runs locally with `scripts/app_up.sh` as in SIS #3. The SIS #3 benchmark scripts were removed from this folder because they start by deleting `results/`.
