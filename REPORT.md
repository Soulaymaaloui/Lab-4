# Lab 4 - Advanced Reactive Patterns & Error Handling - Report

> **Status of the numbers.** The project was compiled with JDK 17.0.21 and Maven 3.9.6 and all 22 unit tests pass (`mvn test`).
> Sections marked *Measured* contain real output (raw files in `results/`), taken on a Windows 11 laptop. The *Expected* columns are predictions derived from the theory, kept next to the measurements for comparison.
> **Windows caveat:** `Thread.sleep(10)` really sleeps about 15 ms on Windows (default timer resolution), so the "100 items/s" consumer
> processes about 55 items/s here (270 items in 5 s instead of 500). All the conclusions below still hold; only the absolute numbers move.

## 0. How to run everything

```bash
mvn test                                                                  # all unit tests, including the virtual-time ones
mvn -pl backpressure exec:java -Dexec.mainClass=lab.backpressure.BackpressureLab      # Exercise A tables + latency CSV
mvn -pl backpressure exec:java -Dexec.mainClass=lab.backpressure.SubscriberComparison # custom subscriber vs limitRate
mvn -pl retry-lab    exec:java -Dexec.mainClass=lab.retry.RetryLabMain                # Exercise B tasks 3 and 4
mvn -pl payment-gateway exec:java -Dexec.mainClass=lab.gateway.LoadTestMain -Dexec.args="180 200"   # 4 phases x 180 s, 200 req/s
mvn -pl chaos exec:java -Dexec.mainClass=lab.chaos.ChaosExperiment                    # Exercise D part A
mvn -pl leaks exec:java -Dexec.mainClass=lab.leaks.LeakDemo -Dexec.jvmArgs="-Xmx512m" # Exercise D part B heap CSV
```

(`mvn -pl chaos` needs `-am` the first time: `mvn -pl chaos -am install -DskipTests`.)

---

## 1. Exercise A - Backpressure experiments

### Task 1 - Baseline

`Flux.interval` ignores downstream demand. `publishOn` only requests 256 items (its prefetch) and then replenishes after
the slow consumer drains 75% of them. The source emits 1,000 items/s while the consumer handles 100/s, so after about
0.25 s a tick finds no outstanding demand and Reactor fails the stream with
`IllegalStateException: Could not emit tick N due to lack of requests` (`Exceptions.failWithOverflow`).
*Measured:* `produced=256 consumed=256`, `OverflowException: Could not emit tick 256 due to lack of requests (interval doesn't support small downstream requests that replenish slower than the ticks)`.
The stream dies exactly when `publishOn`'s 256-item prefetch is used up. With `-Dprefetch=1` it dies at tick 1.

### Task 2 - Strategy comparison

Command: `BackpressureLab` (5 s per strategy). **Measured**, default `publishOn` prefetch of 256 (`results/backpressure.txt`):

| Strategy | Produced | Consumed | Dropped | Max heap (MB) | Max latency (ms) | Notes |
|---|---|---|---|---|---|---|
| baseline (no strategy) | 256 | 256 | 0 | 26 | 3996 | OverflowException (lack of requests) |
| `onBackpressureBuffer()` unbounded | 5011 | 270 | 0 | 27 | 4728 | completed, nothing lost, 4,700 items still queued |
| `onBackpressureBuffer(100)` + error | 106 | 105 | 0 | 27 | 1678 | OverflowException after ~0.1 s: the stream dies |
| `onBackpressureBuffer(100, DROP_OLDEST)` | 4998 | 291 | 4450 | 28 | 4114 | completed |
| `onBackpressureDrop()` | 4987 | 273 | 4539 | 28 | 4431 | completed |
| `onBackpressureLatest()` | 5000 | 271 | 4729 | 29 | 4369 | completed (drops are `produced - consumed`, approximate) |
| `limitRate(10)` on `Flux.range` | 274 | 270 | 0 | 29 | 219 | completed, producer simply waits |

The same experiment with `-Dprefetch=1`, i.e. without `publishOn`'s own 256-item queue hiding the strategy (`results/backpressure-prefetch1.txt`):

| Strategy | Produced | Consumed | Dropped | Max heap (MB) | Max latency (ms) | Notes |
|---|---|---|---|---|---|---|
| baseline (no strategy) | 1 | 1 | 0 | 0 | 0 | OverflowException at tick 1 |
| `onBackpressureBuffer()` unbounded | 5011 | 273 | 0 | 66 | 4722 | no loss, latency still 4.7 s |
| `onBackpressureBuffer(100)` + error | 109 | 108 | 0 | 69 | 1816 | OverflowException |
| `onBackpressureBuffer(100, DROP_OLDEST)` | 4999 | 271 | 4628 | 71 | 143 | latency bounded by the buffer size |
| `onBackpressureDrop()` | 4994 | 256 | 4738 | 72 | 2 | consumed items are always fresh |
| `onBackpressureLatest()` | 5005 | 295 | 4710 | 72 | 26 | consumed items are always fresh, newest never lost |
| `limitRate(10)` on `Flux.range` | 298 | 292 | 0 | 72 | 222 | producer slowed to the consumer rate |

Heap figures are noisy (no forced GC during the run) and the 5 s run is too short to show the unbounded buffer's memory growth: only ~4,700 small objects are queued. It is the *latency* that already shows the problem; run longer (or with `-Xmx`) to see the memory.

What the numbers say:

| Strategy | Reading |
|---|---|
| unbounded buffer | no loss, but latency grows linearly to ~4.7 s in 5 s and would keep growing; memory grows with the queue |
| bounded buffer + error | memory bounded, but the stream dies after ~100 items: only acceptable if a failure is the right signal (then scale out or shed upstream) |
| bounded buffer, DROP_OLDEST | stream survives, memory and latency bounded (143 ms), ~4,600 oldest items lost |
| drop | stream survives, memory flat, latency 2 ms, ~4,700 items lost, consumed items are the *first* ones that found demand |
| latest | like drop, but the consumer always resumes from the most recent value (latency 26 ms) |
| `limitRate(10)` on `Flux.range` | nothing lost, nothing buffered: the producer is slowed down to the consumer rate. Only possible because `Flux.range` respects demand |

**Important lesson from the two tables.** `publishOn` has its own 256-item prefetch queue, which is itself a bounded buffer. With the default prefetch,
`drop` and `latest` only start acting once that queue is full, so the first 256 items are already queued and the consumer sees latencies of ~4.4 s even though
the strategy is "drop". Any operator with a prefetch (`publishOn`, `flatMap`, `concatMap`) adds latency the strategy does not control.

### Task 3 - Latency of the unbounded buffer and Little's Law

![latency over time](charts/backpressure-latency.svg)

Command: `BackpressureLab` prints `elapsed_ms,latency_ms` rows. **Measured** (`results/backpressure-prefetch1.txt`):

| elapsed (ms) | 845 | 1673 | 2537 | 3375 | 4213 | 5005 |
|---|---|---|---|---|---|---|
| latency (ms) | 788 | 1566 | 2380 | 3170 | 3957 | 4699 |
| 0.9 x elapsed (prediction) | 760 | 1506 | 2283 | 3038 | 3792 | 4505 |

The measured curve is a straight line through the origin with slope 0.93 (the prediction below says 0.9; the small difference is because the consumer
is slightly slower than 100/s on Windows).

Little's Law: `L = lambda x W`. The producer rate is lambda = 1000 items/s, the consumer rate mu = 100 items/s, so the
queue grows by (lambda - mu) = 900 items per second: `L(t) = 900 t`. An item that arrives at time `t` waits behind
`L(t)` items served at `mu`, so `W(t) = L(t) / mu = 9 t` seconds. The item being *consumed* at time `t` is item number
`mu t`, produced at `t / 10`, so the measured latency is `t - t/10 = 0.9 t`, which is **linear in time and unbounded**:
about 4.5 s at t = 5 s, 54 s after one minute, and so on. The plot should be a straight line of slope 0.9.

### Task 4 - Custom `BaseSubscriber` vs `limitRate`

`BatchSubscriber` requests 10, processes all 10, then requests 10 more. `limitRate(10)` prefetches 10 and
*replenishes after 75% (about 8 items) have been consumed*, so the upstream never idles.
Command: `SubscriberComparison`, 1,000 items with 1 ms of work each (`results/subscriber-comparison.txt`). **Measured:**

| Variant | Upstream `request(n)` calls | Time |
|---|---|---|
| custom `BatchSubscriber(10)` | 101 (1 initial + 1 per completed batch of 10) | 14,673 ms |
| `limitRate(10)` | 126 (10, then replenishes of 8) | 13,875 ms |

(The time is dominated by the ~15 ms Windows sleep; the comparison between rows is what matters.) `limitRate` is about 5% faster because the next
batch is already requested when the current one is not yet finished, while the custom subscriber has a "stop and wait" rhythm. The custom subscriber is the right tool when the
batch must be *fully* processed (for example one database transaction per 10 items) before asking for more.

### Task 5 - Decision memo

For chat messages I would use a bounded buffer with an error or scale-out (or persist to a queue), because users are
not slowed down by us and a lost message is visible and unacceptable. For GPS positions I would use
`onBackpressureLatest` (or `sample`), because only the current position matters and old ones are obsolete as soon as
a new one arrives. For bank transactions I would never drop: use a pull-based source with `request(n)`/`limitRate`
(or a durable broker) so the producer waits, and fail loudly rather than lose a record. For log lines I would use
`onBackpressureDrop` with a dropped-lines counter, since losing a few lines under overload is better than slowing the
application that produces them or exhausting its memory. In every case the buffer must be bounded, because an unbounded
buffer only converts a throughput problem into a latency and memory problem.

Decision tree from the lab (kept for reference):

```mermaid
flowchart TD
    A{Can the producer be paused?} -->|Yes| B[request-n / limitRate]
    A -->|No| C{Can events be lost?}
    C -->|No| D[Bounded buffer + error / scale out consumers]
    C -->|Yes| E{Only latest matters?}
    E -->|Yes| F[onBackpressureLatest / sample]
    E -->|No| G[Drop newest or drop oldest]
```

---

## 2. Exercise B - Retry, timeout, fallback

Implementation: `retry-lab/src/main/java/lab/retry/ResilientCaller.java`. Order of operators (as in the hints):
`timeout(500 ms)` per attempt, then `retryWhen(backoff(3, 100 ms).maxBackoff(2 s).jitter(1.0).filter(retryable))`, then an
overall `timeout(3 s)`, then `onErrorResume` to `"cached-" + id`. Retryable: `IOException`, `TimeoutException`.
`IllegalArgumentException("400")` is **not** retried (test `doesNotRetryNonRetryableError`).

### Task 3 - 1,000 calls, failRate 0.3, slowRate 0.1

Command: `RetryLabMain`. **Measured** (`results/retry-lab.txt`):

| Metric | Measured | Expected (theory) |
|---|---|---|
| % served by the real service | 97.3% | about 97% (each attempt succeeds with p = 0.6; failing 4 times in a row = 0.4^4 = 2.6%) |
| % served by the fallback | 2.7% | about 3% |
| mean latency | 306 ms | roughly 200-300 ms |
| p99 latency | 1,831 ms | between 1.5 s and 3 s (calls that burned several 500 ms timeouts plus backoffs) |
| downstream attempts | 1,597 (amplification x1.60) | about 1,650 (x1.65) |

### Task 4 - Synchronised retries (1,000 simultaneous callers, service down)

![attempts per 100 ms window](charts/retry-histogram.svg)

Command: `RetryLabMain` prints `window_100ms,attempts` for jitter 0.0 and 1.0. **Measured** (attempts per 100 ms window, 1,000 callers, service down; plot both columns):

| window (x100 ms) | 0 | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9 | 10 | 11 | 12 | 13 | 14 |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| no jitter | 262 | 917 | 821 | 179 | 821 | 0 | 0 | 176 | 824 | 0 | 0 | 0 | 0 | 0 | 0 |
| full jitter | 1000 | 623 | 426 | 314 | 375 | 321 | 167 | 138 | 165 | 151 | 122 | 102 | 71 | 22 | 3 |

Without jitter the 1,000 callers retry in lockstep: the 4,000 attempts are four bursts of 1,000 (initial, +100 ms, +300 ms, +700 ms of backoff), landing in windows 0-2, 3-4 and 7-8 with up to 917
attempts in a single 100 ms window, and the windows in between (5, 6, 9-14) are empty. A burst spills over two adjacent windows only because starting 1,000 subscriptions on a cold JVM takes a few tens of milliseconds.
With jitter the first wave (window 0) is unavoidable, but the retries are spread over 14 windows and the largest retry burst is 623 instead of 917,
then 426, 375 ... down to a few dozen. The peak is reduced by about a third for the first retry and by 2-3x for the later ones.
Reactor's `jitter(1.0)` draws uniformly in `[0, 2 x backoff]`, so it is less aggressive than a full-jitter `[0, backoff]`; a larger spread would flatten further.
Spikes are what turn a small outage into a self-inflicted denial of service for the recovering server.

### Task 5 - Virtual-time tests

`retry-lab/src/test/java/lab/retry/ResilientCallerTest.java`: success on the 3rd try, all attempts fail then fallback
(4 attempts), non-retryable error means 1 attempt, per-attempt timeout (a hanging first attempt is cut after 500 ms),
and the error classifier. They use `StepVerifier.withVirtualTime` so no test sleeps for real.

Failure sequence for one call (matches the sequence diagram of the lab):

```mermaid
sequenceDiagram
    participant C as Caller
    participant W as Retry + Timeout wrapper
    participant S as FlakyService
    C->>W: resilientCall(id)
    W->>S: attempt 1
    S-->>W: IOException (503)
    Note over W: wait random(0, 2 x 100 ms)
    W->>S: attempt 2
    Note over W,S: no answer within 500 ms
    W-->>W: TimeoutException, attempt cancelled
    Note over W: wait random(0, 2 x 200 ms)
    W->>S: attempt 3
    S-->>W: ok-id
    W-->>C: ok-id
```

---

## 3. Exercise C - Resilient payment gateway

Code: `payment-gateway/`. Configuration: `src/main/resources/gateway.properties` (every value is overridable with `-D`).

### Architecture (vertical)

```mermaid
flowchart TD
    REQ["POST /payments<br/>Idempotency-Key"] --> SEEN{"Seen this key?"}
    SEEN -- "yes: same cached Mono" --> STORED["Return stored / in-flight result"]
    SEEN -- no --> BULK{"Bulkhead: 100 concurrent payments"}
    BULK -- full --> R429["429 Too busy<br/>(key forgotten)"]
    BULK -- slot --> DEAD["Overall deadline 3 s"]
    DEAD --> FCB["Fraud: circuit breaker 50% / 20 calls / 10 s"]
    FCB --> FTO["Timeout 150 ms"]
    FTO --> FSVC["Fraud service"]
    FCB -- "failure or OPEN" --> FFB["Fallback: score = REVIEW"]
    FSVC --> CCB
    FFB --> CCB["Card: circuit breaker 50% / 20 calls / 30 s"]
    CCB --> CRT["Retry x2, backoff + jitter"]
    CRT --> CTO["Timeout 1 s"]
    CTO --> CSVC["Card network"]
    CCB -- "failure or OPEN" --> PEND["Mark PENDING + enqueue retry job"]
    CSVC --> STORE["Store result by key"]
    PEND --> STORE
    DEAD -- "deadline exceeded" --> PEND
    STORE --> OUT["200 APPROVED/DECLINED or 202 PENDING"]
```

### Circuit-breaker state machine

```mermaid
stateDiagram-v2
    [*] --> CLOSED
    CLOSED --> OPEN: failure rate >= 50% over the window (min 20 calls)
    OPEN --> HALF_OPEN: wait duration elapsed (automatic)
    HALF_OPEN --> CLOSED: trial calls succeed
    HALF_OPEN --> OPEN: trial calls fail
    OPEN --> OPEN: calls rejected in less than 10 ms (CallNotPermittedException)
```

### Failure sequence: card network outage

```mermaid
sequenceDiagram
    participant Cl as Client
    participant G as Gateway
    participant F as Fraud
    participant N as Card network
    participant J as Retry job
    Cl->>G: POST /payments (key K)
    G->>F: check (150 ms timeout)
    F-->>G: OK
    G->>N: authorize (1 s timeout, retry x2)
    N--xG: IOException / timeout
    G->>J: enqueue(K)
    G-->>Cl: 202 PENDING
    Note over G,N: failures accumulate, card breaker OPENs
    Cl->>G: POST /payments (key K2)
    G-->>Cl: 202 PENDING in under 10 ms (no call to the network)
    Note over N: network recovers, breaker goes HALF_OPEN then CLOSED
    J->>N: authorize(K) (same key, de-duplicated by the network)
    N-->>J: APPROVED
    J->>G: replace stored result of K by APPROVED
    Cl->>G: POST /payments (key K again)
    G-->>Cl: 200 APPROVED (no second authorization)
```

### Requirements checklist

| # | Requirement | Where | Evidence |
|---|---|---|---|
| 1 | Idempotency, also under concurrency | `IdempotencyStore` stores the in-flight `Mono` with `.cache()` inside an atomic `compute` | test `concurrentIdenticalRequestsAuthorizeOnlyOnce` (20 parallel identical requests, 1 card call, 1 charge) |
| 2 | Patterns as in the diagram, externalised config | `PaymentGateway`, `GatewayConfig`, `gateway.properties` | tests `configurationIsExternalised`, `breakerOpensThenFailsFast...` |
| 3 | 3 s overall deadline | `.timeout(cfg.deadline())` inside the bulkhead, falls back to PENDING | test `overallDeadlineTurnsAHangingCallIntoPending` |
| 4 | Micrometer metrics | `GatewayMetrics`: `payments.requests{status}`, `payments.latency`, `circuitbreaker.state{name}`, `bulkhead.available`, `payments.fallback{dependency,reason}` | test `metricsAreRegistered` |
| 5 | Structured logs with paymentId / traceId | `StructuredLog` + `contextWrite` + `doOnEach` (values come from the Reactor Context, no ThreadLocal) | run with `-Dorg.slf4j.simpleLogger.defaultLogLevel=debug` and grep `traceId=` |
| 6 | Load test, 4 phases | `LoadTestMain` | tables below |

Design decisions worth defending:

* `CallNotPermittedException` and `BulkheadFullException` are mapped explicitly and counted under their own reason. An OPEN breaker
  is not a service failure; a 429 is shed load, not a lost payment, and the key is **removed** from the idempotency store so the client can retry it.
* The circuit breaker is **outside** the retry, so it records one outcome per payment, not one per attempt.
* The breaker's `slowCallDurationThreshold` (100 ms fraud, 700 ms card) is lower than the matching timeout, otherwise slow calls would never be counted.
* The card call carries the idempotency key, so a retry after a timeout cannot charge twice even if the first attempt actually succeeded.
  The simulator de-duplicates by key (`charges()` must equal the number of distinct keys).
* Heap stays flat because the idempotency store has a TTL with periodic eviction, the retry queue is bounded, and the Micrometer registry only holds fixed-cardinality meters.
* Worst-case path: fraud 150 ms + 3 card attempts x 1 s + backoffs is about 3.4 s, which is more than the 3 s deadline; the deadline therefore wins and answers PENDING.

### Load test results

Command: `LoadTestMain 180 200 -Didempotency.ttlSeconds=120` = 4 phases of 3 minutes at 200 req/s, open-loop generator (`results/load-test-v2.txt`, which also holds the per-second breaker timelines).
This is the **final run**, made after the fixes described below (background job 5,000 jobs per run and 100 parallel card calls, idempotency TTL 120 s). **Measured**:

| Phase | Requests | Final answers (APPROVED/DECLINED) | PENDING (202) | p99 (ms) | % fallback | 429 | Max in flight | Heap after GC (MB) |
|---|---|---|---|---|---|---|---|---|
| 1 Healthy | 36,001 | 99.9% | 0.0% | 288 | 0.1% | 47 | 79 | 46 |
| 2 Fraud slow (2 s) | 36,001 | 100.0% | 0.0% | 359 | 100% (fraud fallback) | 0 | 73 | 51 |
| 3 Card 70% failures | 35,998 | 65.4% | 34.3% | 824 | 34.4% | 107 | 98 | 47 |
| 4 Card down 60 s then recovery | 35,998 | 61.8% | 38.2% | 508 | 38.2% | 0 | 96 | 58 |

After the four phases: **PENDING backlog when the load stopped = 0**, so the background job now keeps up (the first run left 8,663 payments queued).
Chart: `charts/load-test-p99.svg`.

![p99 per phase](charts/load-test-p99.svg)

The first run (default configuration, TTL 600 s, job of 1,000 jobs x 20 calls; `results/load-test.txt`) is kept for comparison: p99 259 / 363 / 824 / 517 ms, heap 62 / 114 / 161 / 201 MB (not flat), backlog 8,663 at the end.
A shorter run with TTL 60 s (`results/load-test-ttl60.txt`) had a flat heap of 27-29 MB.

Circuit-state timelines (final run, sampled every second): phase 1 both breakers CLOSED; phase 2 fraud breaker OPEN from t = 3 s to the end of the phase, card breaker CLOSED;
phase 3 card breaker CLOSED for the whole phase; phase 4 card breaker OPEN from t = 6 s until t = 68 s (the network recovers at t = 60 s), fraud breaker CLOSED.

**Duplicate keys** (`LoadTestMain dup`, `results/duplicate-keys.txt`): 2,000 distinct keys, each sent 3 times at the same moment = 6,000 requests -> **exactly 2,000 card calls**, 2,000 authorizations, 0 keys with divergent answers.
(The "duplicate" line printed at the end of `load-test-v2.txt` is an earlier version of this phase that sent 200 keys at a time and was mostly rejected with 429 by the bulkhead; ignore it, the dedicated run above replaces it.)

Acceptance criteria:

| Criterion | Target | Result | Verdict |
|---|---|---|---|
| Phase 2 p99 | < 1 s, no pile-up | 359 ms; in flight plateaus near 40 after the first seconds | **met** |
| Phase 3 payments lost | 0 | no request ended in an error; 34.3% ended PENDING and were all finished by the background job (backlog 0 at the end) | **met** |
| Phase 4 breaker | opens within 30 s, fails in < 10 ms, auto-recovers | opened at t = 6 s; CLOSED again about 10 s after the network recovered; **the fail-fast duration was not measured in the load test** (only the unit test `breakerOpensThenFailsFast...` checks "< 100 ms") | **partly met** |
| Duplicate authorizations | 0 | 6,000 requests on 2,000 keys -> 2,000 card calls (dedicated phase) | **met** |
| Heap | flat | 46, 51, 47, 58 MB with TTL 120 s | **met** (see the TTL note) |
| Healthy parts unaffected | yes | fraud breaker CLOSED during the card outage, card breaker CLOSED during the fraud slowdown | **met** |

Points that the numbers show and that need to be said plainly:

* **Heap and TTL.** The store is bounded by (rate x TTL), not by the uptime: at 200 req/s a TTL of 600 s means up to 120,000 entries and a 13-minute run barely reaches the plateau (first run: 62 -> 201 MB). With a TTL of 120 s the plateau is reached inside the run and the heap is flat (46-58 MB). The TTL has to be chosen with the memory budget in mind; I did not measure a 600 s TTL over a run longer than 13 minutes. The default in `gateway.properties` is still 600 s, the 120 s was passed with `-D`.
* **Phase 3: the card breaker never opened, and that is correct.** With 70% failures per attempt and 3 attempts, a payment fails with probability 0.7^3 = 34%, below the 50% threshold, and the breaker sees one outcome per payment because it sits outside the retry. The measured 34.3% PENDING matches. A breaker at the attempt level would have opened.
* **The PENDING backlog is now drained.** Cause of the first result: the job took at most 1,000 jobs per run with 20 card calls in parallel, about 100 completions per second, while phases 3 and 4 produced about 26,000 PENDING payments. Fix: `retryjob.batchSize=5000` and `retryjob.concurrency=100` (both configurable). Measured: backlog 0 at the end of the run.
* **429 in phase 1** (47 rejections with healthy services, 67 in the first run) happens when the in-flight count briefly reaches the 100 slots of the bulkhead (JVM warm-up, GC pauses). It is small (0.13%) but it is real, and 100 slots is not generous at 200 req/s x 200 ms = 40 in flight on average.
* Heap figures are taken after a `System.gc()` hint and are only indicative.

---

## 4. Exercise D - Bonus

### Part A - Chaos experiment

We use our own in-process fault-injection proxy (the knobs of `FlakyDownstream`), which the lab allows instead of Toxiproxy.
Mapping: `latency` = `setLatency`, `reset_peer` = `setReset`, `bandwidth` = a throttled slow answer (`setLatency(800 ms)`), `timeout` = `setHang`.

Hypothesis: with the card network at +2 s latency, 99% of requests are answered within 3 s and no payment is lost.
Command: `ChaosExperiment` (300 requests per toxic at 100 req/s, fresh gateway per toxic). The verdict column now also requires 99% of the requests to be **served** (not rejected with 429), because a 429 is a fast answer but the payment is not processed.

**Before the fix** (default bulkhead of 100, `results/chaos-before-fix.txt`):

| Toxic | Within 3 s (+250 ms) | Served (not 429) | Lost | APPROVED | PENDING | DECLINED | 429 | p99 (ms) | Verdict |
|---|---|---|---|---|---|---|---|---|---|
| latency +2 s | 99.7% | **33.3%** | 0 | 0 | 100 | 0 | **200** | 3,048 | BROKEN |
| reset_peer | 100% | 100% | 0 | 0 | 300 | 0 | 0 | 776 | HELD |
| bandwidth limit (800 ms) | 100% | 100% | 0 | 100 | 200 | 0 | 0 | 853 | HELD |
| timeout (black hole) | 100% | **33.3%** | 0 | 0 | 100 | 0 | **200** | 3,015 | BROKEN |

**What broke.** Under the latency

 and timeout toxics every request occupies a bulkhead slot for the full 3 s deadline, so the concurrency needed is 100 req/s x 3 s = 300 (Little's Law), three times the 100 slots: two thirds of the traffic gets a 429.
The p99 of about 3 s confirms that the deadline is the effective ceiling. The 100 accepted requests all ended PENDING (every card attempt exceeds the 1 s timeout).

**Step 4: fix and re-run.** Fix applied: size the bulkhead for the degraded holding time, `bulkhead.maxConcurrent=400` (300 needed + headroom), passed as `-Dbulkhead.maxConcurrent=400`. Re-run (`results/chaos-after-fix.txt`, copied to `results/chaos.txt`):

| Toxic | Within 3 s (+250 ms) | Served (not 429) | Lost | APPROVED | PENDING | DECLINED | 429 | p99 (ms) | Verdict |
|---|---|---|---|---|---|---|---|---|---|
| latency +2 s | 100% | 100% | 0 | 0 | 300 | 0 | 0 | 3,017 | HELD |
| reset_peer | 100% | 100% | 0 | 0 | 300 | 0 | 0 | 761 | HELD |
| bandwidth limit (800 ms) | 100% | 100% | 0 | 100 | 200 | 0 | 0 | 857 | HELD |
| timeout (black hole) | 100% | 100% | 0 | 0 | 300 | 0 | 0 | 3,014 | HELD |

Limits of this fix, said plainly: (1) the default in `gateway.properties` stays 100 (the value required by the lab); 400 is the value derived from this experiment. (2) A bigger bulkhead treats the symptom: it lets 300 doomed calls pile up on the sick card network instead of shedding them. The better cure is to make doomed requests cheaper, which I did **not** test: open the card breaker earlier (it records one outcome per payment at the end of the 3 s, so with 300 requests started before the first completion it cannot react in time; a breaker inside the retry would see a failure every second), or lower the per-attempt timeout.
(3) The run is only 300 requests (3 s of steady state); a sustained 100 req/s outage would let the breaker open after the first completions and is not covered here.

### Part B - Leak hunt

![heap before and after](charts/leaks-heap.svg)

Code: `leaks/` (`LeakyQuoteService` = starter, `QuoteService` = fixed, `LeakDemo` = heap CSV, `QuoteServiceTest` = proof of each fix).
**Measured** heap graph data, `LeakDemo` with `MAVEN_OPTS=-Xmx512m`, 50,000 quotes per second and 20 clients per second
(`results/leaks-before.txt`, `results/leaks-after.txt`; plot the two columns):

| second | 1 | 2 | 3 | 4 | 5 ... 20 |
|---|---|---|---|---|---|
| BEFORE (leaky), used heap MB | 63 | 219 | 415 | **OutOfMemoryError** | - |
| AFTER (fixed), used heap MB | 8 | 8 | 8 | 8 | 8 (flat, all 20 seconds) |

The leaky service grows by about 200 MB per second and exhausts 512 MB in the 4th second (without a heap limit it reached 3.6 GB at second 9 before failing).
The fixed service stays at 8 MB after 1,000,000 published quotes and 400 connect/disconnect cycles. I did not take a `jcmd GC.heap_dump` / MAT screenshot;
the numbers above come from `Runtime.totalMemory() - freeMemory()` after `System.gc()`. To inspect a dump: `jcmd <pid> GC.heap_dump leak.hprof`, then the *dominator tree* in Eclipse MAT.

| # | Leak | Cause | Fix |
|---|---|---|---|
| 1 | `Sinks.many().replay().all()` | the replay buffer retains every quote ever emitted, forever | `replay().limit(1000)` (a time bound is the alternative) |
| 2 | `.distinct(Quote::id)` per subscriber | keeps a `Set` of every id ever seen, for each client | `distinctUntilChanged(Quote::id)`, which remembers only the previous key |
| 3 | `subs` map and `subscribe()` result | nothing disposes the subscription or removes the map entry on disconnect; `HashMap` is also not thread-safe | `onClientDisconnect` removes the entry and calls `dispose()`; `ConcurrentHashMap`; dispose the previous subscription on re-connect |
| 4 | `history()` with `collectList()` | collects an endless stream into one list (and never completes) | bounded ring of the last N quotes, returned as a finite `Flux.fromIterable(snapshot)` |
| 5 (extra) | `flatMap(ws::send)` | unbounded concurrency and no backpressure toward a slow client | `onBackpressureLatest().concatMap(ws::send, 1)` |

---

## 5. Reflection questions

**1. Why is an unbounded queue "a way of turning a throughput problem into a latency and memory problem"?**
If the producer is faster than the consumer, the difference does not disappear; it accumulates in the queue. Throughput is still limited by the consumer, so
nothing is gained, but now every new item waits behind the whole queue (latency `W = L / mu` grows without bound, see Task 3) and the queue itself consumes heap until the
process dies with `OutOfMemoryError`. The overload is hidden until it is catastrophic, and by then the data in the queue is usually stale anyway.

**2. 3 retries calling a service that also retries 3 times: worst-case amplification? How to prevent it?**
Attempts multiply across layers: with 3 attempts at each layer one request becomes 3 x 3 = 9 calls to the deepest service (16 with 1 + 3 retries), and
N layers give 3^N. During an outage this multiplies the load on the service that is already failing (a retry storm). Prevention: retry in **one** layer only
(usually the closest to the caller, which knows the deadline); use a **retry budget** (for example retries may not exceed 10% of the request rate);
propagate a deadline so inner layers stop when the caller has given up; do not retry on overload signals (429/503 with `Retry-After`); add jitter; and let circuit breakers cut the retries when failures are systemic.

**3. When is a circuit breaker harmful?**
With low traffic, because the failure rate is computed on very few calls (hence `minimumNumberOfCalls`): two failed calls out of two can open it for healthy users.
In partial outages, when one route, tenant, or region fails but the breaker is per dependency: it blocks the healthy traffic too. When errors are counted that are not
the dependency's fault (400s, validation errors). When the breaker hides a short blip behind a long OPEN period (long `waitDurationInOpenState`), or when many instances
re-close at the same time and send a thundering herd. It also needs a sensible fallback: failing fast is only useful if the caller can do something with the failure.

**4. Which dependency deserved a fallback and which did not? Business rule?**
The fraud service is *optional*: when it is unavailable we still sell, but flag the payment for manual review, so the fallback trades a small, bounded risk for revenue.
The card network is *critical*: there is no honest substitute, because we must never approve money that the network did not authorize. The only acceptable "fallback"
is to defer: answer 202 PENDING, remember the request and finish it when the network is back. It protects the user experience and the data, not the outcome.

**5. How does idempotency interact with retries, and why is it impossible to do safely without it?**
A timeout does not mean the operation failed; it means the *outcome is unknown*. The first attempt may have been executed after we gave up. A retry therefore may execute the
same operation twice, which for payments means charging twice. The only way to tell "the same request again" from "a new request" is a stable identifier, the idempotency key,
that the receiver uses to return the stored result instead of executing again. Without it, retrying is unsafe and not retrying loses payments, so you cannot be both safe and available.
(The key must be carried to every hop, here to the card network as well.)

**6. What does graceful degradation look like for a social feed, a checkout page and a banking balance?**
Social feed: serve a cached or less personalised feed, hide counters and recommendations, keep posting in a queue. Checkout page: keep the purchase path and switch off optional
parts (recommendations, loyalty points, address autocomplete); if payment is slow, accept the order and show "payment pending". Banking balance: show the last known balance
clearly labelled with its timestamp ("as of 10:42") and disable actions that depend on a fresh value; never show a guessed balance as if it were exact.

**7. Payment state is in an in-memory map. What breaks with three gateway instances?**
The idempotency store is per instance, so a retry routed to another instance is a new key there and can authorize again (duplicates; only the card network's own de-duplication saves us).
The PENDING queue lives in one instance: if it restarts, those payments are lost, and other instances cannot show the final result. The bulkhead becomes 3 x 100 concurrent payments
and every breaker learns separately (one instance may be OPEN while the others still hammer the network). Metrics and in-flight counts must be aggregated.
The fix is shared, durable state: an idempotency table or Redis `SET NX` with a unique constraint, a durable queue / outbox for PENDING work, and a decision about consistency
(the subject of Chapter 5).

---

## 6. Submission checklist

* [x] `backpressure/`, `retry-lab/`, `payment-gateway/`, `chaos/`, `leaks/` modules, every line commented in English
* [x] Unit tests, including virtual-time tests (`mvn test`) - 22 tests, all passing (the flaky bulkhead test was stabilised with a warm-up call)
* [x] Three or more Mermaid diagrams (architecture, failure sequences, state machine)
* [x] Measured results in sections 1-4 (raw output in `results/`)
* [x] Charts generated from the raw data by `charts/make-charts.js` (`node charts/make-charts.js`): `charts/backpressure-latency.svg`, `charts/retry-histogram.svg`, `charts/leaks-heap.svg`, `charts/load-test-p99.svg`
* [x] PENDING backlog drained (batch 5,000 x 100 parallel calls, backlog 0 after the load test)
* [x] Load test with repeated idempotency keys (`LoadTestMain dup`: 6,000 requests -> 2,000 card calls)
* [x] Chaos fix and re-run (step 4): bulkhead 400, all four toxics HELD, 0 x 429
* [ ] Not done: heap-dump / MAT screenshot; a 600 s TTL measured over a run longer than 13 minutes; fail-fast time of the open breaker measured inside the load test; a breaker inside the retry (the better chaos fix) was not tested
