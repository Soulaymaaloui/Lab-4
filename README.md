# Lab 4 - Advanced Reactive Patterns & Error Handling (solution)

Java 17 + Project Reactor 3.6 + Resilience4j 2.2 + Micrometer. Every line of Java and every line of `gateway.properties` is commented in English.

| Folder | Exercise | Main classes |
|---|---|---|
| `backpressure/` | A - backpressure experiments | `BackpressureLab`, `BatchSubscriber`, `SubscriberComparison` |
| `retry-lab/` | B - retry, timeout, fallback | `FlakyService`, `ResilientCaller`, `RetryLabMain` |
| `payment-gateway/` | C - resilient payment gateway | `PaymentGateway`, `IdempotencyStore`, `GatewayMetrics`, `GatewayConfig`, `LoadTestMain`, `sim/*` |
| `chaos/` | D, part A - chaos experiment | `ChaosExperiment` |
| `leaks/` | D, part B - leak hunt | `LeakyQuoteService` (starter), `QuoteService` (fixed), `LeakDemo` |
| `results/` | raw output of every experiment | |
| `REPORT.md` | tables, diagrams, reflection answers | |

```bash
mvn test        # 22 unit tests, including the virtual-time StepVerifier tests
mvn install -DskipTests   # needed once so that `chaos` can see `payment-gateway`
```

The commands that run each experiment are listed in section 0 of `REPORT.md`.
