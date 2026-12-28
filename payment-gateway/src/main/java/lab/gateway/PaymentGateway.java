package lab.gateway; // Package of the payment gateway

import io.github.resilience4j.bulkhead.Bulkhead; // Limits the number of concurrent payments
import io.github.resilience4j.bulkhead.BulkheadConfig; // Bulkhead settings builder
import io.github.resilience4j.bulkhead.BulkheadFullException; // Thrown when the bulkhead rejects a call
import io.github.resilience4j.circuitbreaker.CallNotPermittedException; // Thrown when a breaker is OPEN
import io.github.resilience4j.circuitbreaker.CircuitBreaker; // Circuit breaker
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig; // Circuit breaker settings builder
import io.github.resilience4j.reactor.bulkhead.operator.BulkheadOperator; // Applies a bulkhead to a Mono/Flux
import io.github.resilience4j.reactor.circuitbreaker.operator.CircuitBreakerOperator; // Applies a breaker to a Mono/Flux
import io.micrometer.core.instrument.Gauge; // Metric sampled on demand
import io.micrometer.core.instrument.simple.SimpleMeterRegistry; // In-memory registry used by the default constructor
import org.slf4j.Logger; // SLF4J logger
import org.slf4j.LoggerFactory; // Logger factory
import reactor.core.Disposable; // Handle to cancel a subscription
import reactor.core.publisher.Flux; // Reactive stream of 0..N elements
import reactor.core.publisher.Mono; // Reactive stream of 0..1 element
import reactor.util.context.Context; // Immutable key/value map that travels with a subscription
import reactor.util.retry.Retry; // Retry specifications

import java.io.IOException; // Network-type failure => retryable
import java.time.Duration; // Time spans
import java.util.ArrayList; // Growable list
import java.util.List; // List interface
import java.util.UUID; // Random identifiers (trace ids)
import java.util.concurrent.ArrayBlockingQueue; // Bounded thread-safe queue
import java.util.concurrent.BlockingQueue; // Queue interface
import java.util.concurrent.TimeoutException; // Produced by Mono.timeout => retryable
import java.util.function.Function; // Function with one input

// POST /payments as a plain function. Order from outermost to innermost, exactly as in the lab diagram:
//   idempotency -> bulkhead -> [overall deadline] -> fraud (breaker -> timeout) -> card (breaker -> retry -> timeout)
public final class PaymentGateway implements Function<PaymentRequest, Mono<PaymentResult>>, AutoCloseable { // Main class

    private static final Logger log = LoggerFactory.getLogger(PaymentGateway.class); // Logger of this class

    private record RetryJob(PaymentRequest request, boolean manualReview, int attempt) { } // A PENDING payment waiting to be finished

    private final FraudService fraud; // Optional dependency
    private final CardNetwork card; // Critical dependency
    private final GatewayConfig cfg; // Externalised configuration
    private final GatewayMetrics metrics; // Micrometer meters
    private final CircuitBreaker fraudBreaker; // Breaker around the fraud service
    private final CircuitBreaker cardBreaker; // Breaker around the card network
    private final Bulkhead bulkhead; // Concurrency limiter for whole payments
    private final IdempotencyStore store; // Idempotency-Key -> in-flight/finished result
    private final BlockingQueue<RetryJob> retryQueue; // PENDING payments to be finished in the background
    private final Disposable retryWorker; // The background job subscription (null when disabled)

    public PaymentGateway(FraudService fraud, CardNetwork card, GatewayConfig cfg) { // Default: own registry, worker enabled
        this(fraud, card, cfg, new GatewayMetrics(new SimpleMeterRegistry()), true); // Delegate to the full constructor
    } // End of constructor

    public PaymentGateway(FraudService fraud, CardNetwork card, GatewayConfig cfg, // Full constructor
                          GatewayMetrics metrics, boolean startRetryWorker) { // Metrics and a switch for the background job
        this.fraud = fraud; // Store the fraud port
        this.card = card; // Store the card port
        this.cfg = cfg; // Store the configuration
        this.metrics = metrics; // Store the metrics
        this.fraudBreaker = CircuitBreaker.of("fraud", breakerConfig(cfg.fraudBreaker())); // Build the fraud breaker
        this.cardBreaker = CircuitBreaker.of("card", breakerConfig(cfg.cardBreaker())); // Build the card breaker
        this.bulkhead = Bulkhead.of("payments", BulkheadConfig.custom() // Build the bulkhead
                .maxConcurrentCalls(cfg.bulkheadMaxConcurrent()) // Maximum 100 concurrent payments by default
                .maxWaitDuration(cfg.bulkheadMaxWait()) // 0 => reject immediately instead of queueing
                .build()); // Finish the config
        this.store = new IdempotencyStore(cfg.idempotencyTtl()); // Bounded idempotency store
        this.retryQueue = new ArrayBlockingQueue<>(cfg.retryQueueCapacity()); // Bounded queue of PENDING payments
        metrics.bindBreaker("fraud", fraudBreaker); // Gauge: fraud breaker state
        metrics.bindBreaker("card", cardBreaker); // Gauge: card breaker state
        metrics.bindBulkhead("payments", bulkhead); // Gauge: free bulkhead slots
        Gauge.builder("retryjob.pending", retryQueue, BlockingQueue::size).register(metrics.registry()); // Gauge: PENDING payments waiting
        this.retryWorker = startRetryWorker ? startWorker() : null; // Start the background job if requested
    } // End of constructor

    private static CircuitBreakerConfig breakerConfig(GatewayConfig.BreakerConfig b) { // Translate our settings to Resilience4j
        return CircuitBreakerConfig.custom() // Start the builder
                .slidingWindowType(CircuitBreakerConfig.SlidingWindowType.TIME_BASED) // Window measured in seconds, not calls
                .slidingWindowSize(b.windowSeconds()) // 10 s for fraud, 30 s for card
                .minimumNumberOfCalls(b.minimumCalls()) // 20 calls before the failure rate counts
                .failureRateThreshold(b.failureRatePercent()) // 50% failures opens the breaker
                .waitDurationInOpenState(b.waitInOpen()) // Stay OPEN this long
                .permittedNumberOfCallsInHalfOpenState(b.halfOpenCalls()) // Trial calls when probing
                .automaticTransitionFromOpenToHalfOpenEnabled(true) // Move to HALF_OPEN by itself, without waiting for a call
                .slowCallDurationThreshold(b.slowCall()) // Must be lower than the timeout, otherwise slow calls are never counted
                .build(); // Finish the config
    } // End of breakerConfig

    // ---------------------------------------------------------------- entry point

    @Override // From Function
    public Mono<PaymentResult> apply(PaymentRequest req) { // Handle one POST /payments
        return Mono.defer(() -> { // defer so the timer starts at subscription, not at assembly
            long start = System.nanoTime(); // Start of the request
            return store.getOrCompute(req.idempotencyKey(), () -> process(req)) // Same key => same Mono => one authorization
                    .doOnNext(r -> { // Runs for every answer, including replays of a stored result
                        metrics.recordResult(r.status()); // Counter by status
                        metrics.recordLatency(Duration.ofNanos(System.nanoTime() - start)); // Latency timer
                    }); // End of doOnNext
        }); // End of defer
    } // End of apply

    // Builds the work for ONE new idempotency key; it is wrapped in cache() by the store so it runs at most once
    private Mono<PaymentResult> process(PaymentRequest req) { // The real pipeline
        String traceId = UUID.randomUUID().toString(); // Correlation id of this request
        return pipeline(req) // Bulkhead + deadline + fraud + card
                .doOnNext(r -> { // After the answer is known
                    if (r.status() == PaymentStatus.TOO_BUSY) { // A 429 is a temporary refusal ...
                        store.remove(req.idempotencyKey()); // ... so it must NOT be remembered: the client may retry with the same key
                    } // End of if
                }) // End of doOnNext
                .doOnEach(StructuredLog.event(log, "payment.done")) // Log the final answer with paymentId/traceId from the Context
                .contextWrite(Context.of("paymentId", req.paymentId(), "traceId", traceId)); // Put the ids in the Context for every operator above
    } // End of process

    private Mono<PaymentResult> pipeline(PaymentRequest req) { // Bulkhead -> deadline -> fraud -> card
        Mono<PaymentResult> core = checkFraud(req) // Step 1: optional fraud check (never fails: it has a fallback)
                .flatMap(verdict -> verdict == FraudVerdict.REJECT // Step 2: look at the verdict
                        ? Mono.just(new PaymentResult(req.paymentId(), PaymentStatus.DECLINED, false)) // Fraud: decline without touching the card network
                        : authorize(req, verdict == FraudVerdict.REVIEW)) // Otherwise authorize; REVIEW flags the payment for a human
                .timeout(cfg.deadline()) // Overall deadline of 3 s for everything above
                .onErrorResume(TimeoutException.class, e -> { // Deadline exceeded
                    metrics.recordFallback("card", "deadline"); // Count it
                    enqueue(new RetryJob(req, false, 1)); // The card network may still have received the request: finish it in the background
                    return Mono.just(new PaymentResult(req.paymentId(), PaymentStatus.PENDING, false)); // Answer 202 instead of hanging
                }); // End of deadline handling
        return core // Now add the bulkhead around everything
                .transformDeferred(BulkheadOperator.of(bulkhead)) // Reserve one of the 100 slots for the whole payment
                .onErrorResume(BulkheadFullException.class, e -> { // No free slot
                    log.warn("event=bulkhead.full paymentId={}", req.paymentId()); // Load is being shed (this log has no Context yet, so the id is explicit)
                    return Mono.just(new PaymentResult(req.paymentId(), PaymentStatus.TOO_BUSY, false)); // HTTP 429
                }) // End of bulkhead handling
                .onErrorResume(e -> { // Safety net: nothing may escape as an unhandled error
                    log.error("event=unexpected paymentId={} error={}", req.paymentId(), e.toString()); // Make the bug visible
                    enqueue(new RetryJob(req, false, 1)); // Never lose the payment: finish it in the background
                    return Mono.just(new PaymentResult(req.paymentId(), PaymentStatus.PENDING, false)); // 202
                }); // End of safety net
    } // End of pipeline

    // ---------------------------------------------------------------- fraud (optional dependency)

    private Mono<FraudVerdict> checkFraud(PaymentRequest req) { // Breaker -> timeout -> call, fallback REVIEW
        return Mono.defer(() -> fraud.check(req)) // The remote call
                .timeout(cfg.fraudTimeout()) // 150 ms per call: a slow fraud service fails fast
                .transformDeferred(CircuitBreakerOperator.of(fraudBreaker)) // Outside the timeout so timeouts count as failures
                .doOnEach(StructuredLog.event(log, "fraud.checked")) // Structured log
                .onErrorResume(CallNotPermittedException.class, e -> { // Breaker is OPEN: not a service failure, the call was never made
                    metrics.recordFallback("fraud", "circuit_open"); // Count it under its own reason
                    return Mono.just(FraudVerdict.REVIEW); // Fallback score: manual review
                }) // End of OPEN handling
                .onErrorResume(e -> { // Real failure: 503, timeout, reset ...
                    metrics.recordFallback("fraud", "failure"); // Count it
                    return Mono.just(FraudVerdict.REVIEW); // Fallback score: manual review
                }); // End of failure handling
    } // End of checkFraud

    // ---------------------------------------------------------------- card network (critical dependency)

    private Mono<CardResponse> cardCall(PaymentRequest req) { // Breaker -> retry -> timeout -> call (no fallback here)
        return Mono.defer(() -> card.authorize(req)) // The remote call, re-executed on every retry
                .timeout(cfg.cardTimeout()) // 1 s per attempt, placed BEFORE retryWhen
                .retryWhen(Retry.backoff(cfg.cardRetries(), cfg.cardBackoff()) // 2 retries, 100 ms base, doubling
                        .maxBackoff(cfg.cardMaxBackoff()) // Never wait more than 2 s
                        .jitter(1.0) // Spread retries so callers do not synchronise
                        .filter(PaymentGateway::isRetryable)) // Only transient errors; CallNotPermitted is outside this operator
                .transformDeferred(CircuitBreakerOperator.of(cardBreaker)) // Outside the retry: one breaker outcome per payment
                .doOnEach(StructuredLog.event(log, "card.authorized")); // Structured log
    } // End of cardCall

    private Mono<PaymentResult> authorize(PaymentRequest req, boolean review) { // Card call plus the PENDING fallback
        return cardCall(req) // Breaker + retry + timeout + call
                .map(resp -> new PaymentResult(req.paymentId(), // Translate the card answer ...
                        resp == CardResponse.APPROVED ? PaymentStatus.APPROVED : PaymentStatus.DECLINED, review)) // ... into our status
                .onErrorResume(CallNotPermittedException.class, e -> { // Breaker OPEN: fail fast (< 10 ms)
                    metrics.recordFallback("card", "circuit_open"); // Count it
                    enqueue(new RetryJob(req, review, 1)); // Finish it later
                    return Mono.just(new PaymentResult(req.paymentId(), PaymentStatus.PENDING, review)); // 202: nothing is lost
                }) // End of OPEN handling
                .onErrorResume(e -> { // Retries exhausted or non-retryable error
                    metrics.recordFallback("card", "failure"); // Count it
                    enqueue(new RetryJob(req, review, 1)); // Finish it later
                    return Mono.just(new PaymentResult(req.paymentId(), PaymentStatus.PENDING, review)); // 202: nothing is lost
                }); // End of failure handling
    } // End of authorize

    static boolean isRetryable(Throwable t) { // Which card errors deserve a retry
        return t instanceof IOException || t instanceof TimeoutException; // Network errors and timeouts only
    } // End of isRetryable

    // ---------------------------------------------------------------- background job for PENDING payments

    private void enqueue(RetryJob job) { // Put a PENDING payment in the queue
        if (!retryQueue.offer(job)) { // offer never blocks; false means the queue is full
            metrics.recordFallback("retryjob", "queue_full"); // Make the loss visible in the metrics
            log.error("event=retryjob.queue_full paymentId={}", job.request().paymentId()); // And in the logs
        } // End of if
    } // End of enqueue

    private Disposable startWorker() { // Start the periodic job
        return Flux.interval(cfg.retryJobInterval()) // Tick every few seconds
                .onBackpressureDrop() // If a run is slow, skip ticks instead of failing
                .concatMap(tick -> drainOnce().onErrorResume(e -> Mono.just(0L))) // One run at a time; a failed run must not kill the job
                .subscribe(); // Start it
    } // End of startWorker

    // Processes the currently queued PENDING payments once; public so tests can drive it without waiting
    public Mono<Long> drainOnce() { // Returns the number of jobs processed
        List<RetryJob> batch = new ArrayList<>(); // Jobs taken from the queue
        retryQueue.drainTo(batch, cfg.retryBatchSize()); // Take at most batchSize jobs (5,000 by default)
        return Flux.fromIterable(batch) // Go through them
                .flatMap(this::runJob, cfg.retryConcurrency()) // At most 100 card calls in parallel by default
                .then(Mono.just((long) batch.size())); // Report how many were processed
    } // End of drainOnce

    private Mono<Void> runJob(RetryJob job) { // Try to finish one PENDING payment
        PaymentRequest req = job.request(); // The original request (same idempotency key, so the network de-duplicates)
        return cardCall(req) // Same protected call as the live path
                .doOnNext(resp -> store.replace(req.idempotencyKey(), // Replace the stored 202 by the final answer
                        new PaymentResult(req.paymentId(), // Same payment id
                                resp == CardResponse.APPROVED ? PaymentStatus.APPROVED : PaymentStatus.DECLINED, // Final status
                                job.manualReview()))) // Keep the manual-review flag
                .then() // Ignore the value, keep only completion
                .onErrorResume(e -> { // Still failing
                    if (job.attempt() < cfg.retryJobMaxAttempts()) { // Attempts left?
                        int next = e instanceof CallNotPermittedException ? job.attempt() : job.attempt() + 1; // An OPEN breaker never tried: do not burn an attempt
                        enqueue(new RetryJob(req, job.manualReview(), next)); // Try again on the next run
                    } else { // No attempts left
                        metrics.recordFallback("retryjob", "abandoned"); // Visible in metrics
                        log.error("event=retryjob.abandoned paymentId={}", req.paymentId()); // Visible in logs, needs a human
                    } // End of if/else
                    return Mono.empty(); // The job itself never fails
                }); // End of error handling
    } // End of runJob

    // ---------------------------------------------------------------- accessors used by tests, the load test and the chaos experiment

    public CircuitBreaker fraudBreaker() { return fraudBreaker; } // Fraud breaker
    public CircuitBreaker cardBreaker() { return cardBreaker; } // Card breaker
    public Bulkhead bulkhead() { return bulkhead; } // Bulkhead
    public GatewayMetrics metrics() { return metrics; } // Metrics
    public IdempotencyStore store() { return store; } // Idempotency store
    public int pendingJobs() { return retryQueue.size(); } // Number of PENDING payments waiting

    @Override // From AutoCloseable
    public void close() { // Release background resources
        if (retryWorker != null) { // Only if the worker was started
            retryWorker.dispose(); // Stop the periodic job
        } // End of if
        store.close(); // Stop the idempotency cleanup
    } // End of close
} // End of class
