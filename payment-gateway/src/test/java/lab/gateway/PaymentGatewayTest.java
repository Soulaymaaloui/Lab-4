package lab.gateway; // Test package mirrors the main package

import io.github.resilience4j.circuitbreaker.CircuitBreaker; // To read the breaker state
import lab.gateway.sim.SimulatedCardNetwork; // Simulated card network
import lab.gateway.sim.SimulatedFraudService; // Simulated fraud service
import org.junit.jupiter.api.AfterEach; // Runs after each test
import org.junit.jupiter.api.Test; // JUnit 5 test annotation
import reactor.core.publisher.Flux; // Reactive stream of 0..N elements

import java.time.Duration; // Time spans
import java.util.HashMap; // Mutable map for configuration overrides
import java.util.List; // List interface
import java.util.Map; // Map interface

import static org.junit.jupiter.api.Assertions.assertEquals; // Equality assertion
import static org.junit.jupiter.api.Assertions.assertNotNull; // Non-null assertion
import static org.junit.jupiter.api.Assertions.assertTrue; // Boolean assertion

class PaymentGatewayTest { // Tests of Exercise C (real time, tiny timeouts so they stay fast)

    private final SimulatedFraudService fraud = new SimulatedFraudService(); // Fraud simulator for this test
    private final SimulatedCardNetwork card = new SimulatedCardNetwork(); // Card simulator for this test
    private PaymentGateway gateway; // Gateway under test

    // Builds a gateway with fast timeouts; "extra" overrides any key of gateway.properties
    private PaymentGateway newGateway(Map<String, String> extra) { // Factory used by the tests
        Map<String, String> o = new HashMap<>(); // Overrides
        o.put("card.timeout.ms", "300"); // Short card attempt timeout
        o.put("card.retry.backoffMs", "10"); // Short backoff
        o.put("card.retry.maxBackoffMs", "50"); // Short max backoff
        o.put("fraud.timeout.ms", "100"); // Short fraud timeout
        o.put("deadline.ms", "2000"); // 2 s overall deadline
        o.putAll(extra); // Test-specific overrides win
        fraud.behaviour().setLatency(Duration.ofMillis(5)); // Fast fraud answers
        card.behaviour().setLatency(Duration.ofMillis(20)); // Fast card answers
        gateway = new PaymentGateway(fraud, card, GatewayConfig.load(o), // Build the gateway
                new GatewayMetrics(new io.micrometer.core.instrument.simple.SimpleMeterRegistry()), false); // Own registry, no background worker
        return gateway; // Return it
    } // End of newGateway

    private static PaymentRequest req(String key) { // Builds a normal request
        return new PaymentRequest(key, "pay-" + key, 1000, "4111-OK"); // Idempotency key, payment id, amount, card
    } // End of req

    @AfterEach // Runs after each test
    void tearDown() { // Cleanup
        if (gateway != null) { // Only if a gateway was created
            gateway.close(); // Stop its background resources
        } // End of if
    } // End of tearDown

    @Test // Marks a test method
    void healthyPaymentIsApproved() { // Happy path
        PaymentResult r = newGateway(Map.of()).apply(req("k1")).block(); // Send one payment
        assertNotNull(r); // An answer was produced
        assertEquals(PaymentStatus.APPROVED, r.status()); // Approved
        assertEquals(200, r.httpStatus()); // HTTP 200
        assertEquals(false, r.manualReview()); // No manual review needed
        assertEquals(1.0, gateway.metrics().requests(PaymentStatus.APPROVED)); // Request counter incremented
    } // End of test

    @Test // Marks a test method
    void concurrentIdenticalRequestsAuthorizeOnlyOnce() { // Requirement 1: idempotency under concurrency
        newGateway(Map.of()); // Build the gateway
        List<PaymentResult> results = Flux.range(0, 20) // Twenty identical requests ...
                .flatMap(i -> gateway.apply(req("same-key")), 20) // ... fired at the same time with the same key
                .collectList().block(); // Collect all answers
        assertEquals(20, results.size()); // Everybody got an answer
        assertTrue(results.stream().allMatch(r -> r.status() == PaymentStatus.APPROVED)); // All identical and approved
        assertEquals(1, card.calls()); // The card network was called ONCE
        assertEquals(1, card.charges()); // One authorization: no duplicate
        PaymentResult replay = gateway.apply(req("same-key")).block(); // A later replay of the same key
        assertEquals(PaymentStatus.APPROVED, replay.status()); // Gets the stored result
        assertEquals(1, card.calls()); // Still no new call
    } // End of test

    @Test // Marks a test method
    void fraudServiceDownMeansManualReviewButPaymentStillGoesThrough() { // Optional dependency
        newGateway(Map.of()); // Build the gateway
        fraud.behaviour().setDown(true); // Fraud service is unreachable
        PaymentResult r = gateway.apply(req("k2")).block(); // Send a payment
        assertEquals(PaymentStatus.APPROVED, r.status()); // The critical path still works
        assertTrue(r.manualReview()); // But the payment is flagged for a human
        assertEquals(1.0, gateway.metrics().fallbacks("fraud")); // The fraud fallback was counted
    } // End of test

    @Test // Marks a test method
    void fraudRejectDeclinesWithoutCallingTheCardNetwork() { // Fraud verdict REJECT
        newGateway(Map.of()); // Build the gateway
        PaymentResult r = gateway.apply(new PaymentRequest("k3", "pay-k3", 2_000_000, "4111-OK")).block(); // Huge amount => REJECT
        assertEquals(PaymentStatus.DECLINED, r.status()); // Declined
        assertEquals(0, card.calls()); // The card network was never contacted
    } // End of test

    @Test // Marks a test method
    void cardDownGivesPendingThenFinishesAfterRecovery() { // Phase 3/4 acceptance: no payment lost
        newGateway(Map.of("card.retry.max", "1")); // One retry only to keep the test short
        card.behaviour().setDown(true); // Card network outage
        PaymentResult r = gateway.apply(req("k4")).block(); // Send a payment
        assertEquals(PaymentStatus.PENDING, r.status()); // Accepted but not finished
        assertEquals(202, r.httpStatus()); // HTTP 202
        assertEquals(1, gateway.pendingJobs()); // A retry job was queued: nothing is lost
        card.behaviour().heal(Duration.ofMillis(20)); // The network recovers
        gateway.drainOnce().block(); // Run the background job once
        assertEquals(0, gateway.pendingJobs()); // Queue is empty again
        PaymentResult finalResult = gateway.apply(req("k4")).block(); // Client retries with the same key
        assertEquals(PaymentStatus.APPROVED, finalResult.status()); // Now it sees the final result
        assertEquals(1, card.charges()); // Charged exactly once
    } // End of test

    @Test // Marks a test method
    void bulkheadRejectsWithTooBusyAndForgetsTheKey() { // Load shedding
        newGateway(Map.of("bulkhead.maxConcurrent", "1", "card.timeout.ms", "5000", "deadline.ms", "10000")); // One payment at a time; generous timeouts so a cold JVM cannot turn the winner into a PENDING
        gateway.apply(req("warm-up")).block(); // Warm up classes and timers: the first request on a cold JVM can take about 1 s
        card.behaviour().setLatency(Duration.ofMillis(300)); // Make the first payment last long enough to overlap
        List<PaymentResult> results = Flux.merge(gateway.apply(req("a")), gateway.apply(req("b"))) // Two different payments at once
                .collectList().block(); // Collect both answers
        List<PaymentStatus> statuses = results.stream().map(PaymentResult::status).toList(); // Only the statuses
        assertTrue(statuses.contains(PaymentStatus.APPROVED)); // One got the slot
        assertTrue(statuses.contains(PaymentStatus.TOO_BUSY)); // The other was shed with 429
        assertEquals(2, gateway.store().size()); // Only the warm-up key and the winner are stored: the 429 key was NOT remembered, so the client can retry it
    } // End of test

    @Test // Marks a test method
    void breakerOpensThenFailsFastWithoutCallingTheCardNetwork() { // Phase 4 acceptance
        newGateway(Map.of("card.cb.minCalls", "5", "card.retry.max", "1")); // Breaker evaluates after 5 calls
        card.behaviour().setDown(true); // Card network outage
        Flux.range(0, 6).concatMap(i -> gateway.apply(req("f" + i))).blockLast(); // Six sequential failing payments
        assertEquals(CircuitBreaker.State.OPEN, gateway.cardBreaker().getState()); // Breaker is OPEN
        long callsBefore = card.calls(); // Network calls so far
        long start = System.nanoTime(); // Start of the fast-fail measurement
        PaymentResult r = gateway.apply(req("f-open")).block(); // Payment while the breaker is OPEN
        long ms = (System.nanoTime() - start) / 1_000_000; // Duration in ms
        assertEquals(PaymentStatus.PENDING, r.status()); // Still a valid answer, nothing lost
        assertEquals(callsBefore, card.calls()); // The network was not called at all
        assertTrue(ms < 100, "fail-fast expected, took " + ms + " ms"); // Target is < 10 ms; 100 ms leaves room for a cold JVM
        assertTrue(gateway.metrics().registry().find("payments.fallback") // Fallback counted ...
                .tag("reason", "circuit_open").counter().count() >= 1.0); // ... under the circuit_open reason (the 6th and the 7th payment)
    } // End of test

    @Test // Marks a test method
    void overallDeadlineTurnsAHangingCallIntoPending() { // Requirement 3
        newGateway(Map.of("card.timeout.ms", "5000", "deadline.ms", "300")); // Attempt timeout longer than the deadline
        card.behaviour().setHang(true); // The card network never answers
        long start = System.nanoTime(); // Start of the measurement
        PaymentResult r = gateway.apply(req("k5")).block(); // Send a payment
        long ms = (System.nanoTime() - start) / 1_000_000; // Duration in ms
        assertEquals(PaymentStatus.PENDING, r.status()); // 202 instead of hanging
        assertTrue(ms >= 290 && ms < 1500, "deadline expected around 300 ms, took " + ms + " ms"); // Cut by the deadline
        assertEquals(1, gateway.pendingJobs()); // And queued for the background job
    } // End of test

    @Test // Marks a test method
    void configurationIsExternalised() { // Requirement 2
        GatewayConfig c = GatewayConfig.load(Map.of("bulkhead.maxConcurrent", "7")); // Override one key
        assertEquals(7, c.bulkheadMaxConcurrent()); // Override applied
        assertEquals(Duration.ofSeconds(3), c.deadline()); // Default read from gateway.properties
        assertEquals(20, c.cardBreaker().minimumCalls()); // Breaker settings come from the file too
    } // End of test

    @Test // Marks a test method
    void metricsAreRegistered() { // Requirement 4
        newGateway(Map.of()); // Build the gateway
        gateway.apply(req("m1")).block(); // One request
        var registry = gateway.metrics().registry(); // The meter registry
        assertNotNull(registry.find("payments.latency").timer()); // Latency timer exists
        assertEquals(1, registry.find("payments.latency").timer().count()); // With one recorded request
        assertNotNull(registry.find("circuitbreaker.state").tag("name", "card").gauge()); // Breaker-state gauge exists
        assertEquals(100.0, registry.find("bulkhead.available").gauge().value()); // Bulkhead gauge: 100 slots, all free again
    } // End of test
} // End of class
