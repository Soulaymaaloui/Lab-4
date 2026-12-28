package lab.backpressure; // Test package mirrors the main package

import org.junit.jupiter.api.Test; // JUnit 5 test annotation
import reactor.core.publisher.Flux; // Reactive stream of 0..N elements
import reactor.test.StepVerifier; // Reactor's test utility for reactive streams

import java.time.Duration; // Time spans

import static org.junit.jupiter.api.Assertions.assertEquals; // Equality assertion
import static org.junit.jupiter.api.Assertions.assertTrue; // Boolean assertion

class BackpressureTest { // Tests of Exercise A

    @Test // Marks a test method
    void intervalWithoutStrategyOverflowsWhenDemandIsExhausted() { // Task 1: the baseline must fail
        StepVerifier.create(Flux.interval(Duration.ofMillis(1)), 1) // Subscribe requesting only 1 item
                .expectNext(0L) // The first tick is delivered because we had demand for it
                .expectErrorMatches(e -> e.getMessage().contains("lack of requests")) // The second tick finds no demand => overflow error
                .verify(Duration.ofSeconds(3)); // Fail the test if nothing happens within 3 seconds
    } // End of test

    @Test // Marks a test method
    void batchSubscriberRequestsTenItemsAtATime() { // Task 4: custom subscriber behaviour
        BatchSubscriber<Integer> sub = new BatchSubscriber<>(10, i -> { }); // No-op work per item
        Flux.range(1, 25).subscribe(sub); // Source is synchronous, so everything completes immediately
        assertEquals(25, sub.processedCount()); // All 25 items were processed
        assertEquals(3, sub.requestCount()); // Initial request + one after item 10 + one after item 20
    } // End of test

    @Test // Marks a test method
    void dropStrategyLosesItemsWhenConsumerHasNoDemand() { // onBackpressureDrop semantics
        // onBackpressureDrop() requests Long.MAX_VALUE upstream, so a synchronous range pushes all 100 items at once;
        // only the 5 requested by the downstream are delivered and the other 95 are dropped.
        long[] dropped = {0}; // Mutable counter captured by the lambda
        StepVerifier.create(Flux.range(1, 100).onBackpressureDrop(i -> dropped[0]++), 5) // Count the drops
                .expectNext(1, 2, 3, 4, 5) // Only the requested items arrive
                .expectComplete() // The stream completes after the drops
                .verify(); // Run the verification
        assertTrue(dropped[0] >= 90, "most of the 100 items should have been dropped, got " + dropped[0]); // 95 expected
    } // End of test
} // End of class
