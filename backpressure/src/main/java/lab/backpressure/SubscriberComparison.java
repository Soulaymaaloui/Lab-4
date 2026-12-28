package lab.backpressure; // Same package as the other backpressure classes

import reactor.core.publisher.Flux; // Reactive stream of 0..N elements

import java.util.concurrent.atomic.AtomicInteger; // Thread-safe counter

// Task 4 (second half): compare the custom BatchSubscriber with the built-in limitRate(10)
public final class SubscriberComparison { // Utility class with a main method

    private SubscriberComparison() { } // Not meant to be instantiated

    public static void main(String[] args) { // Entry point
        int items = 1_000; // Number of elements pushed through each variant

        // ---- Variant 1: custom subscriber requesting 10 items at a time ----
        AtomicInteger upstreamRequests1 = new AtomicInteger(); // Counts request(n) calls seen by the source
        BatchSubscriber<Integer> custom = new BatchSubscriber<>(10, i -> BackpressureLab.sleep(1)); // 1 ms of work per item
        long t1 = System.nanoTime(); // Start time of variant 1
        Flux.range(0, items) // Source that respects demand
                .doOnRequest(n -> upstreamRequests1.incrementAndGet()) // Record every demand signal sent upstream
                .subscribe(custom); // Subscribe our custom subscriber (runs synchronously on this thread)
        long ms1 = (System.nanoTime() - t1) / 1_000_000; // Elapsed time of variant 1 in ms

        // ---- Variant 2: built-in limitRate(10) ----
        AtomicInteger upstreamRequests2 = new AtomicInteger(); // Counts request(n) calls seen by the source
        long t2 = System.nanoTime(); // Start time of variant 2
        Flux.range(0, items) // Same source
                .doOnRequest(n -> upstreamRequests2.incrementAndGet()) // Record every demand signal sent upstream
                .limitRate(10) // Prefetch 10, then replenish after 75% (about 8 items) are consumed
                .doOnNext(i -> BackpressureLab.sleep(1)) // Same 1 ms of work per item
                .blockLast(); // Wait for completion
        long ms2 = (System.nanoTime() - t2) / 1_000_000; // Elapsed time of variant 2 in ms

        System.out.println("custom BatchSubscriber : requests=" + upstreamRequests1 + " time=" + ms1 + " ms"); // Result of variant 1
        System.out.println("limitRate(10)          : requests=" + upstreamRequests2 + " time=" + ms2 + " ms"); // Result of variant 2
        // Expected: the custom subscriber makes ~100 requests of 10 and has a "stop and wait" rhythm;
        // limitRate makes ~125 requests of 8 (75% replenishment) so the source is never idle: slightly more throughput.
        System.out.println("custom processed=" + custom.processedCount() + " requests=" + custom.requestCount()); // Sanity check
    } // End of main
} // End of class
