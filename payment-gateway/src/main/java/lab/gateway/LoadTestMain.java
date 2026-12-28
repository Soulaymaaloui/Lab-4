package lab.gateway; // Package of the payment gateway

import io.github.resilience4j.circuitbreaker.CircuitBreaker; // Needed to read breaker states
import lab.gateway.sim.SimulatedCardNetwork; // Simulated card network (with fault knobs)
import lab.gateway.sim.SimulatedFraudService; // Simulated fraud service (with fault knobs)
import reactor.core.publisher.Flux; // Reactive stream of 0..N elements
import reactor.core.publisher.Mono; // Reactive stream of 0..1 element
import reactor.core.scheduler.Schedulers; // Factory of schedulers

import java.time.Duration; // Time spans
import java.util.ArrayList; // Growable list
import java.util.Collections; // Utility methods for collections
import java.util.EnumMap; // Map specialised for enum keys
import java.util.List; // List interface
import java.util.Map; // Map interface
import java.util.concurrent.ConcurrentLinkedQueue; // Lock-free queue safe for many writer threads
import java.util.concurrent.atomic.AtomicInteger; // Thread-safe counter
import java.util.concurrent.atomic.AtomicLong; // Thread-safe counter

// Requirement 6: four load phases against the gateway, driven by a Reactor-based open-loop generator.
// Usage: mvn -pl payment-gateway exec:java -Dexec.mainClass=lab.gateway.LoadTestMain -Dexec.args="180 200"
//        (phase length in seconds = 180 as in the lab, 200 requests per second)
public final class LoadTestMain { // Runs the four phases and prints a Markdown report

    private LoadTestMain() { } // Not meant to be instantiated

    // Everything measured during one phase
    record PhaseReport(String name, long total, Map<PaymentStatus, Long> byStatus, long p99Ms, // Counts and p99
                       long fallbacks, int maxInFlight, long heapMb, List<String> timeline) { } // Fallbacks, in-flight peak, heap, breaker timeline

    public static void main(String[] args) { // Entry point
        if (args.length > 0 && args[0].equals("dup")) { // Mode "dup": only the duplicate-key phase
            SimulatedCardNetwork c = new SimulatedCardNetwork(); // Card simulator whose counters we read
            try (PaymentGateway g = new PaymentGateway(new SimulatedFraudService(), c, GatewayConfig.load())) { // Gateway wired to that card
                runDuplicatePhase(g, c, 2000, 3); // 2,000 keys x 3 copies
            } // End of try
            System.exit(0); // Stop schedulers
        } // End of dup mode
        int phaseSeconds = args.length > 0 ? Integer.parseInt(args[0]) : 180; // Phase duration, 3 minutes by default
        int rps = args.length > 1 ? Integer.parseInt(args[1]) : 200; // Requests per second, 200 by default
        SimulatedFraudService fraud = new SimulatedFraudService(); // Fraud simulator
        SimulatedCardNetwork card = new SimulatedCardNetwork(); // Card simulator
        GatewayConfig cfg = GatewayConfig.load(); // Default externalised configuration
        List<PhaseReport> reports = new ArrayList<>(); // One report per phase

        try (PaymentGateway gateway = new PaymentGateway(fraud, card, cfg)) { // Gateway is closed automatically at the end
            // ---- Phase 1: healthy services
            reports.add(runPhase("1 Healthy", gateway, phaseSeconds, rps, () -> { })); // Nothing to inject
            // ---- Phase 2: fraud service slow (2 s latency)
            reports.add(runPhase("2 Fraud slow (2 s)", gateway, phaseSeconds, rps, // Phase 2
                    () -> fraud.behaviour().setLatency(Duration.ofSeconds(2)))); // Inject 2 s of latency on fraud
            fraud.behaviour().heal(SimulatedFraudService.HEALTHY_LATENCY); // Repair fraud between phases
            // ---- Phase 3: card network 70% failures
            reports.add(runPhase("3 Card 70% failures", gateway, phaseSeconds, rps, // Phase 3
                    () -> card.behaviour().setFailRate(0.7))); // Inject 70% random 503s on the card network
            card.behaviour().heal(SimulatedCardNetwork.HEALTHY_LATENCY); // Repair card between phases
            // ---- Phase 4: card network down for 60 s (scaled with the phase length), then recovers
            long downSeconds = Math.max(1, phaseSeconds / 3); // 60 s when the phase lasts 180 s
            reports.add(runPhase("4 Card down then recovery", gateway, phaseSeconds, rps, () -> { // Phase 4
                card.behaviour().setDown(true); // Total outage starts now
                Schedulers.parallel().schedule(() -> card.behaviour().setDown(false), downSeconds, java.util.concurrent.TimeUnit.SECONDS); // Recovery
            })); // End of phase 4
            // Phase 5 (extra): clients that retry with the SAME Idempotency-Key, to prove no duplicate authorization
            runDuplicatePhase(gateway, card, 2000, 3); // 2,000 distinct keys, each sent 3 times at once
            // Wait for the background job to finish the PENDING payments left by phases 3 and 4
            long drainStart = System.nanoTime(); // Start of the wait
            int backlogAtEnd = gateway.pendingJobs(); // Backlog when the load stopped
            while (gateway.pendingJobs() > 0 && System.nanoTime() - drainStart < 120_000_000_000L) { // Wait at most 120 s
                try { Thread.sleep(500); } catch (InterruptedException e) { Thread.currentThread().interrupt(); break; } // Poll twice a second
            } // End of wait loop
            System.out.println("\nPENDING backlog when the load stopped: " + backlogAtEnd); // Size of the backlog
            System.out.println("PENDING payments still queued after waiting: " + gateway.pendingJobs() // Should be 0
                    + " (waited " + (System.nanoTime() - drainStart) / 1_000_000 + " ms)"); // How long the drain took
        } // End of try-with-resources

        printReport(reports); // Show the Markdown report
        System.exit(0); // Stop any scheduler thread still alive
    } // End of main

    static PhaseReport runPhase(String name, PaymentGateway gateway, int seconds, int rps, Runnable inject) { // One phase
        long fallbackBefore = (long) (gateway.metrics().fallbacks("fraud") + gateway.metrics().fallbacks("card")); // Counter value at phase start
        ConcurrentLinkedQueue<Long> latencies = new ConcurrentLinkedQueue<>(); // Latency of each request in ms
        Map<PaymentStatus, AtomicLong> counts = new EnumMap<>(PaymentStatus.class); // Count per status
        for (PaymentStatus s : PaymentStatus.values()) { // Create one counter per status
            counts.put(s, new AtomicLong()); // Start at zero
        } // End of loop
        AtomicInteger inFlight = new AtomicInteger(); // Requests currently being processed
        AtomicInteger maxInFlight = new AtomicInteger(); // Peak of the previous counter (must plateau, not climb)
        List<String> timeline = Collections.synchronizedList(new ArrayList<>()); // Breaker timeline, one line per second
        long phaseStart = System.nanoTime(); // Phase origin

        inject.run(); // Apply the fault of this phase

        // Sampler: every second record breaker states and the in-flight peak
        var sampler = Flux.interval(Duration.ofSeconds(1)).doOnNext(tick -> { // Runs once a second
            maxInFlight.accumulateAndGet(inFlight.get(), Math::max); // Update the peak
            timeline.add("t=" + (tick + 1) + "s fraud=" + state(gateway.fraudBreaker()) // Fraud breaker state
                    + " card=" + state(gateway.cardBreaker()) + " inFlight=" + inFlight.get()); // Card breaker state and in-flight
        }).subscribe(); // Start sampling

        Flux.interval(Duration.ofMillis(Math.max(1, 1000 / rps))) // Open-loop generator: a new request every 1000/rps ms, whatever the latency
                .onBackpressureDrop() // The generator must never wait for the gateway
                .take(Duration.ofSeconds(seconds)) // Phase duration
                .flatMap(i -> { // Fire one payment per tick
                    PaymentRequest req = new PaymentRequest( // Unique idempotency key per request
                            name + "-" + i, "pay-" + name.charAt(0) + "-" + i, 1000 + i % 500, "4111-OK"); // Key, payment id, amount, card
                    long start = System.nanoTime(); // Request start
                    inFlight.incrementAndGet(); // One more in flight
                    return gateway.apply(req) // Send it
                            .doOnNext(r -> { // Answer received
                                latencies.add((System.nanoTime() - start) / 1_000_000); // Record latency
                                counts.get(r.status()).incrementAndGet(); // Record status
                            }) // End of doOnNext
                            .doFinally(sig -> inFlight.decrementAndGet()); // Always decrement, even on cancel
                }, 100_000) // Very high concurrency: the bulkhead, not the driver, must limit the load
                .then(Mono.delay(Duration.ofSeconds(4))) // Drain: wait for the slowest requests (deadline is 3 s)
                .block(); // Wait for the end of the phase
        sampler.dispose(); // Stop sampling

        System.gc(); // Ask for a collection so the heap figure reflects live data (a hint, not a guarantee)
        Runtime rt = Runtime.getRuntime(); // JVM runtime
        long heapMb = (rt.totalMemory() - rt.freeMemory()) / (1024 * 1024); // Used heap after GC
        List<Long> sorted = new ArrayList<>(latencies); // Copy to sort
        Collections.sort(sorted); // Ascending
        long p99 = sorted.isEmpty() ? 0 : sorted.get((int) Math.ceil(0.99 * sorted.size()) - 1); // 99th percentile
        long fallbackAfter = (long) (gateway.metrics().fallbacks("fraud") + gateway.metrics().fallbacks("card")); // Counter at phase end
        Map<PaymentStatus, Long> byStatus = new EnumMap<>(PaymentStatus.class); // Plain longs for the report
        counts.forEach((s, c) -> byStatus.put(s, c.get())); // Copy the counters
        System.out.println("phase done: " + name + " in " + (System.nanoTime() - phaseStart) / 1_000_000_000 + " s"); // Progress line
        return new PhaseReport(name, sorted.size(), byStatus, p99, fallbackAfter - fallbackBefore, // Build the report
                maxInFlight.get(), heapMb, timeline); // Add the in-flight peak, heap and timeline
    } // End of runPhase

    // Sends every key `copies` times at the same moment and checks the card network saw each key about once
    static void runDuplicatePhase(PaymentGateway gateway, SimulatedCardNetwork card, int keys, int copies) { // Idempotency proof
        long callsBefore = card.calls(); // Card calls before the phase
        long chargesBefore = card.charges(); // Authorizations before the phase
        AtomicLong divergent = new AtomicLong(); // Keys whose copies got different answers
        Flux.range(0, keys) // One element per distinct key
                .flatMap(k -> Flux.range(0, copies) // `copies` concurrent requests with the same key
                        .flatMap(c -> gateway.apply(new PaymentRequest("dup-" + k, "pay-dup-" + k, 1000, "4111-OK"))) // Same key, same payment
                        .collectList() // Gather the answers of the copies
                        .doOnNext(list -> { // Compare them
                            if (list.stream().map(PaymentResult::status).distinct().count() > 1) { // Different statuses for the same key?
                                divergent.incrementAndGet(); // Count the anomaly
                            } // End of if
                        }), 20) // 20 keys at a time: copies of a key share one bulkhead slot, so 20 slots stay below the limit of 100
                .blockLast(); // Wait for all of them
        long calls = card.calls() - callsBefore; // Card calls made by the phase
        long charges = card.charges() - chargesBefore; // Authorizations applied by the phase
        System.out.printf("%nDuplicate-key phase: %d keys x %d copies = %d requests -> %d card calls, %d authorizations, %d keys with divergent answers%n", // Report
                keys, copies, keys * copies, calls, charges, divergent.get()); // Values
    } // End of runDuplicatePhase

    static String state(CircuitBreaker cb) { // Short name of a breaker state
        return cb.getState().name(); // CLOSED, OPEN or HALF_OPEN
    } // End of state

    static void printReport(List<PhaseReport> reports) { // Markdown output ready to paste in REPORT.md
        System.out.println("\n| Phase | Requests | Success rate | p99 (ms) | % fallback | 429 | Max in flight | Heap after GC (MB) |"); // Header
        System.out.println("|---|---|---|---|---|---|---|---|"); // Separator
        for (PhaseReport r : reports) { // One row per phase
            long ok = r.byStatus().get(PaymentStatus.APPROVED) + r.byStatus().get(PaymentStatus.DECLINED); // Final answers
            long pending = r.byStatus().get(PaymentStatus.PENDING); // Accepted but not finished
            System.out.printf("| %s | %d | %.1f%% final, %.1f%% pending | %d | %.1f%% | %d | %d | %d |%n", // Row
                    r.name(), r.total(), 100.0 * ok / r.total(), 100.0 * pending / r.total(), // Name, total, success and pending rates
                    r.p99Ms(), 100.0 * r.fallbacks() / r.total(), r.byStatus().get(PaymentStatus.TOO_BUSY), // p99, fallback share, 429 count
                    r.maxInFlight(), r.heapMb()); // In-flight peak and heap
        } // End of loop
        for (PhaseReport r : reports) { // Breaker timelines
            System.out.println("\n### Circuit-state timeline: " + r.name()); // Title
            r.timeline().forEach(System.out::println); // One line per second
        } // End of loop
    } // End of printReport
} // End of class
