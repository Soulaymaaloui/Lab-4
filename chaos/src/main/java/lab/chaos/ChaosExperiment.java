package lab.chaos; // Package of the chaos experiment

import lab.gateway.GatewayConfig; // Externalised gateway configuration
import lab.gateway.PaymentGateway; // The system under test
import lab.gateway.PaymentRequest; // Request type
import lab.gateway.PaymentResult; // Response type
import lab.gateway.sim.SimulatedCardNetwork; // Simulated card network (our "Toxiproxy": it has fault-injection knobs)
import lab.gateway.sim.SimulatedFraudService; // Simulated fraud service
import reactor.core.publisher.Flux; // Reactive stream of 0..N elements
import reactor.core.publisher.Mono; // Reactive stream of 0..1 element

import java.time.Duration; // Time spans
import java.util.ArrayList; // Growable list
import java.util.Collections; // Utility methods for collections
import java.util.List; // List interface
import java.util.concurrent.ConcurrentLinkedQueue; // Lock-free queue safe for many writer threads
import java.util.concurrent.atomic.AtomicLong; // Thread-safe counter
import java.util.function.Consumer; // Function with one input and no output

// Part A of the bonus: we use our OWN in-process fault-injection proxy (the knobs of FlakyDownstream) instead of Toxiproxy,
// which the lab explicitly allows. Each "toxic" mirrors a Toxiproxy toxic: latency, reset_peer, bandwidth, timeout.
//
// Hypothesis: "With the card network at +2 s latency, the gateway still responds within 3 s for 99% of requests and never loses a payment."
public final class ChaosExperiment { // Runs every toxic one at a time and checks the hypothesis

    private static final int REQUESTS = 300; // Requests per toxic
    private static final Duration SLA = Duration.ofSeconds(3); // The promised response time
    private static final Duration TOLERANCE = Duration.ofMillis(250); // Scheduler / GC jitter allowed on top of the SLA when measuring

    private ChaosExperiment() { } // Not meant to be instantiated

    record Outcome(String toxic, double withinSlaPercent, double servedPercent, long lost, long approved, long pending, long declined, long tooBusy, long p99Ms) { } // One table row

    public static void main(String[] args) { // Entry point
        List<Outcome> table = new ArrayList<>(); // Collected rows
        // Each toxic is a name plus the action that applies it to the card network
        table.add(run("latency +2 s", card -> card.behaviour().setLatency(Duration.ofMillis(2200)))); // Normal 200 ms + 2 s
        table.add(run("reset_peer", card -> card.behaviour().setReset(true))); // Connection reset after 50 ms
        table.add(run("bandwidth limit (slow, 800 ms)", card -> card.behaviour().setLatency(Duration.ofMillis(800)))); // Throttled transfer: slow but under the 1 s timeout
        table.add(run("timeout (black hole)", card -> card.behaviour().setHang(true))); // Never answers

        System.out.println("| Toxic | Within " + SLA.toSeconds() + " s (+250 ms tolerance) | Served (not 429) | Lost | APPROVED | PENDING | DECLINED | 429 | p99 (ms) | Hypothesis |"); // Header
        System.out.println("|---|---|---|---|---|---|---|---|---|---|"); // Separator
        for (Outcome o : table) { // One row per toxic
            boolean held = o.withinSlaPercent() >= 99.0 && o.lost() == 0 && o.servedPercent() >= 99.0; // The lab hypothesis, plus: a 429 is a fast answer but the payment was NOT served, so it must not count as success
            System.out.printf("| %s | %.1f%% | %.1f%% | %d | %d | %d | %d | %d | %d | %s |%n", // Row
                    o.toxic(), o.withinSlaPercent(), o.servedPercent(), o.lost(), o.approved(), o.pending(), o.declined(), o.tooBusy(), o.p99Ms(), // Values
                    held ? "HELD" : "BROKEN"); // Verdict
        } // End of loop
        System.exit(0); // Stop any scheduler thread still alive
    } // End of main

    static Outcome run(String toxic, Consumer<SimulatedCardNetwork> inject) { // One experiment
        SimulatedFraudService fraud = new SimulatedFraudService(); // Fresh fraud simulator (healthy)
        SimulatedCardNetwork card = new SimulatedCardNetwork(); // Fresh card simulator
        ConcurrentLinkedQueue<Long> latencies = new ConcurrentLinkedQueue<>(); // Latency of each request in ms
        AtomicLong lost = new AtomicLong(); // Requests that ended with an unhandled error (= a lost payment)
        AtomicLong approved = new AtomicLong(); // Count per status
        AtomicLong pending = new AtomicLong(); // Count per status
        AtomicLong declined = new AtomicLong(); // Count per status
        AtomicLong tooBusy = new AtomicLong(); // Count per status

        try (PaymentGateway gateway = new PaymentGateway(fraud, card, GatewayConfig.load())) { // Fresh gateway so breaker history does not leak between toxics
            inject.accept(card); // Apply the toxic to the card network
            Flux.interval(Duration.ofMillis(10)) // 100 requests per second
                    .take(REQUESTS) // 300 requests in total
                    .flatMap(i -> { // Send each one
                        long start = System.nanoTime(); // Request start
                        PaymentRequest req = new PaymentRequest("chaos-" + toxic + "-" + i, "pay-" + i, 1000, "4111-OK"); // Unique key
                        return gateway.apply(req) // Send it
                                .doOnNext(r -> count(r, approved, pending, declined, tooBusy)) // Count the status
                                .onErrorResume(e -> { // An error escaping the gateway would be a lost payment
                                    lost.incrementAndGet(); // Count it
                                    return Mono.empty(); // Keep the experiment running
                                }) // End of error handling
                                .doFinally(sig -> latencies.add((System.nanoTime() - start) / 1_000_000)); // Record the latency whatever happened
                    }, 10_000) // High concurrency: the gateway's bulkhead must do the limiting
                    .then(Mono.delay(Duration.ofSeconds(4))) // Let slow requests finish
                    .block(); // Wait for the end of the experiment
            card.behaviour().heal(SimulatedCardNetwork.HEALTHY_LATENCY); // Remove the toxic
        } // End of try-with-resources (closes the gateway)

        List<Long> sorted = new ArrayList<>(latencies); // Copy to sort
        Collections.sort(sorted); // Ascending
        long limit = SLA.plus(TOLERANCE).toMillis(); // 3,250 ms
        long within = sorted.stream().filter(ms -> ms <= limit).count(); // Requests answered in time
        long p99 = sorted.get((int) Math.ceil(0.99 * sorted.size()) - 1); // 99th percentile
        return new Outcome(toxic, 100.0 * within / sorted.size(), 100.0 * (sorted.size() - tooBusy.get()) / sorted.size(), lost.get(), // Build the row
                approved.get(), pending.get(), declined.get(), tooBusy.get(), p99); // Remaining counts
    } // End of run

    private static void count(PaymentResult r, AtomicLong approved, AtomicLong pending, AtomicLong declined, AtomicLong tooBusy) { // Status counter
        switch (r.status()) { // Pick the counter
            case APPROVED -> approved.incrementAndGet(); // Authorized
            case PENDING -> pending.incrementAndGet(); // Accepted, to be finished
            case DECLINED -> declined.incrementAndGet(); // Refused
            case TOO_BUSY -> tooBusy.incrementAndGet(); // Shed (429)
        } // End of switch
    } // End of count
} // End of class
