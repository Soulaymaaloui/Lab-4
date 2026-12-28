package lab.retry; // Package of the retry exercise

import reactor.core.publisher.Flux; // Reactive stream of 0..N elements

import java.util.ArrayList; // Growable list
import java.util.Collections; // Utility methods for collections (sort)
import java.util.List; // List interface
import java.util.Map; // Map interface
import java.util.TreeMap; // Sorted map, handy for a histogram
import java.util.concurrent.ConcurrentLinkedQueue; // Lock-free queue safe for many writer threads

public final class RetryLabMain { // Runs Tasks 3 and 4 of Exercise B

    private RetryLabMain() { } // Not meant to be instantiated

    // Task 3: 1,000 calls, failRate = 0.3, slowRate = 0.1 -> % real vs fallback, mean, p99, amplification
    static void task3() { // Measurement for Task 3
        FlakyService service = new FlakyService(0.3, 0.1); // 30% 503s, 10% slow answers
        ResilientCaller caller = new ResilientCaller(service::call, 1.0); // Full jitter
        ConcurrentLinkedQueue<Long> latencies = new ConcurrentLinkedQueue<>(); // Latency of each call in ms (many threads write)
        ConcurrentLinkedQueue<Boolean> real = new ConcurrentLinkedQueue<>(); // true if the answer came from the real service

        Flux.range(0, 1000) // 1,000 logical callers
                .flatMap(i -> { // Start them all concurrently
                    long start = System.nanoTime(); // Start of this call
                    return caller.resilientCall("id" + i) // Protected call
                            .doOnNext(answer -> { // When the answer arrives
                                latencies.add((System.nanoTime() - start) / 1_000_000); // Record the latency in ms
                                real.add(answer.startsWith("ok-")); // Real answers start with "ok-", fallbacks with "cached-"
                            }); // End of doOnNext
                }, 1000) // Concurrency of 1000 => everything in parallel
                .blockLast(); // Wait until all calls are done

        List<Long> sorted = new ArrayList<>(latencies); // Copy to sort
        Collections.sort(sorted); // Ascending order
        double mean = sorted.stream().mapToLong(Long::longValue).average().orElse(0); // Mean latency
        long p99 = sorted.get((int) Math.ceil(0.99 * sorted.size()) - 1); // 99th percentile
        long realCount = real.stream().filter(b -> b).count(); // Number served by the real service
        System.out.printf("served by real service : %.1f%%%n", 100.0 * realCount / sorted.size()); // Percentage real
        System.out.printf("served by fallback     : %.1f%%%n", 100.0 * (sorted.size() - realCount) / sorted.size()); // Percentage fallback
        System.out.printf("mean latency           : %.0f ms%n", mean); // Mean
        System.out.printf("p99 latency            : %d ms%n", p99); // p99
        System.out.printf("downstream attempts    : %d (amplification x%.2f)%n", // Total attempts and the ratio to 1000 logical calls
                caller.attempts(), caller.attempts() / 1000.0); // Retry amplification factor
    } // End of task3

    // Task 4: 1,000 simultaneous callers against a service that is DOWN; histogram of attempts per 100 ms window
    static Map<Long, Long> task4(double jitter) { // jitter = 0.0 (lockstep) or 1.0 (spread)
        FlakyService down = new FlakyService(1.0, 0.0); // Every attempt fails immediately with a 503
        ConcurrentLinkedQueue<Long> attemptTimes = new ConcurrentLinkedQueue<>(); // Timestamp (ns) of every attempt
        ResilientCaller caller = new ResilientCaller(down::call, jitter, // Same caller, parametrised jitter
                java.time.Duration.ofMillis(500), java.time.Duration.ofSeconds(5), attemptTimes::add); // Record each attempt time
        long t0 = System.nanoTime(); // Origin of the time axis

        Flux.range(0, 1000) // 1,000 callers released at the same instant
                .flatMap(i -> caller.resilientCall("id" + i), 1000) // All run concurrently
                .blockLast(); // Wait for all fallbacks

        Map<Long, Long> histogram = new TreeMap<>(); // window index -> number of attempts, sorted by window
        for (long t : attemptTimes) { // Go through every recorded attempt
            long window = (t - t0) / 100_000_000L; // 100 ms = 100,000,000 ns per window
            histogram.merge(window, 1L, Long::sum); // Increment the counter of that window
        } // End of loop
        return histogram; // Return it so main can print both runs
    } // End of task4

    public static void main(String[] args) { // Entry point
        System.out.println("=== Task 3: 1000 calls, failRate=0.3, slowRate=0.1 ==="); // Title
        task3(); // Run Task 3
        for (double jitter : new double[]{0.0, 1.0}) { // Task 4 twice: without then with jitter
            System.out.println("=== Task 4: jitter=" + jitter + " (window_100ms,attempts) ==="); // Title
            task4(jitter).forEach((window, count) -> System.out.println(window + "," + count)); // CSV rows ready for plotting
        } // End of loop
        System.exit(0); // Make sure no scheduler thread keeps the JVM alive
    } // End of main
} // End of class
