package lab.backpressure; // Package of the backpressure exercise

import reactor.core.Exceptions; // Helper used to unwrap exceptions thrown by blockLast()
import reactor.core.publisher.BufferOverflowStrategy; // Enum describing what to do when a bounded buffer is full
import reactor.core.publisher.Flux; // Reactive stream of 0..N elements
import reactor.core.scheduler.Schedulers; // Factory of schedulers (thread pools)

import java.time.Duration; // Time spans (1 ms, 5 s, ...)
import java.util.ArrayList; // Growable list used to store latency samples
import java.util.List; // List interface
import java.util.concurrent.atomic.AtomicLong; // Thread-safe counters shared between threads
import java.util.concurrent.atomic.LongAccumulator; // Thread-safe "keep the maximum" accumulator
import java.util.function.BiFunction; // Function with two inputs, used to build each pipeline
import java.util.function.Function; // Function with one input

public final class BackpressureLab { // Utility class that runs every strategy and prints the results

    record Tick(long id, long createdNanos) { } // An event: its id and the instant it was produced (to measure latency)

    record Result(String name, long produced, long consumed, long dropped, // Outcome of one experiment: counters ...
                  long maxLatencyMs, long maxHeapMb, String note) { } // ... plus max latency, max heap and a comment

    private static final int PREFETCH = Integer.getInteger("prefetch", 256); // Size of publishOn's internal queue (256 = Reactor default)
    private static final Duration RUN_TIME = Duration.ofSeconds(5); // Each experiment lasts 5 seconds, as in the lab

    private BackpressureLab() { } // Prevent instantiation: this class only has static methods

    static void sleep(long ms) { // Simulates a slow consumer by blocking the thread
        try { // Thread.sleep can be interrupted
            Thread.sleep(ms); // Block the current thread for ms milliseconds
        } catch (InterruptedException e) { // Somebody cancelled the thread
            Thread.currentThread().interrupt(); // Restore the interrupt flag instead of swallowing it silently
        } // End of try/catch
    } // End of sleep

    static long usedHeapMb() { // Current used heap in megabytes
        Runtime rt = Runtime.getRuntime(); // Handle on the JVM runtime
        return (rt.totalMemory() - rt.freeMemory()) / (1024 * 1024); // Allocated minus free, converted from bytes to MB
    } // End of usedHeapMb

    static Flux<Tick> fastSource(AtomicLong produced) { // Fast producer: ~1000 items per second
        return Flux.interval(Duration.ofMillis(1)) // One tick per millisecond; interval IGNORES downstream demand
                .map(i -> new Tick(i, System.nanoTime())) // Stamp each element with its creation time
                .doOnNext(t -> produced.incrementAndGet()); // Count how many items the producer emitted
    } // End of fastSource

    static Flux<Tick> pullSource(AtomicLong produced) { // Pull-capable producer: Flux.range respects demand
        return Flux.range(0, 1_000_000) // A large range that is only generated when downstream requests items
                .map(i -> new Tick(i, System.nanoTime())) // Stamp each element when it is actually generated
                .doOnNext(t -> produced.incrementAndGet()); // Count generated items
    } // End of pullSource

    // Runs one experiment: "pipeline" builds the producer side (source + strategy), the consumer side is always the same
    static Result run(String name, BiFunction<AtomicLong, AtomicLong, Flux<Tick>> pipeline) { // name = row label
        AtomicLong produced = new AtomicLong(); // Number of items emitted by the source
        AtomicLong consumed = new AtomicLong(); // Number of items fully processed by the slow consumer
        AtomicLong dropped = new AtomicLong(); // Number of items discarded by the strategy
        LongAccumulator maxLatency = new LongAccumulator(Long::max, 0); // Highest production-to-consumption delay seen (ms)
        LongAccumulator maxHeap = new LongAccumulator(Long::max, 0); // Highest heap usage sampled (MB)
        String note = "completed normally"; // Overwritten if the stream fails

        try { // The baseline and the "error" strategy are expected to throw
            pipeline.apply(produced, dropped) // Build source + backpressure strategy
                    .publishOn(Schedulers.boundedElastic(), PREFETCH) // Move consumption to another thread with a bounded prefetch queue
                    .doOnNext(t -> { // Slow consumer
                        long latencyMs = (System.nanoTime() - t.createdNanos()) / 1_000_000; // Time spent between production and now
                        maxLatency.accumulate(latencyMs); // Remember the worst latency
                        sleep(10); // Work takes 10 ms => ~100 items/s capacity
                        long n = consumed.incrementAndGet(); // Count the processed item
                        if (n % 50 == 0) { // Sample memory only every 50 items to keep overhead low
                            maxHeap.accumulate(usedHeapMb()); // Remember the peak heap
                        } // End of sampling block
                    }) // End of consumer
                    .take(RUN_TIME) // Stop the experiment after 5 seconds
                    .blockLast(); // Block main thread until the stream ends or fails
        } catch (RuntimeException e) { // blockLast rethrows the stream error (wrapped)
            Throwable cause = Exceptions.unwrap(e); // Get the original exception
            note = cause.getClass().getSimpleName() + ": " + cause.getMessage(); // Keep its type and message for the table
        } // End of try/catch

        if (name.contains("Latest")) { // onBackpressureLatest cannot report drops itself
            dropped.set(Math.max(0, produced.get() - consumed.get())); // Approximate: everything produced but not consumed
        } // End of approximation block
        return new Result(name, produced.get(), consumed.get(), dropped.get(), // Build the immutable result
                maxLatency.get(), maxHeap.get(), note); // Add latency, heap and the note
    } // End of run

    static void printTable(List<Result> results) { // Prints the results as a Markdown table
        System.out.println("| Strategy | Produced | Consumed | Dropped | Max heap (MB) | Max latency (ms) | Notes |"); // Header row
        System.out.println("|---|---|---|---|---|---|---|"); // Markdown separator row
        for (Result r : results) { // One line per strategy
            System.out.printf("| %s | %d | %d | %d | %d | %d | %s |%n", // Formatted row
                    r.name(), r.produced(), r.consumed(), r.dropped(), // Name and the three counters
                    r.maxHeapMb(), r.maxLatencyMs(), r.note()); // Heap, latency and comment
        } // End of loop
    } // End of printTable

    // Task 3: latency versus time for the unbounded buffer, printed as CSV so it can be plotted
    static void latencyOverTime() { // Runs the unbounded buffer once and samples latency
        List<long[]> samples = new ArrayList<>(); // Each sample = {elapsed ms, latency ms}; touched by ONE thread only (the consumer)
        long start = System.nanoTime(); // Reference instant for the time axis
        AtomicLong consumed = new AtomicLong(); // Counts consumed items to sample every 50th
        fastSource(new AtomicLong()) // Fast producer, produced counter not needed here
                .onBackpressureBuffer() // Unbounded buffer: never drops, never blocks the producer
                .publishOn(Schedulers.boundedElastic(), PREFETCH) // Consume on another thread
                .doOnNext(t -> { // Slow consumer
                    long now = System.nanoTime(); // Current instant
                    if (consumed.incrementAndGet() % 50 == 0) { // Sample every 50 items (~every 0.5 s)
                        samples.add(new long[]{(now - start) / 1_000_000, (now - t.createdNanos()) / 1_000_000}); // Store time and latency
                    } // End of sampling block
                    sleep(10); // Simulate 10 ms of work
                }) // End of consumer
                .take(RUN_TIME) // Run for 5 seconds
                .blockLast(); // Wait for the end
        System.out.println("elapsed_ms,latency_ms"); // CSV header
        for (long[] s : samples) { // One CSV line per sample
            System.out.println(s[0] + "," + s[1]); // Print the pair
        } // End of loop
        // Little's Law: L = lambda * W. Producer 1000/s, consumer 100/s => queue grows by 900 items per second.
        System.out.println("# Little's Law: item consumed at time t was produced at t/10, so latency(t) = 0.9 * t (about 4.5 s at t = 5 s)"); // Expected line
    } // End of latencyOverTime

    public static void main(String[] args) { // Entry point: mvn -pl backpressure exec:java -Dexec.mainClass=lab.backpressure.BackpressureLab
        // Task 1: baseline, no strategy => Flux.interval overflows because publishOn only requested 256 items
        Function<Flux<Tick>, Flux<Tick>> none = f -> f; // Identity: no backpressure strategy at all
        List<Result> results = new ArrayList<>(); // Collects all rows of the table
        results.add(run("baseline (no strategy)", (p, d) -> fastSource(p).transform(none))); // Expected: OverflowException
        // Task 2: one run per strategy
        results.add(run("onBackpressureBuffer() unbounded", // Never loses data but latency and memory grow
                (p, d) -> fastSource(p).onBackpressureBuffer())); // Unbounded queue
        results.add(run("onBackpressureBuffer(100) + error", // Bounded queue that fails when full
                (p, d) -> fastSource(p).onBackpressureBuffer(100))); // Throws IllegalStateException on overflow
        results.add(run("onBackpressureBuffer(100, DROP_OLDEST)", // Bounded queue that evicts the oldest item
                (p, d) -> fastSource(p).onBackpressureBuffer(100, t -> d.incrementAndGet(), BufferOverflowStrategy.DROP_OLDEST))); // Count each eviction
        results.add(run("onBackpressureDrop()", // Drops new items while the consumer has no demand
                (p, d) -> fastSource(p).onBackpressureDrop(t -> d.incrementAndGet()))); // Count each drop
        results.add(run("onBackpressureLatest()", // Keeps only the most recent item while there is no demand
                (p, d) -> fastSource(p).onBackpressureLatest())); // Older items are silently replaced
        results.add(run("limitRate(10) on Flux.range", // Pull-based source: the producer simply waits
                (p, d) -> pullSource(p).limitRate(10))); // Request upstream 10 items at a time
        printTable(results); // Show the table
        System.out.println(); // Blank line between the table and the CSV
        latencyOverTime(); // Task 3: latency curve of the unbounded buffer
        System.exit(0); // boundedElastic threads are non-daemon in some setups, so force the JVM to end
    } // End of main
} // End of class
