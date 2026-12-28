package lab.retry; // Package of the retry exercise

import reactor.core.publisher.Mono; // Reactive stream of 0..1 element
import reactor.util.retry.Retry; // Retry specifications (backoff, jitter, filter)

import java.io.IOException; // Network-type failure => retryable
import java.time.Duration; // Time spans
import java.util.concurrent.TimeoutException; // Error produced by Mono.timeout => retryable
import java.util.concurrent.atomic.AtomicLong; // Thread-safe counters
import java.util.function.Function; // Function with one input
import java.util.function.LongConsumer; // Callback that takes a long

// Task 1: per-attempt timeout (500 ms) -> up to 3 retries with exponential backoff + jitter -> fallback "cached-<id>"
public final class ResilientCaller { // Wraps any "id -> Mono<String>" remote call

    private final Function<String, Mono<String>> downstream; // The remote call being protected
    private final Duration attemptTimeout; // Maximum duration of ONE attempt
    private final Duration overallDeadline; // Maximum duration of the whole call, retries included
    private final double jitter; // 0.0 = no jitter, 1.0 = full jitter
    private final LongConsumer attemptObserver; // Called with System.nanoTime() on every attempt (used to draw the spike histogram)
    private final AtomicLong attempts = new AtomicLong(); // Total number of downstream attempts (for the amplification factor)
    private final AtomicLong fallbacks = new AtomicLong(); // Number of calls answered from the fallback

    public ResilientCaller(Function<String, Mono<String>> downstream, double jitter) { // Convenience constructor with lab defaults
        this(downstream, jitter, Duration.ofMillis(500), Duration.ofSeconds(3), t -> { }); // 500 ms per attempt, 3 s overall, no observer
    } // End of constructor

    public ResilientCaller(Function<String, Mono<String>> downstream, double jitter, // Full constructor
                           Duration attemptTimeout, Duration overallDeadline, LongConsumer attemptObserver) { // Remaining parameters
        this.downstream = downstream; // Store the protected call
        this.jitter = jitter; // Store the jitter factor
        this.attemptTimeout = attemptTimeout; // Store the per-attempt timeout
        this.overallDeadline = overallDeadline; // Store the overall deadline
        this.attemptObserver = attemptObserver; // Store the observer
    } // End of constructor

    public static boolean isRetryable(Throwable t) { // Task 2: decide which errors deserve a retry
        return t instanceof IOException // Network / 5xx style errors are transient
                || t instanceof TimeoutException; // A timed-out attempt may succeed next time
        // IllegalArgumentException (HTTP 400) is deliberately NOT retryable: repeating a bad request never helps
    } // End of isRetryable

    public Mono<String> resilientCall(String id) { // The protected call
        return Mono.defer(() -> { // defer so each retry re-executes this block (a new attempt)
                    attempts.incrementAndGet(); // Count the attempt
                    attemptObserver.accept(System.nanoTime()); // Tell the observer when the attempt started
                    return downstream.apply(id); // Perform the remote call
                }) // End of defer
                .timeout(attemptTimeout) // Placed BEFORE retryWhen => each attempt gets its own 500 ms budget
                .retryWhen(Retry.backoff(3, Duration.ofMillis(100)) // Up to 3 retries (4 attempts), base backoff 100 ms, doubling each time
                        .maxBackoff(Duration.ofSeconds(2)) // Backoff never exceeds 2 s
                        .jitter(jitter) // Randomise each wait: 1.0 spreads callers, 0.0 makes them retry in lockstep
                        .filter(ResilientCaller::isRetryable)) // Only retry transient errors
                .timeout(overallDeadline) // Placed AFTER retryWhen => caps the total time of all attempts
                .onErrorResume(e -> { // Any remaining error (retries exhausted, non-retryable, deadline) ends here
                    fallbacks.incrementAndGet(); // Count the fallback
                    return Mono.just("cached-" + id); // Degraded but valid answer
                }); // End of fallback
    } // End of resilientCall

    public long attempts() { // Getter for the number of downstream attempts
        return attempts.get(); // Current value
    } // End of attempts

    public long fallbacks() { // Getter for the number of fallbacks
        return fallbacks.get(); // Current value
    } // End of fallbacks
} // End of class
