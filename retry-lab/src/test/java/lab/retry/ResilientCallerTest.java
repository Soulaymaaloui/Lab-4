package lab.retry; // Test package mirrors the main package

import org.junit.jupiter.api.Test; // JUnit 5 test annotation
import reactor.core.publisher.Mono; // Reactive stream of 0..1 element
import reactor.test.StepVerifier; // Reactor's test utility (supports virtual time)

import java.io.IOException; // Retryable error
import java.time.Duration; // Time spans
import java.util.concurrent.atomic.AtomicInteger; // Counts attempts inside lambdas

import static org.junit.jupiter.api.Assertions.assertEquals; // Equality assertion
import static org.junit.jupiter.api.Assertions.assertFalse; // Boolean assertion
import static org.junit.jupiter.api.Assertions.assertTrue; // Boolean assertion

class ResilientCallerTest { // Task 5: all failure paths tested with virtual time (no real sleeping)

    @Test // Marks a test method
    void succeedsOnThirdTry() { // First two attempts fail with IOException, the third succeeds
        AtomicInteger calls = new AtomicInteger(); // Number of attempts seen by the fake service
        ResilientCaller caller = new ResilientCaller( // Caller under test
                id -> calls.incrementAndGet() < 3 // Attempts 1 and 2 ...
                        ? Mono.<String>error(new IOException("503")) // ... fail with a retryable error
                        : Mono.just("ok-" + id), // ... attempt 3 succeeds
                1.0); // Full jitter
        StepVerifier.withVirtualTime(() -> caller.resilientCall("A")) // The Mono MUST be created inside the supplier
                .expectSubscription() // Subscription happens immediately
                .thenAwait(Duration.ofSeconds(10)) // Fast-forward virtual time: backoffs elapse instantly in real time
                .expectNext("ok-A") // The real answer, not the fallback
                .verifyComplete(); // The Mono completes
        assertEquals(3, caller.attempts()); // Exactly 3 attempts were made
        assertEquals(0, caller.fallbacks()); // The fallback was never used
    } // End of test

    @Test // Marks a test method
    void fallsBackWhenAllAttemptsFail() { // Every attempt fails => 1 initial attempt + 3 retries, then fallback
        ResilientCaller caller = new ResilientCaller(id -> Mono.<String>error(new IOException("503")), 1.0); // Always failing service
        StepVerifier.withVirtualTime(() -> caller.resilientCall("B")) // Create the Mono under virtual time
                .expectSubscription() // Subscribe
                .thenAwait(Duration.ofSeconds(10)) // Let all backoffs elapse virtually
                .expectNext("cached-B") // The fallback value
                .verifyComplete(); // Completes normally (the error was absorbed)
        assertEquals(4, caller.attempts()); // 1 + 3 retries
        assertEquals(1, caller.fallbacks()); // One fallback
    } // End of test

    @Test // Marks a test method
    void doesNotRetryNonRetryableError() { // A 400 must go straight to the fallback
        ResilientCaller caller = new ResilientCaller(id -> Mono.<String>error(new IllegalArgumentException("400")), 1.0); // Permanent error
        StepVerifier.withVirtualTime(() -> caller.resilientCall("C")) // Create the Mono under virtual time
                .expectSubscription() // Subscribe
                .expectNext("cached-C") // Immediate fallback: no backoff to wait for
                .verifyComplete(); // Completes
        assertEquals(1, caller.attempts()); // Only ONE attempt: no retry happened
    } // End of test

    @Test // Marks a test method
    void eachAttemptHasItsOwnTimeout() { // A hanging first attempt must be cut after 500 ms and retried
        AtomicInteger calls = new AtomicInteger(); // Attempt counter
        ResilientCaller caller = new ResilientCaller( // Caller under test
                id -> calls.incrementAndGet() == 1 // First attempt ...
                        ? Mono.<String>never() // ... never answers (hangs)
                        : Mono.just("ok-" + id), // ... second attempt answers immediately
                1.0); // Full jitter
        StepVerifier.withVirtualTime(() -> caller.resilientCall("D")) // Create the Mono under virtual time
                .expectSubscription() // Subscribe
                .expectNoEvent(Duration.ofMillis(499)) // Nothing happens before the 500 ms attempt timeout
                .thenAwait(Duration.ofSeconds(5)) // Timeout fires, backoff elapses, attempt 2 runs
                .expectNext("ok-D") // Second attempt succeeded
                .verifyComplete(); // Completes
        assertEquals(2, caller.attempts()); // Two attempts in total
    } // End of test

    @Test // Marks a test method
    void classifiesErrors() { // Unit test of the retry predicate
        assertTrue(ResilientCaller.isRetryable(new IOException("x"))); // IO errors are retryable
        assertTrue(ResilientCaller.isRetryable(new java.util.concurrent.TimeoutException())); // Timeouts are retryable
        assertFalse(ResilientCaller.isRetryable(new IllegalArgumentException("400"))); // Bad requests are not
    } // End of test
} // End of class
