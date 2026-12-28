package lab.retry; // Package of the retry exercise

import reactor.core.publisher.Mono; // Reactive stream of 0..1 element

import java.io.IOException; // Checked exception used to simulate network/server failures
import java.time.Duration; // Time spans
import java.util.Random; // Source of randomness

public class FlakyService { // Simulates a remote service that fails or is slow at random
    private final Random rnd = new Random(); // Random generator (thread-safe)
    private final double failRate; // Probability of a 503 (transient, retryable)
    private final double slowRate; // Probability of an answer that takes 10 s (will hit our timeout)
    private final double badRequestRate; // Probability of a 400 (permanent, must NOT be retried)

    public FlakyService(double failRate, double slowRate) { // Constructor used by the original lab text
        this(failRate, slowRate, 0.0); // Delegate: no bad requests by default
    } // End of constructor

    public FlakyService(double failRate, double slowRate, double badRequestRate) { // Constructor for Task 2 (adds the 400 case)
        this.failRate = failRate; // Store the 503 probability
        this.slowRate = slowRate; // Store the slow-answer probability
        this.badRequestRate = badRequestRate; // Store the 400 probability
    } // End of constructor

    public Mono<String> call(String id) { // One remote call; every subscription is a NEW attempt
        return Mono.defer(() -> { // defer => the random draw happens at subscription time, so a retry gets a fresh draw
            double r = rnd.nextDouble(); // Uniform number in [0, 1)
            if (r < failRate) { // First band: transient server error
                return Mono.error(new IOException("503 for " + id)); // Retryable error
            } // End of 503 branch
            if (r < failRate + slowRate) { // Second band: very slow answer
                return Mono.just("slow-" + id).delayElement(Duration.ofSeconds(10)); // Answer arrives after 10 s (our timeout is 500 ms)
            } // End of slow branch
            if (r < failRate + slowRate + badRequestRate) { // Third band: client error
                return Mono.error(new IllegalArgumentException("400")); // Non-retryable error
            } // End of 400 branch
            return Mono.just("ok-" + id).delayElement(Duration.ofMillis(50 + rnd.nextInt(100))); // Happy path: 50..149 ms
        }); // End of defer
    } // End of call
} // End of class
