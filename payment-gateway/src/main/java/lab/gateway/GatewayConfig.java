package lab.gateway; // Package of the payment gateway

import java.io.IOException; // Thrown when the properties file cannot be read
import java.io.InputStream; // Byte stream of the classpath resource
import java.io.UncheckedIOException; // Unchecked wrapper for IOException
import java.time.Duration; // Time spans
import java.util.Map; // Map used for programmatic overrides
import java.util.Properties; // Key/value configuration

// Immutable, typed view of gateway.properties
public record GatewayConfig( // One field per tunable value
        int bulkheadMaxConcurrent, // Maximum concurrent payments
        Duration bulkheadMaxWait, // Wait time for a free bulkhead slot
        Duration deadline, // Overall per-request deadline
        Duration fraudTimeout, // Timeout of one fraud call
        BreakerConfig fraudBreaker, // Circuit breaker settings for fraud
        Duration cardTimeout, // Timeout of one card-network attempt
        int cardRetries, // Number of retries for the card network
        Duration cardBackoff, // First backoff of the card retry
        Duration cardMaxBackoff, // Maximum backoff of the card retry
        BreakerConfig cardBreaker, // Circuit breaker settings for the card network
        Duration idempotencyTtl, // Lifetime of a stored result
        Duration retryJobInterval, // Period of the PENDING-payment job
        int retryJobMaxAttempts, // Attempts of the PENDING-payment job
        int retryQueueCapacity, // Capacity of the queue of PENDING payments
        int retryBatchSize, // Jobs taken from the queue on each run of the background job
        int retryConcurrency) { // Card calls made in parallel by the background job

    // Settings of one circuit breaker
    public record BreakerConfig( // Immutable data carrier
            float failureRatePercent, // Failure percentage that opens the breaker
            int minimumCalls, // Calls needed before the rate is evaluated
            int windowSeconds, // Time-based sliding window size
            Duration waitInOpen, // Time spent OPEN before HALF_OPEN
            int halfOpenCalls, // Trial calls in HALF_OPEN
            Duration slowCall) { // Duration above which a call is "slow"
    } // End of BreakerConfig

    public static GatewayConfig load() { // Load with no overrides
        return load(Map.of()); // Same as load(empty map)
    } // End of load()

    public static GatewayConfig load(Map<String, String> overrides) { // Load defaults, then apply overrides
        Properties p = new Properties(); // Holder of every key/value
        try (InputStream in = GatewayConfig.class.getResourceAsStream("/gateway.properties")) { // Read the classpath file
            p.load(in); // Parse it
        } catch (IOException e) { // Read failure
            throw new UncheckedIOException(e); // Propagate as unchecked
        } // End of try-with-resources
        System.getProperties().forEach((k, v) -> { // Let -Dkey=value override the file
            if (p.containsKey(k)) { // Only keys that exist in the file
                p.put(k, v); // Replace the value
            } // End of if
        }); // End of forEach
        overrides.forEach(p::setProperty); // Programmatic overrides win (used by tests)
        return new GatewayConfig( // Build the typed object
                i(p, "bulkhead.maxConcurrent"), // Bulkhead size
                ms(p, "bulkhead.maxWaitMs"), // Bulkhead wait
                ms(p, "deadline.ms"), // Overall deadline
                ms(p, "fraud.timeout.ms"), // Fraud timeout
                breaker(p, "fraud"), // Fraud breaker settings
                ms(p, "card.timeout.ms"), // Card timeout
                i(p, "card.retry.max"), // Card retries
                ms(p, "card.retry.backoffMs"), // Card first backoff
                ms(p, "card.retry.maxBackoffMs"), // Card max backoff
                breaker(p, "card"), // Card breaker settings
                Duration.ofSeconds(i(p, "idempotency.ttlSeconds")), // Idempotency TTL
                Duration.ofSeconds(i(p, "retryjob.intervalSeconds")), // Retry-job period
                i(p, "retryjob.maxAttempts"), // Retry-job attempts
                i(p, "retryjob.queueCapacity"), // Retry-job queue capacity
                i(p, "retryjob.batchSize"), // Retry-job batch size
                i(p, "retryjob.concurrency")); // Retry-job parallelism
    } // End of load(Map)

    private static BreakerConfig breaker(Properties p, String prefix) { // Reads the breaker keys of one dependency
        return new BreakerConfig( // Build the breaker settings
                Float.parseFloat(p.getProperty(prefix + ".cb.failureRate")), // Failure percentage
                i(p, prefix + ".cb.minCalls"), // Minimum calls
                i(p, prefix + ".cb.windowSeconds"), // Window size
                Duration.ofSeconds(i(p, prefix + ".cb.waitOpenSeconds")), // Time in OPEN
                i(p, prefix + ".cb.halfOpenCalls"), // Calls in HALF_OPEN
                ms(p, prefix + ".cb.slowCallMs")); // Slow-call threshold
    } // End of breaker

    private static int i(Properties p, String key) { // Reads an int property
        return Integer.parseInt(p.getProperty(key).trim()); // Parse after trimming whitespace
    } // End of i

    private static Duration ms(Properties p, String key) { // Reads a millisecond property as a Duration
        return Duration.ofMillis(Long.parseLong(p.getProperty(key).trim())); // Parse and convert
    } // End of ms
} // End of record
