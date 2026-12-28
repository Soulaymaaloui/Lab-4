package lab.gateway; // Package of the payment gateway

import reactor.core.Disposable; // Handle used to cancel the periodic cleanup
import reactor.core.publisher.Mono; // Reactive stream of 0..1 element
import reactor.core.scheduler.Schedulers; // Factory of schedulers

import java.time.Duration; // Time spans
import java.util.concurrent.ConcurrentHashMap; // Thread-safe hash map
import java.util.function.Supplier; // Supplier of a value

// Remembers, per Idempotency-Key, the IN-FLIGHT (or finished) Mono, not just the finished result.
// Storing the Mono is what makes two concurrent identical requests share ONE authorization.
public final class IdempotencyStore implements AutoCloseable { // AutoCloseable so tests can stop the cleanup task

    private record Entry(Mono<PaymentResult> result, long expiresAtNanos) { } // A cached Mono and its expiry instant

    private final ConcurrentHashMap<String, Entry> map = new ConcurrentHashMap<>(); // key -> entry
    private final long ttlNanos; // Lifetime of an entry
    private final Disposable cleanup; // Periodic task that evicts expired entries

    public IdempotencyStore(Duration ttl) { // Constructor
        this.ttlNanos = ttl.toNanos(); // Convert the TTL once
        long period = Math.max(1, ttl.toSeconds() / 4); // Evict four times per TTL, at least every second
        this.cleanup = Schedulers.parallel().schedulePeriodically( // Run the eviction in the background
                this::evictExpired, period, period, java.util.concurrent.TimeUnit.SECONDS); // First run and period in seconds
    } // End of constructor

    // Atomically returns the existing Mono for this key or creates it with the factory (compute is atomic per key)
    public Mono<PaymentResult> getOrCompute(String key, Supplier<Mono<PaymentResult>> factory) { // Core operation
        long now = System.nanoTime(); // Current instant
        return map.compute(key, (k, old) -> // Atomic read-modify-write on this key
                (old != null && old.expiresAtNanos() > now) // Is there a live entry?
                        ? old // Yes: keep it, so this caller shares the same Mono
                        : new Entry(factory.get().cache(), now + ttlNanos) // No: create it; cache() makes the work run only once
        ).result(); // Return the Mono of the (old or new) entry
    } // End of getOrCompute

    public void remove(String key) { // Forget a key (used when the answer was a 429, which must not be remembered)
        map.remove(key); // Remove the entry if present
    } // End of remove

    public void replace(String key, PaymentResult result) { // Overwrite a PENDING answer once the retry job has the final one
        map.put(key, new Entry(Mono.just(result), System.nanoTime() + ttlNanos)); // Store the final result as an already-completed Mono
    } // End of replace

    public int size() { // Number of stored keys (used by tests and the heap check)
        return map.size(); // Current size
    } // End of size

    void evictExpired() { // Removes expired entries so the map (and the heap) stays flat
        long now = System.nanoTime(); // Current instant
        map.values().removeIf(e -> e.expiresAtNanos() <= now); // Drop every entry whose TTL elapsed
    } // End of evictExpired

    @Override // From AutoCloseable
    public void close() { // Stop the background cleanup
        cleanup.dispose(); // Cancel the periodic task
    } // End of close
} // End of class
