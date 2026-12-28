package lab.gateway; // Package of the payment gateway

import io.github.resilience4j.bulkhead.Bulkhead; // Bulkhead to expose as a gauge
import io.github.resilience4j.circuitbreaker.CircuitBreaker; // Circuit breaker to expose as a gauge
import io.micrometer.core.instrument.Counter; // Monotonic counter
import io.micrometer.core.instrument.Gauge; // Value sampled on demand
import io.micrometer.core.instrument.MeterRegistry; // Registry that stores every meter
import io.micrometer.core.instrument.Timer; // Records durations and percentiles

import java.time.Duration; // Time spans

// Requirement 4: request counter by status, latency timer, breaker-state gauge, bulkhead gauge, fallback counter
public final class GatewayMetrics { // Groups every meter of the gateway

    private final MeterRegistry registry; // Where meters live (a SimpleMeterRegistry in tests, Prometheus in production)
    private final Timer latency; // Latency of every request

    public GatewayMetrics(MeterRegistry registry) { // Constructor
        this.registry = registry; // Keep the registry
        this.latency = Timer.builder("payments.latency") // Timer named payments.latency
                .description("End-to-end latency of POST /payments") // Human description
                .publishPercentiles(0.5, 0.95, 0.99) // Client-side percentiles
                .register(registry); // Register it
    } // End of constructor

    public MeterRegistry registry() { // Getter
        return registry; // The underlying registry
    } // End of registry

    public void recordResult(PaymentStatus status) { // Count one answered request
        Counter.builder("payments.requests") // Counter named payments.requests
                .tag("status", status.name()) // One time series per status
                .register(registry) // Register (or fetch the existing one)
                .increment(); // Add 1
    } // End of recordResult

    public double requests(PaymentStatus status) { // Read a counter (used by the load test)
        Counter c = registry.find("payments.requests").tag("status", status.name()).counter(); // Look it up
        return c == null ? 0 : c.count(); // 0 if never incremented
    } // End of requests

    public void recordFallback(String dependency, String reason) { // Count one use of a fallback
        Counter.builder("payments.fallback") // Counter named payments.fallback
                .tag("dependency", dependency) // fraud or card
                .tag("reason", reason) // circuit_open, failure, deadline
                .register(registry) // Register (or fetch)
                .increment(); // Add 1
    } // End of recordFallback

    public double fallbacks(String dependency) { // Total fallbacks of one dependency across reasons
        return registry.find("payments.fallback").tag("dependency", dependency) // Find every series of that dependency
                .counters().stream().mapToDouble(Counter::count).sum(); // Sum them
    } // End of fallbacks

    public void recordLatency(Duration d) { // Record one request duration
        latency.record(d); // Feed the timer
    } // End of recordLatency

    public Timer latencyTimer() { // Getter used by the load test to read p99
        return latency; // The timer
    } // End of latencyTimer

    public void bindBreaker(String name, CircuitBreaker cb) { // Expose a breaker state as a gauge
        Gauge.builder("circuitbreaker.state", cb, c -> stateCode(c.getState())) // Sampled each time the registry is read
                .description("0=CLOSED 1=OPEN 2=HALF_OPEN 3=other") // Legend of the codes
                .tag("name", name) // Which breaker
                .register(registry); // Register
    } // End of bindBreaker

    public void bindBulkhead(String name, Bulkhead bulkhead) { // Expose free bulkhead slots as a gauge
        Gauge.builder("bulkhead.available", bulkhead, b -> b.getMetrics().getAvailableConcurrentCalls()) // Free slots right now
                .tag("name", name) // Which bulkhead
                .register(registry); // Register
    } // End of bindBulkhead

    public static int stateCode(CircuitBreaker.State state) { // Numeric encoding of a breaker state
        switch (state) { // Choose by state
            case CLOSED: // Normal operation
                return 0; // Code 0
            case OPEN: // Rejecting calls
                return 1; // Code 1
            case HALF_OPEN: // Probing
                return 2; // Code 2
            default: // DISABLED, FORCED_OPEN, METRICS_ONLY
                return 3; // Code 3
        } // End of switch
    } // End of stateCode
} // End of class
