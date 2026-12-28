package lab.gateway.sim; // Package of the simulated downstream services

import lab.gateway.FraudService; // Port implemented here
import lab.gateway.FraudVerdict; // Verdict type
import lab.gateway.PaymentRequest; // Request type
import reactor.core.publisher.Mono; // Reactive stream of 0..1 element

import java.time.Duration; // Time spans
import java.util.concurrent.atomic.AtomicLong; // Thread-safe counter

public class SimulatedFraudService implements FraudService { // Optional dependency, typically 30 ms

    public static final Duration HEALTHY_LATENCY = Duration.ofMillis(30); // Typical latency from the lab table

    private final FlakyDownstream behaviour = new FlakyDownstream(HEALTHY_LATENCY); // Fault-injection knobs
    private final AtomicLong calls = new AtomicLong(); // Number of requests that reached the service

    public FlakyDownstream behaviour() { // Access to the knobs
        return behaviour; // The injector
    } // End of behaviour

    public long calls() { // Getter used by tests
        return calls.get(); // Requests received so far
    } // End of calls

    @Override // From FraudService
    public Mono<FraudVerdict> check(PaymentRequest request) { // Score a payment
        return behaviour.call(() -> { // Goes through the fault injector
            calls.incrementAndGet(); // The request reached the service
            return request.amountCents() > 1_000_000 ? FraudVerdict.REJECT : FraudVerdict.OK; // Very large amounts are rejected
        }); // End of call
    } // End of check
} // End of class
