package lab.gateway.sim; // Package of the simulated downstream services

import lab.gateway.CardNetwork; // Port implemented here
import lab.gateway.CardResponse; // Answer type
import lab.gateway.PaymentRequest; // Request type
import reactor.core.publisher.Mono; // Reactive stream of 0..1 element

import java.time.Duration; // Time spans
import java.util.concurrent.ConcurrentHashMap; // Thread-safe hash map
import java.util.concurrent.atomic.AtomicLong; // Thread-safe counter

public class SimulatedCardNetwork implements CardNetwork { // Critical dependency, typically 200 ms

    public static final Duration HEALTHY_LATENCY = Duration.ofMillis(200); // Typical latency from the lab table

    private final FlakyDownstream behaviour = new FlakyDownstream(HEALTHY_LATENCY); // Fault-injection knobs
    private final ConcurrentHashMap<String, CardResponse> processed = new ConcurrentHashMap<>(); // De-duplication by idempotency key, like a real network
    private final AtomicLong calls = new AtomicLong(); // Every request that reached the network
    private final AtomicLong charges = new AtomicLong(); // Distinct authorizations actually applied (must equal the number of distinct keys)

    public FlakyDownstream behaviour() { // Access to the knobs
        return behaviour; // The injector
    } // End of behaviour

    public long calls() { // Getter
        return calls.get(); // Requests received, retries included
    } // End of calls

    public long charges() { // Getter
        return charges.get(); // Authorizations applied: a value higher than the number of keys would be a DUPLICATE AUTHORIZATION
    } // End of charges

    @Override // From CardNetwork
    public Mono<CardResponse> authorize(PaymentRequest request) { // Authorize a payment
        return behaviour.call(() -> { // Goes through the fault injector
            calls.incrementAndGet(); // The request reached the network
            return processed.computeIfAbsent(request.idempotencyKey(), k -> { // Same key => same answer, charged once
                charges.incrementAndGet(); // First time we see this key: apply the charge
                return request.cardNumber().endsWith("DECLINE") ? CardResponse.DECLINED : CardResponse.APPROVED; // Decide
            }); // End of computeIfAbsent
        }); // End of call
    } // End of authorize
} // End of class
