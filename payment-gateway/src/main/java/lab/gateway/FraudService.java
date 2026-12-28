package lab.gateway; // Package of the payment gateway

import reactor.core.publisher.Mono; // Reactive stream of 0..1 element

// Port (interface) of the optional fraud dependency
public interface FraudService { // Implemented by the simulator and, in real life, by an HTTP client
    Mono<FraudVerdict> check(PaymentRequest request); // Score a payment
} // End of interface
