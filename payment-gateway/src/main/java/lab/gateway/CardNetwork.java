package lab.gateway; // Package of the payment gateway

import reactor.core.publisher.Mono; // Reactive stream of 0..1 element

// Port (interface) of the critical card-network dependency
public interface CardNetwork { // Implemented by the simulator and, in real life, by an HTTP client
    // The idempotency key travels with the request so that the network itself de-duplicates retried authorizations
    Mono<CardResponse> authorize(PaymentRequest request); // Ask the network to authorize a payment
} // End of interface
