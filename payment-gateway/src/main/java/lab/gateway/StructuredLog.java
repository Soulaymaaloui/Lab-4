package lab.gateway; // Package of the payment gateway

import org.slf4j.Logger; // SLF4J logger
import reactor.core.publisher.Signal; // Reactive signal (onNext / onError / onComplete) with its Context

import java.util.function.Consumer; // Function with one input and no output

// Requirement 5: every log line carries paymentId and traceId, read from the Reactor Context (no ThreadLocal needed)
final class StructuredLog { // Helper with a single static factory

    private StructuredLog() { } // Not meant to be instantiated

    // Use with doOnEach(...): it receives each signal TOGETHER with the subscriber's Context
    static <T> Consumer<Signal<T>> event(Logger log, String event) { // event = name of the step being logged
        return signal -> { // Called for every signal flowing through the operator
            String paymentId = signal.getContextView().getOrDefault("paymentId", "-"); // Read paymentId put by contextWrite
            String traceId = signal.getContextView().getOrDefault("traceId", "-"); // Read traceId put by contextWrite
            if (signal.isOnNext()) { // A value passed through
                log.debug("event={} paymentId={} traceId={} outcome={}", event, paymentId, traceId, signal.get()); // key=value line
            } else if (signal.isOnError()) { // An error passed through
                log.warn("event={} paymentId={} traceId={} error={}", event, paymentId, traceId, String.valueOf(signal.getThrowable())); // Warn
            } // End of signal handling
        }; // End of lambda
    } // End of event
} // End of class
