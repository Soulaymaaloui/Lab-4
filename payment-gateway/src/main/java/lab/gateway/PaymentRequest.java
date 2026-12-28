package lab.gateway; // Package of the payment gateway

// Incoming request of POST /payments (the web layer is replaced by a plain function call, as allowed by the lab)
public record PaymentRequest( // Immutable data carrier
        String idempotencyKey, // Value of the Idempotency-Key header: identical keys must never authorize twice
        String paymentId, // Business identifier of the payment, used in logs
        long amountCents, // Amount in cents to avoid floating-point rounding
        String cardNumber) { // Card number (fake); "4000-DECLINE" triggers a decline in the simulator
} // End of record
