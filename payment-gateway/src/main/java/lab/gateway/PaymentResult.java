package lab.gateway; // Package of the payment gateway

// Response of the gateway; it is also what the idempotency store keeps per key
public record PaymentResult( // Immutable data carrier
        String paymentId, // Which payment this answer is about
        PaymentStatus status, // APPROVED, DECLINED, PENDING or TOO_BUSY
        boolean manualReview) { // true when the fraud service was unavailable and the payment must be reviewed by a human

    public int httpStatus() { // Convenience accessor
        return status.httpStatus(); // Delegates to the status
    } // End of httpStatus
} // End of record
