package lab.gateway; // Package of the payment gateway

// Final state of a payment as seen by the caller, with its HTTP status code
public enum PaymentStatus { // Closed set of outcomes
    APPROVED(200), // Card network authorized the payment
    DECLINED(200), // Card network or fraud service refused it (a valid business answer, still HTTP 200)
    PENDING(202), // Outcome unknown for now: a retry job will finish the work later
    TOO_BUSY(429); // Bulkhead full: load was shed, the client may retry later with the same key

    private final int httpStatus; // HTTP status code returned to the client

    PaymentStatus(int httpStatus) { // Enum constructor
        this.httpStatus = httpStatus; // Store the code
    } // End of constructor

    public int httpStatus() { // Getter
        return httpStatus; // The HTTP code of this status
    } // End of httpStatus
} // End of enum
