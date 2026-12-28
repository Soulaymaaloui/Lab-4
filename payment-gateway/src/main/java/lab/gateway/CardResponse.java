package lab.gateway; // Package of the payment gateway

// Answer of the card network
public enum CardResponse { // Closed set of answers
    APPROVED, // Money authorized
    DECLINED // Card refused (insufficient funds, blocked card, ...)
} // End of enum
