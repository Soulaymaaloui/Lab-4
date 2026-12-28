package lab.gateway; // Package of the payment gateway

// Answer of the fraud service
public enum FraudVerdict { // Closed set of verdicts
    OK, // Payment looks legitimate
    REVIEW, // Unknown: either the fraud service said so or we used the fallback because it was down/slow
    REJECT // Payment is fraudulent: do not call the card network
} // End of enum
