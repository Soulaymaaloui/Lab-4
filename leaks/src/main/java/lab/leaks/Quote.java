package lab.leaks; // Package of the leak hunt

// A market quote pushed to WebSocket clients
public record Quote(String id, String symbol, double price) { // Immutable data carrier
} // End of record
