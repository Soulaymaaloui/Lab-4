package lab.leaks; // Package of the leak hunt

import reactor.core.publisher.Mono; // Reactive stream of 0..1 element

// Minimal stand-in for Spring's WebSocketSession so the lab does not need the whole web stack
public interface ClientSession { // One connected client
    Mono<Void> send(Quote quote); // Push one quote to the client; completes when the write is done
} // End of interface
