package lab.leaks; // Test package mirrors the main package

import org.junit.jupiter.api.Test; // JUnit 5 test annotation
import reactor.core.publisher.Mono; // Reactive stream of 0..1 element
import reactor.test.StepVerifier; // Reactor's test utility

import java.util.ArrayList; // Growable list
import java.util.Collections; // Utility methods for collections
import java.util.List; // List interface

import static org.junit.jupiter.api.Assertions.assertEquals; // Equality assertion
import static org.junit.jupiter.api.Assertions.assertTrue; // Boolean assertion

class QuoteServiceTest { // Proves each fix

    private static Quote q(int i) { // Builds a quote
        return new Quote("q" + i, "EURUSD", 1.0); // Unique id per index
    } // End of q

    @Test // Marks a test method
    void disconnectDisposesSubscriptionAndRemovesTheEntry() { // Fix 3
        QuoteService service = new QuoteService(); // Service under test
        service.onClientConnect("c1", quote -> Mono.empty()); // A client connects
        assertEquals(1, service.trackedSubscriptions()); // It is tracked
        assertEquals(1, service.sinkSubscribers()); // And attached to the sink
        service.onClientDisconnect("c1"); // It disconnects
        assertEquals(0, service.trackedSubscriptions()); // The map entry is gone
        assertEquals(0, service.sinkSubscribers()); // The subscription was cancelled
    } // End of test

    @Test // Marks a test method
    void reconnectWithSameIdDoesNotOrphanTheOldSubscription() { // Fix 3 (edge case)
        QuoteService service = new QuoteService(); // Service under test
        service.onClientConnect("c1", quote -> Mono.empty()); // First connection
        service.onClientConnect("c1", quote -> Mono.empty()); // Reconnection without a clean disconnect
        assertEquals(1, service.trackedSubscriptions()); // Still one entry
        assertEquals(1, service.sinkSubscribers()); // The old subscription was cancelled
    } // End of test

    @Test // Marks a test method
    void replayBufferAndHistoryAreBounded() { // Fixes 1 and 4
        QuoteService service = new QuoteService(); // Service under test
        for (int i = 0; i < 10_000; i++) { // Publish 10x the bound
            service.publish(q(i)); // One quote
        } // End of loop
        List<Quote> received = Collections.synchronizedList(new ArrayList<>()); // What a late client receives
        service.onClientConnect("late", quote -> { // A client that connects after the 10,000 quotes
            received.add(quote); // Record what is pushed to it
            return Mono.empty(); // Instant write
        }); // End of connect
        assertTrue(received.size() <= QuoteService.HISTORY_SIZE, "replay must be bounded, got " + received.size()); // Not 10,000
        StepVerifier.create(service.history().count()) // history() must be finite ...
                .expectNext((long) QuoteService.HISTORY_SIZE) // ... and capped at the bound
                .verifyComplete(); // It completes (the leaky version never does)
    } // End of test

    @Test // Marks a test method
    void duplicatesAreFilteredWithoutRememberingEveryId() { // Fix 2
        QuoteService service = new QuoteService(); // Service under test
        List<Quote> received = Collections.synchronizedList(new ArrayList<>()); // What the client gets
        service.onClientConnect("c1", quote -> { // A connected client
            received.add(quote); // Record it
            return Mono.empty(); // Instant write
        }); // End of connect
        service.publish(q(1)); // New quote
        service.publish(q(1)); // Immediate duplicate: filtered by distinctUntilChanged
        service.publish(q(2)); // Another quote
        assertEquals(2, received.size()); // Duplicate removed
    } // End of test
} // End of class
