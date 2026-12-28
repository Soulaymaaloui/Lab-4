package lab.leaks; // Package of the leak hunt

import reactor.core.Disposable; // Handle to cancel a subscription
import reactor.core.publisher.Flux; // Reactive stream of 0..N elements
import reactor.core.publisher.Sinks; // Programmatic sources of signals

import java.util.HashMap; // Non-thread-safe map
import java.util.Map; // Map interface

// THE STARTER FROM THE LAB, kept unchanged on purpose so we can compare heap graphs before/after.
// Every numbered comment is one leak.
public class LeakyQuoteService { // DO NOT USE IN PRODUCTION

    private final Sinks.Many<Quote> sink = Sinks.many().replay().all(); // LEAK 1: replay().all() keeps EVERY quote ever emitted, forever
    private final Map<String, Disposable> subs = new HashMap<>(); // LEAK 3 (part): never cleaned; also a HashMap used from several threads

    public void publish(Quote q) { // Feed a new quote into the service
        sink.tryEmitNext(q); // Stored in the replay buffer (leak 1) and sent to current subscribers
    } // End of publish

    public void onClientConnect(String clientId, ClientSession ws) { // A client connects
        Disposable d = sink.asFlux() // LEAK 1 again: a new client first receives the WHOLE history
                .distinct(Quote::id) // LEAK 2: distinct() keeps a Set of every id ever seen, per subscriber, forever
                .flatMap(ws::send) // Unbounded concurrency and no backpressure toward a slow client
                .subscribe(); // Starts the subscription and returns the handle
        subs.put(clientId, d); // LEAK 3: nothing disposes it or removes it from the map when the client disconnects
    } // End of onClientConnect

    public Flux<Quote> history() { // Returns the quote history
        return sink.asFlux().collectList().flatMapMany(Flux::fromIterable); // LEAK 4: collects an endless stream into one list (never even completes)
    } // End of history

    public int trackedSubscriptions() { // For the demo
        return subs.size(); // Entries that are never removed
    } // End of trackedSubscriptions
} // End of class
