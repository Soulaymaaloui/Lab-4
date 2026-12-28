package lab.leaks; // Package of the leak hunt

import reactor.core.Disposable; // Handle to cancel a subscription
import reactor.core.publisher.Flux; // Reactive stream of 0..N elements
import reactor.core.publisher.Sinks; // Programmatic sources of signals

import java.util.ArrayDeque; // Resizable array queue
import java.util.ArrayList; // Growable list
import java.util.Deque; // Double-ended queue interface
import java.util.List; // List interface
import java.util.Map; // Map interface
import java.util.concurrent.ConcurrentHashMap; // Thread-safe hash map

// The FIXED version. Memory is bounded: O(HISTORY_SIZE + number of connected clients), whatever the uptime.
public class QuoteService { // Safe replacement of LeakyQuoteService

    static final int HISTORY_SIZE = 1_000; // Maximum number of quotes kept for replay and history

    private final Sinks.Many<Quote> sink = Sinks.many().replay().limit(HISTORY_SIZE); // FIX 1: keep only the last 1,000 quotes (could also be a time bound)
    private final Deque<Quote> recent = new ArrayDeque<>(); // FIX 4: bounded ring of recent quotes, used by history()
    private final Map<String, Disposable> subs = new ConcurrentHashMap<>(); // FIX 3: thread-safe map, entries removed on disconnect

    public void publish(Quote q) { // Feed a new quote into the service
        synchronized (recent) { // ArrayDeque is not thread-safe
            recent.addLast(q); // Append the newest quote
            if (recent.size() > HISTORY_SIZE) { // Over the bound?
                recent.removeFirst(); // Evict the oldest one
            } // End of if
        } // End of synchronized block
        sink.tryEmitNext(q); // Emit to current subscribers (and to the bounded replay buffer)
    } // End of publish

    public void onClientConnect(String clientId, ClientSession ws) { // A client connects
        Disposable d = sink.asFlux() // Receives at most the last 1,000 quotes, then live ones
                .distinctUntilChanged(Quote::id) // FIX 2: remembers only the previous id instead of every id ever seen
                .onBackpressureLatest() // A slow client gets the latest quote instead of an ever-growing queue
                .concatMap(ws::send, 1) // One write at a time per client, prefetch 1: bounded work and ordered delivery
                .onErrorResume(e -> Flux.empty()) // A failing client must not break the service
                .subscribe(); // Start the subscription
        Disposable old = subs.put(clientId, d); // Register it
        if (old != null) { // The same client id reconnected without a clean disconnect
            old.dispose(); // FIX 3: cancel the previous subscription instead of orphaning it
        } // End of if
    } // End of onClientConnect

    public void onClientDisconnect(String clientId) { // A client disconnects (call it from the WebSocket close handler)
        Disposable d = subs.remove(clientId); // FIX 3: remove the entry ...
        if (d != null) { // ... and if there was one
            d.dispose(); // ... cancel the subscription, which frees the distinct state, the buffers and the sink subscriber
        } // End of if
    } // End of onClientDisconnect

    public Flux<Quote> history() { // Returns a finite snapshot of the last quotes
        List<Quote> snapshot; // Copy taken under the lock
        synchronized (recent) { // Protect against concurrent publish
            snapshot = new ArrayList<>(recent); // At most 1,000 elements
        } // End of synchronized block
        return Flux.fromIterable(snapshot); // FIX 4: finite and bounded, no collectList on an endless stream
    } // End of history

    public int trackedSubscriptions() { // For tests and the demo
        return subs.size(); // Connected clients
    } // End of trackedSubscriptions

    public int sinkSubscribers() { // For tests and the demo
        return sink.currentSubscriberCount(); // Subscribers really attached to the sink
    } // End of sinkSubscribers
} // End of class
