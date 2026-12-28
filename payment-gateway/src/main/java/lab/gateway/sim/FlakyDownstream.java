package lab.gateway.sim; // Package of the simulated downstream services

import reactor.core.publisher.Mono; // Reactive stream of 0..1 element

import java.io.IOException; // Network-type error
import java.time.Duration; // Time spans
import java.util.concurrent.ThreadLocalRandom; // Fast per-thread random generator
import java.util.function.Supplier; // Supplier of a value

// A tunable fault injector: the load test and the chaos experiment change its knobs while the system is running
public class FlakyDownstream { // Shared behaviour of the simulated fraud service and card network

    private volatile Duration latency; // Normal answer time (volatile: written by the test thread, read by request threads)
    private volatile double failRate = 0.0; // Probability of a fast 503
    private volatile boolean down = false; // true = connection refused (fails immediately)
    private volatile boolean hang = false; // true = the call never answers (a "timeout" toxic)
    private volatile boolean reset = false; // true = the connection is reset after a short delay (a "reset_peer" toxic)

    public FlakyDownstream(Duration normalLatency) { // Constructor
        this.latency = normalLatency; // Start with the healthy latency
    } // End of constructor

    public void setLatency(Duration d) { this.latency = d; } // Knob: add latency / bandwidth throttling
    public void setFailRate(double r) { this.failRate = r; } // Knob: random 503s
    public void setDown(boolean b) { this.down = b; } // Knob: complete outage
    public void setHang(boolean b) { this.hang = b; } // Knob: never answer
    public void setReset(boolean b) { this.reset = b; } // Knob: connection reset

    public void heal(Duration normalLatency) { // Return to healthy behaviour
        this.latency = normalLatency; // Healthy latency
        this.failRate = 0.0; // No random failures
        this.down = false; // Reachable
        this.hang = false; // Answers again
        this.reset = false; // No resets
    } // End of heal

    // "action" is executed when the request ARRIVES at the service (like a real server that starts working immediately);
    // the answer is then delivered after the configured latency
    public <T> Mono<T> call(Supplier<T> action) { // One remote call; each subscription is a new request
        return Mono.defer(() -> { // defer => knobs are read at subscription time
            if (down) { // Outage
                return Mono.<T>error(new IOException("connection refused")); // Fails immediately
            } // End of outage branch
            if (hang) { // Black hole
                return Mono.<T>never(); // Never answers: only a timeout can save the caller
            } // End of hang branch
            if (reset) { // Reset peer
                return Mono.<T>error(new IOException("connection reset by peer")).delaySubscription(Duration.ofMillis(50)); // Fails after 50 ms
            } // End of reset branch
            if (ThreadLocalRandom.current().nextDouble() < failRate) { // Random transient failure
                return Mono.<T>error(new IOException("503 service unavailable")).delaySubscription(Duration.ofMillis(5)); // Fails after 5 ms
            } // End of random failure branch
            T value = action.get(); // The server does its work now ...
            return Mono.just(value).delayElement(latency); // ... and the answer travels back after "latency"
        }); // End of defer
    } // End of call
} // End of class
