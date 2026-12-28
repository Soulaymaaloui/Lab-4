package lab.leaks; // Package of the leak hunt

import reactor.core.publisher.Mono; // Reactive stream of 0..1 element

import java.util.function.Consumer; // Function with one input and no output

// Prints "second,usedHeapMB" for the leaky and the fixed service: plot both columns to get the before/after heap graph.
// To look inside a heap dump instead:   jcmd <pid> GC.heap_dump leak.hprof   then open it in Eclipse MAT / VisualVM
// (dominator tree => look for ReplayProcessor buffers, the distinct HashSet and the subs map).
public final class LeakDemo { // Runs both variants one after the other

    private LeakDemo() { } // Not meant to be instantiated

    static long usedMb() { // Heap used after a GC hint
        System.gc(); // Hint only, but good enough for a trend
        Runtime rt = Runtime.getRuntime(); // JVM runtime
        return (rt.totalMemory() - rt.freeMemory()) / (1024 * 1024); // Bytes to MB
    } // End of usedMb

    static void simulate(String label, Consumer<Quote> publisher, Runnable churnClients) { // One variant
        System.out.println("# " + label); // Title
        System.out.println("second,usedHeapMB"); // CSV header
        long id = 0; // Quote counter
        for (int second = 1; second <= 20; second++) { // 20 simulated seconds
            for (int i = 0; i < 50_000; i++) { // 50,000 quotes per second
                publisher.accept(new Quote("q" + (id++), "EURUSD", 1.0 + (id % 100) / 1000.0)); // Publish one quote
            } // End of inner loop
            churnClients.run(); // Connect and "forget to disconnect" a few clients
            System.out.println(second + "," + usedMb()); // One CSV line
        } // End of outer loop
    } // End of simulate

    // Entry point. Arguments: "leaky", "fixed" or nothing (both). Run each with a small heap, e.g. MAVEN_OPTS=-Xmx512m
    public static void main(String[] args) { // Entry point
        String which = args.length > 0 ? args[0] : "both"; // Which variant to run
        ClientSession fast = q -> Mono.empty(); // A client that accepts everything instantly
        if (!which.equals("fixed")) { // Run the leaky variant unless only "fixed" was requested
            LeakyQuoteService leaky = new LeakyQuoteService(); // The starter code
            int[] n1 = {0}; // Client counter for the leaky service
            try { // The leaky service is expected to run out of memory
                simulate("BEFORE (leaky)", leaky::publish, () -> { // Leaky variant
                    for (int i = 0; i < 20; i++) { // 20 clients per second
                        leaky.onClientConnect("c" + (n1[0]++), fast); // They connect and never disconnect properly
                    } // End of loop
                }); // End of simulation
            } catch (OutOfMemoryError e) { // The leak filled the heap
                System.out.println("OutOfMemoryError: " + e.getMessage()); // Report it instead of crashing
            } // End of try/catch
        } // End of leaky block

        if (!which.equals("leaky")) { // Run the fixed variant unless only "leaky" was requested
            QuoteService fixed = new QuoteService(); // The fixed code
            int[] n2 = {0}; // Client counter for the fixed service
            simulate("AFTER (fixed)", fixed::publish, () -> { // Fixed variant
                for (int i = 0; i < 20; i++) { // 20 clients per second
                    String id = "c" + (n2[0]++); // Client id
                    fixed.onClientConnect(id, fast); // Connect
                    fixed.onClientDisconnect(id); // Disconnect cleanly, which disposes the subscription
                } // End of loop
            }); // End of simulation
        } // End of fixed block
        System.exit(0); // Stop any scheduler thread still alive
    } // End of main
} // End of class
