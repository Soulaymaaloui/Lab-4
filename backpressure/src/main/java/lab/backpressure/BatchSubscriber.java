package lab.backpressure; // Same package as the other backpressure classes

import org.reactivestreams.Subscription; // Handle given to a subscriber to request items or cancel
import reactor.core.publisher.BaseSubscriber; // Convenient base class for custom subscribers

import java.util.concurrent.atomic.AtomicInteger; // Thread-safe counter
import java.util.function.LongConsumer; // Callback that takes a long and returns nothing

// Task 4: a subscriber that requests ITEMS_PER_BATCH items, processes them all, and only then requests the next batch
public class BatchSubscriber<T> extends BaseSubscriber<T> { // Generic over the element type

    private final int batchSize; // How many items to request at a time
    private final LongConsumer work; // What to do with each item (receives the item index)
    private final AtomicInteger processedInBatch = new AtomicInteger(); // Items processed since the last request
    private final AtomicInteger requests = new AtomicInteger(); // Number of request(n) calls made (for the comparison with limitRate)
    private final AtomicInteger processed = new AtomicInteger(); // Total number of processed items

    public BatchSubscriber(int batchSize, LongConsumer work) { // Constructor
        this.batchSize = batchSize; // Remember the batch size
        this.work = work; // Remember the processing callback
    } // End of constructor

    @Override // Called once when the subscription is established
    protected void hookOnSubscribe(Subscription subscription) { // BaseSubscriber hook
        requests.incrementAndGet(); // Count this first request
        subscription.request(batchSize); // Ask for the first batch only (no unbounded demand)
    } // End of hookOnSubscribe

    @Override // Called for every element
    protected void hookOnNext(T value) { // BaseSubscriber hook
        work.accept(processed.get()); // Process the element synchronously (the slow part)
        processed.incrementAndGet(); // Count it as processed
        if (processedInBatch.incrementAndGet() == batchSize) { // Is the whole batch done?
            processedInBatch.set(0); // Reset the batch counter
            requests.incrementAndGet(); // Count the new request
            request(batchSize); // Ask upstream for the next batch ONLY NOW that the previous one is processed
        } // End of batch-complete block
    } // End of hookOnNext

    public int requestCount() { // Getter used by tests and the comparison
        return requests.get(); // Number of request(n) calls made so far
    } // End of requestCount

    public int processedCount() { // Getter used by tests
        return processed.get(); // Number of items processed so far
    } // End of processedCount
} // End of class
