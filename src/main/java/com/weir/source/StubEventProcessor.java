package com.weir.source;

import java.util.concurrent.BlockingQueue;
import java.util.concurrent.atomic.AtomicLong;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Drains {@link WalEvent}s off the queue and does nothing with them yet -- a stand-in for the
 * real Kafka-publishing consumer built in a later step. In {@code slowMode} it sleeps briefly
 * per item so a burst of WAL events fills the bounded queue and exercises producer backpressure.
 */
final class StubEventProcessor implements Runnable {

    private static final Logger log = LoggerFactory.getLogger(StubEventProcessor.class);
    private static final long SLOW_MODE_DELAY_MILLIS = 200;

    private final BlockingQueue<WalEvent> queue;
    private final boolean slowMode;
    private final AtomicLong processedCount;

    // Set around the processing of each item so a shutdown watcher can tell "queue empty but
    // still finishing the last item" apart from "truly idle".
    private volatile boolean busy = false;

    StubEventProcessor(BlockingQueue<WalEvent> queue, boolean slowMode, AtomicLong processedCount) {
        this.queue = queue;
        this.slowMode = slowMode;
        this.processedCount = processedCount;
    }

    @Override
    public void run() {
        log.info("Stub event processor started (no-op; slowMode={})", slowMode);
        try {
            while (true) {
                WalEvent event = queue.take();
                busy = true;
                log.debug("Stub processor took event lsn={} table={} op={}",
                        event.lsn(), event.table(), event.operation());
                if (slowMode) {
                    Thread.sleep(SLOW_MODE_DELAY_MILLIS);
                }
                processedCount.incrementAndGet();
                busy = false;
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.info("Stub event processor interrupted, stopping");
        }
    }

    /** True once the queue is empty and no item is currently being processed. */
    boolean isIdle() {
        return !busy && queue.isEmpty();
    }
}
