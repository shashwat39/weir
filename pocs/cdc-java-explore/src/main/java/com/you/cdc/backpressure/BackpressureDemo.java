package com.you.cdc.backpressure;

import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

public class BackpressureDemo {

    record Item(long id, byte[] payload) {}

    public static void main(String[] args) throws InterruptedException {
        String mode = args.length > 0 ? args[0] : "bounded";      // "bounded" or "unbounded"
        int capacity = args.length > 1 ? Integer.parseInt(args[1]) : 100;
        int runSeconds = args.length > 2 ? Integer.parseInt(args[2]) : 20;
        int payloadBytes = args.length > 3 ? Integer.parseInt(args[3]) : 1024; // 1KB/item default

        BlockingQueue<Item> queue = mode.equals("bounded")
                ? new ArrayBlockingQueue<>(capacity)
                : new LinkedBlockingQueue<>(); // no capacity given = Integer.MAX_VALUE, effectively unbounded

        System.out.printf("Mode=%s capacity=%s runSeconds=%d payloadBytes=%d%n",
                mode, mode.equals("bounded") ? String.valueOf(capacity) : "unbounded", runSeconds, payloadBytes);

        AtomicLong produced = new AtomicLong();
        AtomicLong consumed = new AtomicLong();
        AtomicLong blockCount = new AtomicLong();
        AtomicLong totalBlockNanos = new AtomicLong();
        AtomicLong maxQueueSize = new AtomicLong();
        AtomicBoolean running = new AtomicBoolean(true);

        Thread producer = new Thread(() -> {
            long id = 0;
            while (running.get()) {
                Item item = new Item(id++, new byte[payloadBytes]);
                long start = System.nanoTime();
                try {
                    queue.put(item); // blocks here if bounded and full -- this IS the backpressure
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                }
                long waitedNanos = System.nanoTime() - start;
                if (waitedNanos > 5_000_000) { // > 5ms counts as "had to wait"
                    long count = blockCount.incrementAndGet();
                    totalBlockNanos.addAndGet(waitedNanos);
                    if (count == 1 || count % 100 == 0) {
                        System.out.printf("[producer] BLOCKED %.1fms waiting for queue space (block #%d, queue size=%d)%n",
                                waitedNanos / 1_000_000.0, count, queue.size());
                    }
                }
                produced.incrementAndGet();
                maxQueueSize.updateAndGet(m -> Math.max(m, queue.size()));
            }
        }, "producer");

        Thread consumer = new Thread(() -> {
            while (running.get()) {
                Item item;
                try {
                    item = queue.poll(100, TimeUnit.MILLISECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                }
                if (item == null) continue;
                try {
                    Thread.sleep(50); // simulate slow downstream
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                }
                consumed.incrementAndGet();
            }
        }, "consumer");

        Thread monitor = new Thread(() -> {
            Runtime rt = Runtime.getRuntime();
            int t = 0;
            while (running.get()) {
                try { Thread.sleep(1000); } catch (InterruptedException e) { return; }
                t++;
                long usedMb = (rt.totalMemory() - rt.freeMemory()) / (1024 * 1024);
                System.out.printf("[monitor] t+%ds queueSize=%d produced=%d consumed=%d heapUsed=%dMB blocks=%d%n",
                        t, queue.size(), produced.get(), consumed.get(), usedMb, blockCount.get());
            }
        }, "monitor");

        producer.start();
        consumer.start();
        monitor.start();

        Thread.sleep(runSeconds * 1000L);
        running.set(false);
        producer.interrupt();
        consumer.interrupt();
        monitor.interrupt();
        producer.join();
        consumer.join();
        monitor.join();

        System.out.println("---- SUMMARY ----");
        System.out.printf("Produced: %d%n", produced.get());
        System.out.printf("Consumed: %d%n", consumed.get());
        System.out.printf("Backlog left in queue: %d%n", queue.size());
        System.out.printf("Producer block events: %d, total blocked time: %.1fms, avg block: %.2fms%n",
                blockCount.get(), totalBlockNanos.get() / 1_000_000.0,
                blockCount.get() == 0 ? 0 : (totalBlockNanos.get() / 1_000_000.0) / blockCount.get());
        System.out.printf("Max observed queue size: %d%n", maxQueueSize.get());
        Runtime rt = Runtime.getRuntime();
        System.out.printf("Final heap used: %dMB%n", (rt.totalMemory() - rt.freeMemory()) / (1024 * 1024));
    }
}
