package com.weir.source;

import java.nio.ByteBuffer;
import java.sql.Connection;
import java.sql.DriverManager;
import java.time.Duration;
import java.time.Instant;
import java.util.Properties;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.postgresql.PGConnection;
import org.postgresql.PGProperty;
import org.postgresql.replication.LogSequenceNumber;
import org.postgresql.replication.PGReplicationStream;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Streams pgoutput messages from {@code weir_slot}, decodes them, and hands decoded
 * {@link WalEvent}s off to a bounded queue consumed by a stub processor thread. Also
 * acknowledges progress back to Postgres via periodic/batched StandbyStatusUpdates so the
 * replication slot doesn't retain WAL indefinitely.
 */
public final class RawReplicationStreamer {

    private static final Logger log = LoggerFactory.getLogger(RawReplicationStreamer.class);

    private static final String SLOT_NAME = "weir_slot";
    private static final String PUBLICATION_NAME = "weir_publication";

    // Small on purpose: with SLOW_CONSUMER_MODE=true, a handful of psql inserts is enough
    // to fill this and observe the producer blocking on put().
    private static final int QUEUE_CAPACITY = 64;

    // App-level ack trigger: whichever of these fires first sends a StandbyStatusUpdate.
    // (See the class-level PGReplicationStream builder's withStatusInterval for the
    // driver's own, independent idle-period/keepalive-reply timer -- see run()'s javadoc.)
    private static final int ACK_BATCH_SIZE = 100;
    private static final Duration ACK_INTERVAL = Duration.ofSeconds(10);

    // Ctrl+C shutdown: how long we'll wait for the consumer to drain whatever's already
    // queued before giving up and exiting non-zero. Keeps shutdown from hanging forever if
    // the consumer is wedged.
    private static final Duration MAX_DRAIN_WAIT = Duration.ofSeconds(10);
    private static final Duration DRAIN_POLL_INTERVAL = Duration.ofMillis(50);

    private final String sourceDbUrl;
    private final String sourceDbUser;
    private final String sourceDbPassword;
    private final boolean slowConsumerMode;
    private final PgOutputDecoder decoder = new PgOutputDecoder();

    // Shared with the shutdown hook thread, which runs concurrently with the read loop below.
    private volatile boolean shuttingDown = false;
    private volatile PGReplicationStream activeStream;
    private volatile StubEventProcessor eventProcessor;
    private volatile String lastLsnSeen = "0/0";
    private final AtomicLong processedCount = new AtomicLong();

    public RawReplicationStreamer(
            String sourceDbUrl, String sourceDbUser, String sourceDbPassword, boolean slowConsumerMode) {
        this.sourceDbUrl = sourceDbUrl;
        this.sourceDbUser = sourceDbUser;
        this.sourceDbPassword = sourceDbPassword;
        this.slowConsumerMode = slowConsumerMode;
    }

    /**
     * Runs the read loop until interrupted, the connection fails, or a SIGINT-driven shutdown
     * completes (see {@link #installShutdownHook()}).
     *
     * <p><b>Keepalive/StandbyStatusUpdate design:</b> pgjdbc's {@link PGReplicationStream}
     * does not surface raw {@code PrimaryKeepAliveMessage} frames to application code --
     * they're consumed inside {@code stream.read()} itself. When a keepalive with
     * {@code replyRequested=1} arrives, or when {@code withStatusInterval} below elapses with
     * the connection otherwise idle, the driver replies immediately and automatically using
     * whatever LSNs were last set via {@code setAppliedLSN}/{@code setFlushedLSN}. That covers
     * requirement 1 (immediate reply to server-requested keepalives) and half of requirement 4
     * (idle periods with zero WAL traffic) without any code here -- there is no separate thread
     * or timeout parameter for it because {@code withStatusInterval(10, SECONDS)} on the stream
     * builder is exactly that: the driver's own internal timer.
     *
     * <p>What <i>this</i> loop controls is the app-level part: after every decoded message it
     * updates the driver's cached applied/flushed LSN (cheap, no I/O), then explicitly calls
     * {@code forceUpdateStatus()} -- sending a real StandbyStatusUpdate over the wire -- once
     * either {@link #ACK_BATCH_SIZE} messages have been processed or {@link #ACK_INTERVAL} has
     * elapsed since the last one, whichever comes first. This is integrated directly into the
     * main polling loop's per-iteration bookkeeping, not a background thread: since
     * {@code stream.read()} blocks until a message arrives, there's no way for a separate timer
     * to fire independently of message arrival anyway -- during genuine idle gaps (no WAL
     * activity at all) it's the driver's own {@code withStatusInterval} timer, not this batching
     * logic, that keeps status updates flowing.
     */
    public void run() throws Exception {
        installShutdownHook();

        Properties props = new Properties();
        PGProperty.USER.set(props, sourceDbUser);
        PGProperty.PASSWORD.set(props, sourceDbPassword);
        PGProperty.ASSUME_MIN_SERVER_VERSION.set(props, "9.4");
        PGProperty.REPLICATION.set(props, "database");
        PGProperty.PREFER_QUERY_MODE.set(props, "simple");

        BlockingQueue<WalEvent> queue = new ArrayBlockingQueue<>(QUEUE_CAPACITY);
        StubEventProcessor processor = new StubEventProcessor(queue, slowConsumerMode, processedCount);
        eventProcessor = processor;
        Thread processorThread = new Thread(processor, "wal-event-processor");
        processorThread.setDaemon(true);
        processorThread.start();

        try (Connection connection = DriverManager.getConnection(sourceDbUrl, props)) {
            PGConnection replicationConnection = connection.unwrap(PGConnection.class);

            try (PGReplicationStream stream = replicationConnection.getReplicationAPI()
                    .replicationStream()
                    .logical()
                    .withSlotName(SLOT_NAME)
                    .withSlotOption("proto_version", 1)
                    .withSlotOption("publication_names", PUBLICATION_NAME)
                    .withStatusInterval(10, TimeUnit.SECONDS)
                    .start()) {

                activeStream = stream;
                log.info("Streaming from slot '{}' (publication '{}'), queueCapacity={}, slowConsumerMode={}",
                        SLOT_NAME, PUBLICATION_NAME, QUEUE_CAPACITY, slowConsumerMode);

                int messagesSinceAck = 0;
                Instant lastAck = Instant.now();

                while (!shuttingDown) {
                    ByteBuffer message;
                    try {
                        message = stream.read();
                    } catch (Exception e) {
                        if (shuttingDown) {
                            // Shutdown hook closed the stream to unblock this read; nothing was
                            // mid-decode, so there's nothing to finish -- just stop cleanly.
                            log.debug("Replication stream closed for shutdown: {}", e.toString());
                            break;
                        }
                        throw e;
                    }
                    LogSequenceNumber receiveLsn = stream.getLastReceiveLSN();
                    lastLsnSeen = receiveLsn.asString();

                    PgOutputDecoder.DecodedMessage decoded = decoder.decode(message, receiveLsn.asString());
                    log.info(decoded.logLine());

                    if (decoded.event() != null) {
                        WalEvent event = decoded.event();
                        if (queue.remainingCapacity() == 0) {
                            log.warn("[{}] Queue full (capacity={}); producer blocking on put() for lsn={} table={} op={}",
                                    Instant.now(), QUEUE_CAPACITY, event.lsn(), event.table(), event.operation());
                        }
                        queue.put(event);
                    }

                    stream.setAppliedLSN(receiveLsn);
                    stream.setFlushedLSN(receiveLsn);

                    messagesSinceAck++;
                    boolean batchDue = messagesSinceAck >= ACK_BATCH_SIZE;
                    boolean intervalDue = Duration.between(lastAck, Instant.now()).compareTo(ACK_INTERVAL) >= 0;
                    if (batchDue || intervalDue) {
                        stream.forceUpdateStatus();
                        log.info("StandbyStatusUpdate sent: lsn={} reason={}",
                                receiveLsn.asString(), batchDue ? "batch(" + messagesSinceAck + ")" : "interval");
                        messagesSinceAck = 0;
                        lastAck = Instant.now();
                    }
                }

                if (shuttingDown) {
                    log.info("WAL reader stopped accepting new messages (shutdown in progress)");
                }
            }
        }
    }

    /**
     * Registers a JVM shutdown hook so Ctrl+C (SIGINT) ends the run cleanly instead of killing
     * the process mid-stream. This runs on a JVM-managed thread concurrently with the read loop
     * in {@link #run()}, so all state it touches ({@link #shuttingDown}, {@link #activeStream})
     * is volatile.
     *
     * <p>A shutdown hook (rather than a {@code sun.misc.Signal} handler) is enough here: the
     * JVM's default SIGINT handling already runs registered shutdown hooks before exiting, and
     * that's a public, supported API -- no need to install a custom signal handler for a single
     * signal we're not trying to customize further. The one wrinkle is the exit code: calling
     * {@code Runtime.exit()} from inside a running shutdown hook blocks forever (shutdown is
     * already in progress), so once cleanup is done we call {@link Runtime#halt(int)} instead,
     * which is explicitly documented as safe to call from a shutdown hook and lets us set the
     * exact code (0 = drained, 1 = drain timed out).
     */
    private void installShutdownHook() {
        Thread hook = new Thread(this::shutdown, "weir-shutdown");
        Runtime.getRuntime().addShutdownHook(hook);
    }

    private void shutdown() {
        Instant start = Instant.now();
        shuttingDown = true;
        log.info("Shutdown requested (SIGINT); stopping WAL reader and draining queue (max {}s)",
                MAX_DRAIN_WAIT.getSeconds());

        // Unblocks a stream.read() the reader thread may be parked in; if it's already past
        // read() and mid-decode, this has no effect on that in-flight work.
        PGReplicationStream stream = activeStream;
        if (stream != null) {
            try {
                stream.close();
            } catch (Exception e) {
                log.debug("Error closing replication stream during shutdown: {}", e.toString());
            }
        }

        boolean drained = awaitDrain(MAX_DRAIN_WAIT);
        Duration drainDuration = Duration.between(start, Instant.now());

        log.info("Shutdown summary: eventsProcessed={} lastLsn={} drainDurationMs={} drainCompleted={}",
                processedCount.get(), lastLsnSeen, drainDuration.toMillis(), drained);

        Runtime.getRuntime().halt(drained ? 0 : 1);
    }

    private boolean awaitDrain(Duration maxWait) {
        StubEventProcessor processor = eventProcessor;
        if (processor == null) {
            return true;
        }
        Instant deadline = Instant.now().plus(maxWait);
        while (!processor.isIdle()) {
            if (Instant.now().isAfter(deadline)) {
                return false;
            }
            try {
                Thread.sleep(DRAIN_POLL_INTERVAL.toMillis());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return false;
            }
        }
        return true;
    }
}
