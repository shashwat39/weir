package com.weir.source;

import java.nio.ByteBuffer;
import java.sql.Connection;
import java.sql.DriverManager;
import java.util.Base64;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import org.postgresql.PGConnection;
import org.postgresql.PGProperty;
import org.postgresql.replication.LogSequenceNumber;
import org.postgresql.replication.PGReplicationStream;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Streams raw pgoutput messages from {@code weir_slot} and logs them undecoded.
 * Decoding the pgoutput binary format is a later step; this only proves messages
 * arrive over the replication connection.
 */
public final class RawReplicationStreamer {

    private static final Logger log = LoggerFactory.getLogger(RawReplicationStreamer.class);

    private static final String SLOT_NAME = "weir_slot";
    private static final String PUBLICATION_NAME = "weir_publication";

    private final String sourceDbUrl;
    private final String sourceDbUser;
    private final String sourceDbPassword;

    public RawReplicationStreamer(String sourceDbUrl, String sourceDbUser, String sourceDbPassword) {
        this.sourceDbUrl = sourceDbUrl;
        this.sourceDbUser = sourceDbUser;
        this.sourceDbPassword = sourceDbPassword;
    }

    public void run() throws Exception {
        Properties props = new Properties();
        PGProperty.USER.set(props, sourceDbUser);
        PGProperty.PASSWORD.set(props, sourceDbPassword);
        PGProperty.ASSUME_MIN_SERVER_VERSION.set(props, "9.4");
        PGProperty.REPLICATION.set(props, "database");
        PGProperty.PREFER_QUERY_MODE.set(props, "simple");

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

                log.info("Streaming from slot '{}' (publication '{}')", SLOT_NAME, PUBLICATION_NAME);

                while (true) {
                    ByteBuffer message = stream.read();

                    byte[] bytes = new byte[message.remaining()];
                    message.get(bytes);

                    log.info("WAL message received: length={} bytes, base64={}",
                            bytes.length, Base64.getEncoder().encodeToString(bytes));

                    // Bare minimum keepalive: ack the LSN we just received so the server
                    // doesn't time out the connection. Full applied/flush feedback is a later step.
                    LogSequenceNumber lsn = stream.getLastReceiveLSN();
                    stream.setAppliedLSN(lsn);
                    stream.setFlushedLSN(lsn);
                    stream.forceUpdateStatus();
                }
            }
        }
    }
}
