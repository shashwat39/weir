package com.you.cdc;

import org.postgresql.PGConnection;
import org.postgresql.replication.LogSequenceNumber;
import org.postgresql.replication.PGReplicationStream;

import java.nio.ByteBuffer;
import java.sql.Connection;
import java.sql.DriverManager;
import java.util.Properties;

public class RawReplicationListener {

    public static void main(String[] args) throws Exception {
        String url = "jdbc:postgresql://localhost:5433/postgres";

        Properties props = new Properties();
        props.setProperty("user", "postgres");
        props.setProperty("password", "postgres");
        props.setProperty("assumeMinServerVersion", "10");
        // This flag tells pgjdbc to open a REPLICATION connection, not a normal query connection.
        props.setProperty("replication", "database");
        props.setProperty("preferQueryMode", "simple");

        Connection conn = DriverManager.getConnection(url, props);
        PGConnection pgConn = conn.unwrap(PGConnection.class);

        PGReplicationStream stream = pgConn.getReplicationAPI()
                .replicationStream()
                .logical()
                .withSlotName("java_slot")
                .withSlotOption("proto_version", 1)
                .withSlotOption("publication_names", "cdc_pub")
                .withStatusInterval(10, java.util.concurrent.TimeUnit.SECONDS)
                .start();

        System.out.println("Listening on java_slot... insert/update/delete rows in another terminal now.");

        while (true) {
            // readPending() is non-blocking; returns null if nothing new yet
            ByteBuffer msg = stream.readPending();

            if (msg == null) {
                Thread.sleep(200);
                continue;
            }

            int offset = msg.arrayOffset();
            byte[] source = msg.array();
            int length = source.length - offset;

            // Print raw bytes as text where possible -- pgoutput is binary,
            // so this will look messy, but you'll clearly see byte patterns
            // repeat for INSERT vs UPDATE vs DELETE once you compare a few.
            System.out.println("---- raw message (" + length + " bytes) ----");
            System.out.println(new String(source, offset, length));

            LogSequenceNumber lsn = stream.getLastReceiveLSN();
            System.out.println("LSN: " + lsn);

            // Tell Postgres we've processed up to here -- this is what advances
            // the slot and lets Postgres reclaim WAL. Skip this and WAL just grows.
            stream.setAppliedLSN(lsn);
            stream.setFlushedLSN(lsn);
        }
    }
}
