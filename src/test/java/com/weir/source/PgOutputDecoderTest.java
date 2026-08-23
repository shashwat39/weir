package com.weir.source;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.ByteBuffer;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * Feeds real pgoutput byte sequences (captured from a running Postgres instance via
 * {@code weir_slot} against {@code test_events}) into {@link PgOutputDecoder} and asserts
 * the resulting {@link WalEvent} fields.
 */
class PgOutputDecoderTest {

    // Relation public.test_events (id:int4 key, name:text, updated_at:timestamptz).
    private static final String RELATION_HEX =
            "52000040067075626c696300746573745f6576656e7473006400030169640000000017ffffffff"
                    + "006e616d650000000019ffffffff00757064617465645f617400000004a0ffffffff";

    // INSERT ... VALUES ('bravo') producing row id=1.
    private static final String INSERT_HEX =
            "49000040064e00037400000001317400000005627261766f7400000020"
                    + "323032362d30382d32332031313a31303a34312e3239313233362b30353a3330";

    // UPDATE test_events SET id = 999 WHERE id = 1 (changes the key, so pgoutput sends a 'K' old-tuple).
    private static final String UPDATE_WITH_KEY_CHANGE_HEX =
            "55000040064b00037400000001316e6e4e000374000000033939397400000005627261766f7400000020"
                    + "323032362d30382d32332031313a31303a34312e3239313233362b30353a3330";

    // DELETE FROM test_events WHERE id = 999.
    private static final String DELETE_HEX = "44000040064b000374000000033939396e6e";

    @Test
    void decodesRelationMessage() {
        PgOutputDecoder decoder = new PgOutputDecoder();

        String description = decoder.describe(bufferOf(RELATION_HEX), "0/0");

        assertEquals("Relation: public.test_events (id:int4, name:text, updated_at:timestamptz)", description);
    }

    @Test
    void decodesInsertUsingCachedRelation() {
        PgOutputDecoder decoder = new PgOutputDecoder();
        decoder.describe(bufferOf(RELATION_HEX), "0/0");

        WalEvent event = decodeRowEvent(decoder, INSERT_HEX, "0/19A0400");

        assertEquals("0/19A0400", event.lsn());
        assertEquals("public.test_events", event.table());
        assertEquals(WalEvent.Operation.INSERT, event.operation());
        assertEquals(Map.of("id", 1, "name", "bravo", "updated_at", "2026-08-23 11:10:41.291236+05:30"),
                event.columns());
        assertNull(event.oldKey());
    }

    @Test
    void decodesUpdateWithKeyChangeCapturingOldKeyOnly() {
        PgOutputDecoder decoder = new PgOutputDecoder();
        decoder.describe(bufferOf(RELATION_HEX), "0/0");

        WalEvent event = decodeRowEvent(decoder, UPDATE_WITH_KEY_CHANGE_HEX, "0/19A05B8");

        assertEquals(WalEvent.Operation.UPDATE, event.operation());
        assertEquals(Map.of("id", 999, "name", "bravo", "updated_at", "2026-08-23 11:10:41.291236+05:30"),
                event.columns());
        // Only the key column (id) is present -- name/updated_at were not sent for a 'K' tuple,
        // so they must not appear as (misleading) nulls.
        assertEquals(Map.of("id", 1), event.oldKey());
    }

    @Test
    void decodesDeleteCapturingKeyOnly() {
        PgOutputDecoder decoder = new PgOutputDecoder();
        decoder.describe(bufferOf(RELATION_HEX), "0/0");

        WalEvent event = decodeRowEvent(decoder, DELETE_HEX, "0/19A0698");

        assertEquals(WalEvent.Operation.DELETE, event.operation());
        assertTrue(event.columns().isEmpty());
        assertEquals(Map.of("id", 999), event.oldKey());
    }

    private static WalEvent decodeRowEvent(PgOutputDecoder decoder, String hex, String lsn) {
        ByteBuffer buffer = bufferOf(hex);
        char messageType = (char) buffer.get();
        return decoder.decodeWalEvent(messageType, buffer, lsn);
    }

    private static ByteBuffer bufferOf(String hex) {
        byte[] bytes = new byte[hex.length() / 2];
        for (int i = 0; i < bytes.length; i++) {
            bytes[i] = (byte) Integer.parseInt(hex.substring(i * 2, i * 2 + 2), 16);
        }
        return ByteBuffer.wrap(bytes);
    }
}
