package com.weir.source;

import java.util.Map;

/**
 * A single decoded row-level change from the source WAL.
 *
 * <p>{@code columns} holds the new row state (empty for DELETE, which has no new row).
 * {@code oldKey} holds whatever old row identity pgoutput provided: the replica identity
 * key columns by default, the full old row only if the table has {@code REPLICA IDENTITY
 * FULL}, or {@code null} when nothing was sent (e.g. an UPDATE that didn't touch the key).
 */
public record WalEvent(
        String lsn,
        String table,
        Operation operation,
        Map<String, Object> columns,
        Map<String, Object> oldKey) {

    public enum Operation {
        INSERT,
        UPDATE,
        DELETE
    }
}
