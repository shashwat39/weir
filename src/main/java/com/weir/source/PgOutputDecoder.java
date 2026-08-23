package com.weir.source;

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.postgresql.replication.LogSequenceNumber;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Decodes pgoutput logical replication messages (protocol version 1) into readable text.
 * Begin/Commit/Relation are decoded directly; Insert/Update/Delete are decoded into
 * {@link WalEvent}s using the Relation metadata cached from earlier Relation messages.
 */
final class PgOutputDecoder {

    private static final Logger log = LoggerFactory.getLogger(PgOutputDecoder.class);

    // https://www.postgresql.org/docs/current/catalog-pg-type.html - common built-in type OIDs.
    private static final Map<Integer, String> TYPE_NAMES = Map.ofEntries(
            Map.entry(16, "bool"),
            Map.entry(17, "bytea"),
            Map.entry(18, "char"),
            Map.entry(20, "int8"),
            Map.entry(21, "int2"),
            Map.entry(23, "int4"),
            Map.entry(25, "text"),
            Map.entry(114, "json"),
            Map.entry(700, "float4"),
            Map.entry(701, "float8"),
            Map.entry(1042, "bpchar"),
            Map.entry(1043, "varchar"),
            Map.entry(1082, "date"),
            Map.entry(1114, "timestamp"),
            Map.entry(1184, "timestamptz"),
            Map.entry(1700, "numeric"),
            Map.entry(2950, "uuid"),
            Map.entry(3802, "jsonb"));

    private final Map<Integer, RelationInfo> relations = new HashMap<>();

    /** A decoded message: always a log-ready line, plus the {@link WalEvent} for row changes. */
    record DecodedMessage(String logLine, WalEvent event) {
    }

    /** Decodes one message and returns a human-readable line describing it. */
    String describe(ByteBuffer buffer, String lsn) {
        return decode(buffer, lsn).logLine();
    }

    /**
     * Decodes one message. For Insert/Update/Delete, {@link DecodedMessage#event()} carries the
     * resulting {@link WalEvent} so the caller can enqueue it; for every other message type it's
     * {@code null} since there's nothing to hand off downstream.
     */
    DecodedMessage decode(ByteBuffer buffer, String lsn) {
        char messageType = (char) buffer.get();
        log.debug("=== pgoutput message === lsn={} type='{}' payloadBytes={}",
                lsn, messageType, buffer.remaining());
        return switch (messageType) {
            case 'B' -> new DecodedMessage(describeBegin(buffer), null);
            case 'C' -> new DecodedMessage(describeCommit(buffer), null);
            case 'R' -> new DecodedMessage(describeRelation(buffer), null);
            case 'I', 'U', 'D' -> {
                WalEvent event = decodeWalEvent(messageType, buffer, lsn);
                yield new DecodedMessage(formatWalEvent(event), event);
            }
            default -> {
                log.warn("Unhandled message type '{}' payloadHex=[{}] lsn={}",
                        messageType, hexPreview(buffer), lsn);
                yield new DecodedMessage("unhandled message type: " + messageType, null);
            }
        };
    }

    private String describeBegin(ByteBuffer buffer) {
        long finalLsn = buffer.getLong();
        long commitTimestampMicros = buffer.getLong(); // unused for now
        int xid = buffer.getInt();
        log.debug("BEGIN parsed: finalLsn={} commitTimestamp(micros)={} xid={}",
                formatLsn(finalLsn), commitTimestampMicros, xid);
        return "BEGIN txn=" + xid + " lsn=" + formatLsn(finalLsn);
    }

    private String describeCommit(ByteBuffer buffer) {
        byte flags = buffer.get();
        long commitLsn = buffer.getLong();
        long endLsn = buffer.getLong();
        long commitTimestampMicros = buffer.getLong();
        log.debug("COMMIT parsed: flags={} commitLsn={} endLsn={} commitTimestamp(micros)={}",
                flags, formatLsn(commitLsn), formatLsn(endLsn), commitTimestampMicros);
        return "COMMIT lsn=" + formatLsn(commitLsn);
    }

    private String describeRelation(ByteBuffer buffer) {
        int relationId = buffer.getInt();
        String namespace = readCString(buffer);
        String relationName = readCString(buffer);
        byte replicaIdentity = buffer.get();
        short columnCount = buffer.getShort();
        log.debug("RELATION parsed: relationId={} schema={} name={} replicaIdentity='{}' columns={}",
                relationId, namespace, relationName, (char) replicaIdentity, columnCount);

        List<ColumnInfo> columns = new ArrayList<>(columnCount);
        for (int i = 0; i < columnCount; i++) {
            boolean isKey = buffer.get() == 1; // column flags: 1 = part of the replica identity key
            String columnName = readCString(buffer);
            int typeOid = buffer.getInt();
            int typeModifier = buffer.getInt(); // unused for now
            log.debug("  column[{}] name={} typeOid={} ({}) typeModifier={} partOfReplicaIdentity={}",
                    i, columnName, typeOid, typeName(typeOid), typeModifier, isKey);
            columns.add(new ColumnInfo(columnName, typeOid, isKey));
        }

        relations.put(relationId, new RelationInfo(namespace, relationName, columns));
        log.debug("Cached relation metadata: relationId={} -> {}.{} ({} columns)",
                relationId, namespace, relationName, columns.size());

        String columnDescription = columns.stream()
                .map(column -> column.name() + ":" + typeName(column.typeOid()))
                .collect(Collectors.joining(", "));
        return "Relation: " + namespace + "." + relationName + " (" + columnDescription + ")";
    }

    /**
     * Decodes an Insert/Update/Delete message.
     *
     * <p>Wire layout (relation OID + tuples already established via captured bytes from a
     * real pgoutput stream): Insert is {@code Int32 relationId, Byte1('N'), TupleData}.
     * Delete is {@code Int32 relationId, Byte1('K' or 'O'), TupleData}. Update is
     * {@code Int32 relationId, [Byte1('K' or 'O'), TupleData], Byte1('N'), TupleData} where
     * the bracketed old-tuple part is only present if the update changed a replica identity
     * column ('K') or the table is REPLICA IDENTITY FULL ('O').
     */
    WalEvent decodeWalEvent(char messageType, ByteBuffer buffer, String lsn) {
        int relationId = buffer.getInt();
        RelationInfo relation = relations.get(relationId);
        if (relation == null) {
            log.error("No cached Relation for relationId={} (cache currently holds: {})",
                    relationId, relations.keySet());
            throw new IllegalStateException(
                    "Received row change for relation id " + relationId + " with no prior Relation message");
        }
        String table = relation.namespace() + "." + relation.name();
        log.debug("Row change: relationId={} -> table={} operation='{}'", relationId, table, messageType);

        Map<String, Object> columns = Map.of();
        Map<String, Object> oldKey = null;

        switch (messageType) {
            case 'I' -> {
                byte newTupleTag = buffer.get();
                log.debug("INSERT tuple tag='{}' (always 'N' = new tuple)", (char) newTupleTag);
                columns = readTupleData(buffer, relation, false);
            }
            case 'U' -> {
                byte tag = buffer.get();
                log.debug("UPDATE first tag='{}' ('K'=key changed, 'O'=REPLICA IDENTITY FULL, 'N'=new only)",
                        (char) tag);
                if (tag == 'K' || tag == 'O') {
                    log.debug("UPDATE decoding old tuple first (keyOnly={})...", tag == 'K');
                    oldKey = readTupleData(buffer, relation, tag == 'K');
                    byte newTupleTag = buffer.get();
                    log.debug("UPDATE old tuple decoded ({} entries); now reading new tuple, tag='{}'",
                            oldKey.size(), (char) newTupleTag);
                }
                columns = readTupleData(buffer, relation, false);
            }
            case 'D' -> {
                byte tag = buffer.get();
                log.debug("DELETE old-tuple tag='{}' ('K'=key only, 'O'=full old row)", (char) tag);
                oldKey = readTupleData(buffer, relation, tag == 'K');
            }
            default -> throw new IllegalArgumentException("Not a row change message: " + messageType);
        }

        WalEvent.Operation operation = switch (messageType) {
            case 'I' -> WalEvent.Operation.INSERT;
            case 'U' -> WalEvent.Operation.UPDATE;
            case 'D' -> WalEvent.Operation.DELETE;
            default -> throw new IllegalArgumentException("Not a row change message: " + messageType);
        };

        WalEvent event = new WalEvent(lsn, table, operation, columns, oldKey);
        log.debug("Decoded WalEvent: op={} table={} columns={} oldKey={}",
                operation, table, columns, oldKey == null ? "none" : oldKey);
        return event;
    }

    /**
     * Reads a TupleData submessage. {@code keyOnly} is true for a 'K' (key) tuple, where
     * pgoutput sends one column per relation column but only fills in real data for columns
     * that are part of the replica identity key -- every other column is sent as kind 'n',
     * which would otherwise look like a genuine NULL. When {@code keyOnly} is true those
     * non-key placeholder entries are dropped instead of recorded as null.
     */
    private Map<String, Object> readTupleData(ByteBuffer buffer, RelationInfo relation, boolean keyOnly) {
        short columnCount = buffer.getShort();
        log.debug("TupleData: {} column entries (keyOnly={})", columnCount, keyOnly);
        Map<String, Object> values = new LinkedHashMap<>();
        for (int i = 0; i < columnCount; i++) {
            ColumnInfo column = relation.columns().get(i);
            byte kind = buffer.get();
            log.debug("  tuple[{}] {} kind='{}'", i, column.name(), (char) kind);
            switch (kind) {
                case 'n' -> {
                    if (!keyOnly || column.isKey()) {
                        log.debug("    -> NULL recorded");
                        values.put(column.name(), null);
                    } else {
                        log.debug("    -> placeholder NULL dropped (non-key column of a 'K' key tuple)");
                    }
                }
                case 'u' -> {
                    // Unchanged TOASTed value: not part of the update, no data sent. Skip it
                    // rather than recording a misleading null.
                    log.debug("    -> unchanged TOASTed value, skipped (column keeps its old value)");
                }
                case 't', 'b' -> {
                    int length = buffer.getInt();
                    byte[] data = new byte[length];
                    buffer.get(data);
                    String text = new String(data, StandardCharsets.UTF_8);
                    Object parsed = parseValue(text, column.typeOid());
                    log.debug("    -> length={} raw=\"{}\" parsed={} ({})",
                            length, text, parsed, parsed.getClass().getSimpleName());
                    values.put(column.name(), parsed);
                }
                default -> throw new IllegalStateException("Unexpected tuple data kind: " + (char) kind);
            }
        }
        log.debug("TupleData done: {} values produced", values.size());
        return values;
    }

    private static Object parseValue(String text, int typeOid) {
        return switch (typeOid) {
            case 21, 23 -> Integer.valueOf(text); // int2, int4
            case 20 -> Long.valueOf(text); // int8
            case 700 -> Float.valueOf(text); // float4
            case 701 -> Double.valueOf(text); // float8
            case 16 -> "t".equals(text); // bool
            default -> text; // text, varchar, timestamp(tz), numeric, etc. kept as-is
        };
    }

    private static String formatWalEvent(WalEvent event) {
        Map<String, Object> primary =
                event.operation() == WalEvent.Operation.DELETE ? event.oldKey() : event.columns();

        StringBuilder sb = new StringBuilder();
        sb.append(event.operation()).append(' ').append(event.table());

        String columnText = formatColumns(primary);
        if (!columnText.isEmpty()) {
            sb.append(' ').append(columnText);
        }
        if (event.operation() == WalEvent.Operation.UPDATE
                && event.oldKey() != null
                && !event.oldKey().isEmpty()) {
            sb.append(" oldKey={").append(formatColumns(event.oldKey())).append('}');
        }
        sb.append(" lsn=").append(event.lsn());
        return sb.toString();
    }

    private static String formatColumns(Map<String, Object> columns) {
        if (columns == null || columns.isEmpty()) {
            return "";
        }
        return columns.entrySet().stream()
                .map(entry -> entry.getKey() + "=" + formatValue(entry.getValue()))
                .collect(Collectors.joining(" "));
    }

    private static String formatValue(Object value) {
        if (value == null) {
            return "null";
        }
        if (value instanceof String s) {
            return "\"" + s + "\"";
        }
        return String.valueOf(value);
    }

    private static String formatLsn(long lsn) {
        return LogSequenceNumber.valueOf(lsn).asString();
    }

    private static String typeName(int typeOid) {
        return TYPE_NAMES.getOrDefault(typeOid, "oid:" + typeOid);
    }

    private static String readCString(ByteBuffer buffer) {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        byte b;
        while ((b = buffer.get()) != 0) {
            bytes.write(b);
        }
        return bytes.toString(StandardCharsets.UTF_8);
    }

    /** Hex preview of the remaining (unread) payload, without consuming the buffer. */
    private static String hexPreview(ByteBuffer buffer) {
        ByteBuffer view = buffer.duplicate();
        StringBuilder sb = new StringBuilder();
        int shown = 0;
        while (view.hasRemaining() && shown < 32) {
            if (shown > 0) {
                sb.append(' ');
            }
            sb.append(String.format("%02x", view.get()));
            shown++;
        }
        if (view.hasRemaining()) {
            sb.append(" ...(").append(view.remaining()).append(" more)");
        }
        return sb.toString();
    }

    private record ColumnInfo(String name, int typeOid, boolean isKey) {
    }

    private record RelationInfo(String namespace, String name, List<ColumnInfo> columns) {
    }
}
