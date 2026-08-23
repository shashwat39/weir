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

/**
 * Decodes pgoutput logical replication messages (protocol version 1) into readable text.
 * Begin/Commit/Relation are decoded directly; Insert/Update/Delete are decoded into
 * {@link WalEvent}s using the Relation metadata cached from earlier Relation messages.
 */
final class PgOutputDecoder {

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

    /** Decodes one message and returns a human-readable line describing it. */
    String describe(ByteBuffer buffer, String lsn) {
        char messageType = (char) buffer.get();
        return switch (messageType) {
            case 'B' -> describeBegin(buffer);
            case 'C' -> describeCommit(buffer);
            case 'R' -> describeRelation(buffer);
            case 'I', 'U', 'D' -> formatWalEvent(decodeWalEvent(messageType, buffer, lsn));
            default -> "unhandled message type: " + messageType;
        };
    }

    private String describeBegin(ByteBuffer buffer) {
        long finalLsn = buffer.getLong();
        buffer.getLong(); // commit timestamp, unused for now
        int xid = buffer.getInt();
        return "BEGIN txn=" + xid + " lsn=" + formatLsn(finalLsn);
    }

    private String describeCommit(ByteBuffer buffer) {
        buffer.get(); // flags, currently unused
        long commitLsn = buffer.getLong();
        buffer.getLong(); // end LSN, unused for now
        buffer.getLong(); // commit timestamp, unused for now
        return "COMMIT lsn=" + formatLsn(commitLsn);
    }

    private String describeRelation(ByteBuffer buffer) {
        int relationId = buffer.getInt();
        String namespace = readCString(buffer);
        String relationName = readCString(buffer);
        buffer.get(); // replica identity setting, unused for now
        short columnCount = buffer.getShort();

        List<ColumnInfo> columns = new ArrayList<>(columnCount);
        for (int i = 0; i < columnCount; i++) {
            boolean isKey = buffer.get() == 1; // column flags: 1 = part of the replica identity key
            String columnName = readCString(buffer);
            int typeOid = buffer.getInt();
            buffer.getInt(); // type modifier, unused for now
            columns.add(new ColumnInfo(columnName, typeOid, isKey));
        }

        relations.put(relationId, new RelationInfo(namespace, relationName, columns));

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
            throw new IllegalStateException(
                    "Received row change for relation id " + relationId + " with no prior Relation message");
        }
        String table = relation.namespace() + "." + relation.name();

        Map<String, Object> columns = Map.of();
        Map<String, Object> oldKey = null;

        switch (messageType) {
            case 'I' -> {
                buffer.get(); // 'N', new tuple tag
                columns = readTupleData(buffer, relation, false);
            }
            case 'U' -> {
                byte tag = buffer.get(); // 'K', 'O', or 'N'
                if (tag == 'K' || tag == 'O') {
                    oldKey = readTupleData(buffer, relation, tag == 'K');
                    buffer.get(); // 'N', new tuple tag
                }
                columns = readTupleData(buffer, relation, false);
            }
            case 'D' -> {
                byte tag = buffer.get(); // 'K' or 'O'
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

        return new WalEvent(lsn, table, operation, columns, oldKey);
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
        Map<String, Object> values = new LinkedHashMap<>();
        for (int i = 0; i < columnCount; i++) {
            ColumnInfo column = relation.columns().get(i);
            byte kind = buffer.get();
            switch (kind) {
                case 'n' -> {
                    if (!keyOnly || column.isKey()) {
                        values.put(column.name(), null);
                    }
                }
                case 'u' -> {
                    // Unchanged TOASTed value: not part of the update, no data sent. Skip it
                    // rather than recording a misleading null.
                }
                case 't', 'b' -> {
                    int length = buffer.getInt();
                    byte[] data = new byte[length];
                    buffer.get(data);
                    String text = new String(data, StandardCharsets.UTF_8);
                    values.put(column.name(), parseValue(text, column.typeOid()));
                }
                default -> throw new IllegalStateException("Unexpected tuple data kind: " + (char) kind);
            }
        }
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

    private record ColumnInfo(String name, int typeOid, boolean isKey) {
    }

    private record RelationInfo(String namespace, String name, List<ColumnInfo> columns) {
    }
}
