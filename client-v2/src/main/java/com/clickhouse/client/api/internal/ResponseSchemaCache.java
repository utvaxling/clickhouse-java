package com.clickhouse.client.api.internal;

import com.clickhouse.client.api.metadata.TableSchema;
import com.clickhouse.data.ClickHouseColumn;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Keeps the parsed header of responses. A response in a format with names and types starts with the names and
 * the types of its columns as text. An application sends the same few queries many times, so the same header
 * comes again and again. Parsing the type of each column costs much more than finding the header that was
 * parsed before.
 *
 * <p>The key is the exact text of the names and of the types, in the order of the header. A header gives the
 * same {@link TableSchema} object each time, to each thread: a caller must not change the schema or its columns.
 *
 * <p>The size has a limit: the cache keeps at most {@link #MAX_COLUMNS} columns in total. When a new header does
 * not fit, the cache drops everything and starts again. A header with more columns than the limit is parsed
 * each time.
 *
 * <p>This class is internal API. It can change without notice.
 */
public final class ResponseSchemaCache {

    /**
     * Maximum number of columns of all kept headers together.
     */
    public static final int MAX_COLUMNS = 4096;

    private final ConcurrentHashMap<Header, TableSchema> schemas = new ConcurrentHashMap<>();

    /**
     * Number of columns of all kept headers. Guarded by {@code this}.
     */
    private int keptColumns;

    /**
     * Returns the schema of a header. Parses the header only when the cache does not have it.
     * The arrays must not change after the call: the cache keeps them.
     *
     * @param names column names in the order of the header
     * @param types column types in the order of the header, as the server sent them
     * @return schema of the header; the same object for the same header while the cache keeps it
     */
    public TableSchema schemaOf(String[] names, String[] types) {
        Header header = new Header(names, types);
        TableSchema schema = schemas.get(header);
        if (schema == null) {
            schema = keep(header, parse(names, types));
        }
        return schema;
    }

    /**
     * Parses a header without a cache.
     *
     * @param names column names in the order of the header
     * @param types column types in the order of the header, as the server sent them
     * @return new schema
     */
    public static TableSchema parse(String[] names, String[] types) {
        List<ClickHouseColumn> columns = new ArrayList<>(names.length);
        for (int i = 0; i < names.length; i++) {
            columns.add(ClickHouseColumn.of(names[i], types[i]));
        }
        return new TableSchema(columns);
    }

    /**
     * Returns number of kept headers.
     *
     * @return number of kept headers
     */
    public int size() {
        return schemas.size();
    }

    private synchronized TableSchema keep(Header header, TableSchema schema) {
        int columns = header.names.length;
        if (columns > MAX_COLUMNS) {
            return schema;
        }
        TableSchema kept = schemas.get(header);
        if (kept != null) {
            return kept; // another thread parsed the same header at the same time
        }
        if (keptColumns + columns > MAX_COLUMNS) {
            schemas.clear();
            keptColumns = 0;
        }
        schemas.put(header, schema);
        keptColumns += columns;
        return schema;
    }

    private static final class Header {
        private final String[] names;
        private final String[] types;
        private final int hash;

        Header(String[] names, String[] types) {
            this.names = names;
            this.types = types;
            this.hash = 31 * Arrays.hashCode(names) + Arrays.hashCode(types);
        }

        @Override
        public int hashCode() {
            return hash;
        }

        @Override
        public boolean equals(Object other) {
            if (this == other) {
                return true;
            }
            if (!(other instanceof Header)) {
                return false;
            }
            Header that = (Header) other;
            return hash == that.hash && Arrays.equals(names, that.names) && Arrays.equals(types, that.types);
        }
    }
}
