package com.clickhouse.client.api.data_formats;

import com.clickhouse.client.api.ClientException;
import com.clickhouse.client.api.data_formats.internal.AbstractBinaryFormatReader;
import com.clickhouse.client.api.data_formats.internal.BinaryStreamReader;
import com.clickhouse.client.api.internal.ResponseSchemaCache;
import com.clickhouse.client.api.query.QuerySettings;
import com.clickhouse.data.ClickHouseDataType;

import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.util.Arrays;
import java.util.Iterator;
import java.util.Map;

public class RowBinaryWithNamesAndTypesFormatReader extends AbstractBinaryFormatReader implements Iterator<Map<String, Object>> {

    private static final int INITIAL_HEADER_CAPACITY = 1024;

    public RowBinaryWithNamesAndTypesFormatReader(InputStream inputStream,
                                                  QuerySettings querySettings,
                                                  BinaryStreamReader.ByteBufferAllocator byteBufferAllocator,
                                                  Map<ClickHouseDataType, Class<?>> typeHintMapping) {
        this(inputStream, querySettings, byteBufferAllocator, typeHintMapping, null);
    }

    /**
     * Creates a reader that takes the schema of a header that came before from a cache.
     * Readers that have the same cache get the same {@link com.clickhouse.client.api.metadata.TableSchema}
     * object for the same header, so a caller must not change the schema or its columns.
     *
     * @param inputStream - stream with data in format RowBinaryWithNamesAndTypes
     * @param querySettings - settings of the query
     * @param byteBufferAllocator - allocator of buffers for values
     * @param typeHintMapping - mapping of data types to Java classes
     * @param schemaCache - cache of parsed headers, or {@code null} to parse the header of each response
     */
    public RowBinaryWithNamesAndTypesFormatReader(InputStream inputStream,
                                                  QuerySettings querySettings,
                                                  BinaryStreamReader.ByteBufferAllocator byteBufferAllocator,
                                                  Map<ClickHouseDataType, Class<?>> typeHintMapping,
                                                  ResponseSchemaCache schemaCache) {
        super(inputStream, querySettings, null, byteBufferAllocator, typeHintMapping);
        readSchema(schemaCache);
    }

    public  RowBinaryWithNamesAndTypesFormatReader(InputStream inputStream,
                                                   QuerySettings querySettings,
                                                   BinaryStreamReader.ByteBufferAllocator byteBufferAllocator) {
        this(inputStream, querySettings, byteBufferAllocator, NO_TYPE_HINT_MAPPING);
    }


    private void readSchema(ResponseSchemaCache schemaCache) {
        try {
            int nCol;
            try {
                nCol = BinaryStreamReader.readVarInt(input);
            } catch (EOFException e) {
                endReached();
                return;
            }
            String[] names = readStrings(nCol);
            String[] types = readStrings(nCol);
            setSchema(schemaCache == null ? ResponseSchemaCache.parse(names, types)
                    : schemaCache.schemaOf(names, types));
        } catch (IOException e) {
            throw new ClientException("Failed to read header", e);
        }
    }

    private String[] readStrings(int count) throws IOException {
        // The count comes from the stream. A stream that is not in this format can give a very large count,
        // so the array grows only as the strings come.
        String[] strings = new String[Math.min(count, INITIAL_HEADER_CAPACITY)];
        for (int i = 0; i < count; i++) {
            if (i == strings.length) {
                strings = Arrays.copyOf(strings, (int) Math.min(count, strings.length * 2L));
            }
            strings[i] = binaryStreamReader.readString();
        }
        return strings;
    }
}
