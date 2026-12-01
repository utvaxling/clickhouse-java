package com.clickhouse.client.api.internal;

import com.clickhouse.client.api.metadata.TableSchema;
import com.clickhouse.data.ClickHouseDataType;
import org.testng.Assert;
import org.testng.annotations.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

@Test(groups = {"unit"})
public class ResponseSchemaCacheTest {

    @Test
    public void testSameHeaderGivesSameSchema() {
        ResponseSchemaCache cache = new ResponseSchemaCache();

        TableSchema first = cache.schemaOf(new String[]{"id", "name"}, new String[]{"UInt64", "Nullable(String)"});
        // New arrays and new strings with the same text, as a new response gives them
        TableSchema second = cache.schemaOf(new String[]{new String("id"), new String("name")},
                new String[]{new String("UInt64"), new String("Nullable(String)")});

        Assert.assertSame(second, first);
        Assert.assertEquals(cache.size(), 1);
        Assert.assertEquals(first.getColumns().size(), 2);
        Assert.assertEquals(first.getColumnByName("id").getDataType(), ClickHouseDataType.UInt64);
        Assert.assertEquals(first.getColumnByName("name").getDataType(), ClickHouseDataType.String);
        Assert.assertTrue(first.getColumnByName("name").isNullable());
        Assert.assertEquals(first.nameToColumnIndex("name"), 2);
    }

    @Test
    public void testDifferentHeaderGivesDifferentSchema() {
        ResponseSchemaCache cache = new ResponseSchemaCache();
        TableSchema base = cache.schemaOf(new String[]{"a", "b"}, new String[]{"Int32", "String"});

        TableSchema otherType = cache.schemaOf(new String[]{"a", "b"}, new String[]{"Int64", "String"});
        Assert.assertNotSame(otherType, base);
        Assert.assertEquals(otherType.getColumnByName("a").getDataType(), ClickHouseDataType.Int64);
        Assert.assertEquals(base.getColumnByName("a").getDataType(), ClickHouseDataType.Int32);

        TableSchema otherName = cache.schemaOf(new String[]{"a", "c"}, new String[]{"Int32", "String"});
        Assert.assertNotSame(otherName, base);
        Assert.assertEquals(otherName.nameToColumnIndex("c"), 2);

        TableSchema otherOrder = cache.schemaOf(new String[]{"b", "a"}, new String[]{"String", "Int32"});
        Assert.assertNotSame(otherOrder, base);
        Assert.assertEquals(otherOrder.nameToColumnIndex("a"), 2);

        TableSchema otherCount = cache.schemaOf(new String[]{"a"}, new String[]{"Int32"});
        Assert.assertNotSame(otherCount, base);
        Assert.assertEquals(otherCount.getColumns().size(), 1);

        // A name that moves to the next column must not look like the same header
        TableSchema joined = cache.schemaOf(new String[]{"ab", ""}, new String[]{"Int32", "String"});
        Assert.assertNotSame(joined, base);

        Assert.assertEquals(cache.size(), 6);
        Assert.assertSame(cache.schemaOf(new String[]{"a", "b"}, new String[]{"Int32", "String"}), base);
    }

    @Test
    public void testParseDoesNotUseTheCache() {
        TableSchema first = ResponseSchemaCache.parse(new String[]{"a"}, new String[]{"Int32"});
        TableSchema second = ResponseSchemaCache.parse(new String[]{"a"}, new String[]{"Int32"});
        Assert.assertNotSame(second, first);
        Assert.assertEquals(second.getColumnByName("a").getDataType(), ClickHouseDataType.Int32);
    }

    @Test
    public void testCacheStartsAgainWhenTheLimitIsReached() {
        ResponseSchemaCache cache = new ResponseSchemaCache();
        int columnsOfHeader = 100;
        int headersThatFit = ResponseSchemaCache.MAX_COLUMNS / columnsOfHeader;

        TableSchema first = cache.schemaOf(header("h0_", columnsOfHeader), types(columnsOfHeader));
        for (int i = 1; i < headersThatFit; i++) {
            cache.schemaOf(header("h" + i + "_", columnsOfHeader), types(columnsOfHeader));
        }
        Assert.assertEquals(cache.size(), headersThatFit);
        Assert.assertSame(cache.schemaOf(header("h0_", columnsOfHeader), types(columnsOfHeader)), first);

        // This header does not fit: the cache drops the old headers and keeps the new one
        TableSchema last = cache.schemaOf(header("last_", columnsOfHeader), types(columnsOfHeader));
        Assert.assertEquals(cache.size(), 1);
        Assert.assertSame(cache.schemaOf(header("last_", columnsOfHeader), types(columnsOfHeader)), last);

        TableSchema firstAgain = cache.schemaOf(header("h0_", columnsOfHeader), types(columnsOfHeader));
        Assert.assertNotSame(firstAgain, first);
        Assert.assertEquals(firstAgain.getColumns().size(), columnsOfHeader);
        Assert.assertEquals(firstAgain.nameToColumnIndex("h0_99"), 100);
        Assert.assertEquals(cache.size(), 2);
    }

    @Test
    public void testHeaderAboveTheLimitIsNotKept() {
        ResponseSchemaCache cache = new ResponseSchemaCache();
        TableSchema small = cache.schemaOf(new String[]{"a"}, new String[]{"Int32"});
        int columns = ResponseSchemaCache.MAX_COLUMNS + 1;

        TableSchema first = cache.schemaOf(header("c", columns), types(columns));
        TableSchema second = cache.schemaOf(header("c", columns), types(columns));

        Assert.assertNotSame(second, first);
        Assert.assertEquals(first.getColumns().size(), columns);
        Assert.assertEquals(second.nameToColumnIndex("c" + (columns - 1)), columns);
        // The header that was there stays
        Assert.assertEquals(cache.size(), 1);
        Assert.assertSame(cache.schemaOf(new String[]{"a"}, new String[]{"Int32"}), small);

        // A header of exactly the limit is kept, alone
        TableSchema exact = cache.schemaOf(header("e", ResponseSchemaCache.MAX_COLUMNS),
                types(ResponseSchemaCache.MAX_COLUMNS));
        Assert.assertEquals(cache.size(), 1);
        Assert.assertSame(cache.schemaOf(header("e", ResponseSchemaCache.MAX_COLUMNS),
                types(ResponseSchemaCache.MAX_COLUMNS)), exact);
    }

    @Test
    public void testThreadsGetTheSameSchema() throws Exception {
        final ResponseSchemaCache cache = new ResponseSchemaCache();
        final int threads = 8;
        ExecutorService executor = Executors.newFixedThreadPool(threads);
        try {
            for (int round = 0; round < 50; round++) {
                final String prefix = "r" + round + "_";
                final CyclicBarrier start = new CyclicBarrier(threads);
                List<Future<TableSchema>> results = new ArrayList<>();
                for (int t = 0; t < threads; t++) {
                    results.add(executor.submit(new Callable<TableSchema>() {
                        @Override
                        public TableSchema call() throws Exception {
                            start.await();
                            return cache.schemaOf(header(prefix, 20), types(20));
                        }
                    }));
                }
                TableSchema expected = results.get(0).get();
                for (Future<TableSchema> result : results) {
                    Assert.assertSame(result.get(), expected, "round " + round);
                }
                Assert.assertEquals(expected.nameToColumnIndex(prefix + "19"), 20);
            }
        } finally {
            executor.shutdownNow();
        }
    }

    private static String[] header(String prefix, int columns) {
        String[] names = new String[columns];
        for (int i = 0; i < columns; i++) {
            names[i] = prefix + i;
        }
        return names;
    }

    private static String[] types(int columns) {
        String[] types = new String[columns];
        for (int i = 0; i < columns; i++) {
            types[i] = (i % 2 == 0) ? "Int32" : "String";
        }
        return types;
    }
}
