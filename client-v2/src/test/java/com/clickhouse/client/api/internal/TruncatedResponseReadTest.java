package com.clickhouse.client.api.internal;

import com.clickhouse.client.api.data_formats.RowBinaryWithNamesAndTypesFormatReader;
import com.clickhouse.client.api.data_formats.internal.BinaryStreamReader;
import com.clickhouse.client.api.query.QuerySettings;
import com.clickhouse.data.format.BinaryStreamUtils;
import net.jpountz.lz4.LZ4Factory;
import org.testng.Assert;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.function.IntPredicate;

/**
 * Reads a response body that ends too early, at each of its byte positions, through the binary reader.
 * The body ends with a clean end of the stream ({@code read} returns -1): this is what the reader gets when the
 * HTTP layer did not see the cut, for example behind a hop that frames a cut body again or that reads the server
 * over HTTP/1.0. A reader must then report every cut that it can see from the bytes.
 *
 * <p>Two kinds of cut cannot be seen from the bytes, because the format has no end mark: a cut between two rows
 * of an uncompressed body, and a cut between two compressed blocks. Only the transport can report these.
 */
public class TruncatedResponseReadTest {

    private static final int ROWS = 50;
    private static final int ROWS_IN_BLOCK = 10;
    private static final LZ4Factory LZ4 = LZ4Factory.fastestInstance();

    /** Uncompressed body: header, then rows of (Int64 id, String name). */
    private byte[] plain;
    /** Offset of the first byte of each row; the last element is the length of the body. */
    private int[] rowStart;
    /** Offset of the first byte after the first column of each row. */
    private int[] firstColumnEnd;

    /** The same body in compressed blocks: the header alone, then {@value #ROWS_IN_BLOCK} rows in each block. */
    private byte[] compressed;
    /** Offset of the first byte of each compressed block; the last element is the length of the compressed body. */
    private int[] blockStart;

    @BeforeClass
    public void createBodies() throws IOException {
        ByteArrayOutputStream body = new ByteArrayOutputStream();
        ByteArrayOutputStream wire = new ByteArrayOutputStream();
        CompressedBlockOutputStream blocks =
                new CompressedBlockOutputStream.LZ4OutputStream(wire, LZ4.fastCompressor(), 64 * 1024);
        List<Integer> blockStarts = new ArrayList<>();
        rowStart = new int[ROWS + 1];
        firstColumnEnd = new int[ROWS];

        ByteArrayOutputStream part = new ByteArrayOutputStream();
        BinaryStreamUtils.writeVarInt(part, 2);
        BinaryStreamUtils.writeString(part, "id");
        BinaryStreamUtils.writeString(part, "name");
        BinaryStreamUtils.writeString(part, "Int64");
        BinaryStreamUtils.writeString(part, "String");
        blockStarts.add(wire.size());
        writePart(part, body, blocks);

        for (int row = 0; row < ROWS; row++) {
            rowStart[row] = body.size() + part.size();
            BinaryStreamUtils.writeInt64(part, row);
            firstColumnEnd[row] = body.size() + part.size();
            BinaryStreamUtils.writeString(part, "name_" + row);
            if ((row + 1) % ROWS_IN_BLOCK == 0) {
                blockStarts.add(wire.size());
                writePart(part, body, blocks);
            }
        }
        rowStart[ROWS] = body.size();
        blockStarts.add(wire.size());

        plain = body.toByteArray();
        compressed = wire.toByteArray();
        blockStart = blockStarts.stream().mapToInt(Integer::intValue).toArray();
    }

    private static void writePart(ByteArrayOutputStream part, ByteArrayOutputStream body,
                                  CompressedBlockOutputStream blocks) throws IOException {
        part.writeTo(body);
        part.writeTo(blocks);
        blocks.flush(); // ends the compressed block
        part.reset();
    }

    @DataProvider(name = "readModes")
    public static Object[][] readModes() {
        return new Object[][] {{"hasNext"}, {"next"}};
    }

    @Test
    public void completeBodiesAreRead() throws Exception {
        for (Object[] mode : readModes()) {
            Assert.assertEquals(readRows(new ByteArrayInputStream(plain), (String) mode[0]), ROWS);
            Assert.assertEquals(readRows(compressedStream(compressed.length), (String) mode[0]), ROWS);
        }
    }

    // ---- uncompressed body ----

    @Test(dataProvider = "readModes")
    public void cutInsideHeaderFails(String mode) {
        assertEveryCutFails(mode, false, cut -> cut > 0 && cut < rowStart[0]);
    }

    @Test(dataProvider = "readModes")
    public void cutInsideLaterColumnFails(String mode) {
        // from the end of the first column of a row to the last byte of the row
        assertEveryCutFails(mode, false, cut -> cut > rowStart[0] && cut >= firstColumnEnd[rowAt(cut)]);
    }

    /**
     * A row that has a part of its first column is not complete.
     * Disabled: the reader takes the end of the stream in the first column for the end of the result.
     */
    @Test(dataProvider = "readModes", enabled = false,
            description = "https://github.com/ClickHouse/clickhouse-java/issues/3519")
    public void cutInsideFirstColumnFails(String mode) {
        assertEveryCutFails(mode, false,
                cut -> cut > rowStart[rowAt(cut)] && cut < firstColumnEnd[rowAt(cut)]);
    }

    /** The limit of the format: the rows before the cut are returned, complete and unchanged, with no error. */
    @Test(dataProvider = "readModes")
    public void cutBetweenRowsReturnsTheRowsBeforeIt(String mode) throws Exception {
        for (int row = 0; row <= ROWS; row++) {
            Assert.assertEquals(readRows(new ByteArrayInputStream(Arrays.copyOf(plain, rowStart[row])), mode), row,
                    "cut before row " + row);
        }
    }

    // ---- compressed blocks ----

    @Test(dataProvider = "readModes")
    public void cutInsideBlockHeaderFails(String mode) {
        assertEveryCutFails(mode, true,
                cut -> offsetInBlock(cut) > 0 && offsetInBlock(cut) < CompressedBlockInputStream.HEADER_LENGTH);
    }

    @Test(dataProvider = "readModes")
    public void cutInsideBlockDataFails(String mode) {
        assertEveryCutFails(mode, true, cut -> offsetInBlock(cut) > CompressedBlockInputStream.HEADER_LENGTH);
    }

    /**
     * A block that has its header and no data is not complete.
     * Disabled: the stream throws {@code EOFException} here, and the reader takes it for the end of the result when
     * the block starts at a row boundary. The server ends a block at the end of each block of rows, so this is the
     * usual place of a block header.
     */
    @Test(dataProvider = "readModes", enabled = false,
            description = "https://github.com/ClickHouse/clickhouse-java/issues/3448")
    public void cutRightAfterBlockHeaderFails(String mode) {
        assertEveryCutFails(mode, true, cut -> offsetInBlock(cut) == CompressedBlockInputStream.HEADER_LENGTH);
    }

    /** The limit of the block stream: it has no end mark, so the blocks before the cut are returned with no error. */
    @Test(dataProvider = "readModes")
    public void cutBetweenBlocksReturnsTheRowsBeforeIt(String mode) throws Exception {
        for (int block = 1; block < blockStart.length; block++) {
            Assert.assertEquals(readRows(compressedStream(blockStart[block]), mode), (block - 1) * ROWS_IN_BLOCK,
                    "cut before block " + block);
        }
    }

    // ---- helpers ----

    /** Row whose bytes hold the position {@code cut} (a cut at the first byte of a row belongs to that row). */
    private int rowAt(int cut) {
        int row = 0;
        while (row < ROWS - 1 && cut >= rowStart[row + 1]) {
            row++;
        }
        return row;
    }

    /** Number of bytes of its block that a body cut at {@code cut} still has: 0 when the cut is between blocks. */
    private int offsetInBlock(int cut) {
        int block = 0;
        while (block < blockStart.length - 2 && cut >= blockStart[block + 1]) {
            block++;
        }
        return cut - blockStart[block];
    }

    private InputStream compressedStream(int length) {
        return new CompressedBlockInputStream(new ByteArrayInputStream(Arrays.copyOf(compressed, length)),
                LZ4.fastDecompressor(), 64 * 1024);
    }

    private void assertEveryCutFails(String mode, boolean compressedBody, IntPredicate cuts) {
        int length = compressedBody ? compressed.length : plain.length;
        List<String> notReported = new ArrayList<>();
        int checked = 0;
        for (int cut = 1; cut < length; cut++) {
            if (!cuts.test(cut)) {
                continue;
            }
            checked++;
            try {
                InputStream in = compressedBody ? compressedStream(cut)
                        : new ByteArrayInputStream(Arrays.copyOf(plain, cut));
                int rows = readRows(in, mode);
                notReported.add(cut + " (" + rows + " rows)");
            } catch (Exception e) {
                // expected: the body is not complete
            }
        }
        Assert.assertTrue(checked > 0, "no cut position selected");
        Assert.assertTrue(notReported.isEmpty(), "A body of " + length + " bytes that ends at these positions"
                + " was read with no error: " + notReported);
    }

    /** Reads all rows, checks their values and returns their number. */
    private static int readRows(InputStream in, String mode) throws Exception {
        QuerySettings settings = new QuerySettings().setUseTimeZone("UTC");
        int rows = 0;
        try (RowBinaryWithNamesAndTypesFormatReader reader = new RowBinaryWithNamesAndTypesFormatReader(in, settings,
                new BinaryStreamReader.DefaultByteBufferAllocator())) {
            while ("hasNext".equals(mode) ? reader.hasNext() && reader.next() != null : reader.next() != null) {
                Assert.assertEquals(reader.getLong("id"), rows);
                Assert.assertEquals(reader.getString("name"), "name_" + rows);
                rows++;
            }
        }
        return rows;
    }
}
