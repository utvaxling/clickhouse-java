package com.clickhouse.client.api.internal;

import com.clickhouse.data.format.BinaryStreamUtils;
import org.testng.Assert;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;

@Test(groups = {"unit"})
public class RequestBodyOutputStreamTest {

    /**
     * Keeps each write that it gets, and counts the calls of flush and close.
     */
    private static final class Target extends OutputStream {
        final List<byte[]> writes = new ArrayList<>();
        final ByteArrayOutputStream all = new ByteArrayOutputStream();
        int flushes;
        int closes;
        boolean failNextWrite;

        @Override
        public void write(int b) {
            write(new byte[]{(byte) b}, 0, 1);
        }

        @Override
        public void write(byte[] b, int off, int len) {
            if (failNextWrite) {
                failNextWrite = false;
                throw new IllegalStateException("write failed");
            }
            byte[] copy = new byte[len];
            System.arraycopy(b, off, copy, 0, len);
            writes.add(copy);
            all.write(b, off, len);
        }

        @Override
        public void flush() {
            flushes++;
        }

        @Override
        public void close() {
            closes++;
        }
    }

    @Test
    public void testBytesStayInTheBufferUntilFlush() throws IOException {
        Target target = new Target();
        RequestBodyOutputStream stream = new RequestBodyOutputStream(target, 16, 64);

        stream.write(1);
        stream.write(new byte[]{2, 3, 4});
        stream.write(new byte[]{9, 5, 6, 9}, 1, 2);
        Assert.assertEquals(target.writes.size(), 0);
        Assert.assertEquals(target.flushes, 0);

        stream.flush();
        Assert.assertEquals(target.writes.size(), 1);
        Assert.assertEquals(target.all.toByteArray(), new byte[]{1, 2, 3, 4, 5, 6});
        Assert.assertEquals(target.flushes, 1);

        // A flush with nothing in the buffer writes nothing
        stream.flush();
        Assert.assertEquals(target.writes.size(), 1);
        Assert.assertEquals(target.flushes, 2);
    }

    @Test
    public void testBufferGetsItsFullSizeWhenItIsFull() throws IOException {
        Target target = new Target();
        RequestBodyOutputStream stream = new RequestBodyOutputStream(target, 16, 64);
        byte[] expected = new byte[16 + 64 + 64 + 5];
        for (int i = 0; i < expected.length; i++) {
            expected[i] = (byte) i;
            stream.write(expected[i]);
        }
        stream.close();

        Assert.assertEquals(target.all.toByteArray(), expected);
        Assert.assertEquals(target.writes.size(), 4);
        Assert.assertEquals(target.writes.get(0).length, 16);
        Assert.assertEquals(target.writes.get(1).length, 64);
        Assert.assertEquals(target.writes.get(2).length, 64);
        Assert.assertEquals(target.writes.get(3).length, 5);
    }

    @Test
    public void testArrayThatDoesNotFitIsWrittenAfterTheBuffer() throws IOException {
        Target target = new Target();
        RequestBodyOutputStream stream = new RequestBodyOutputStream(target, 16, 64);

        stream.write(new byte[10]);
        // 10 more bytes do not fit into 16: the first 10 go out, the buffer gets its full size
        stream.write(filled(10, (byte) 1));
        Assert.assertEquals(target.writes.size(), 1);
        Assert.assertEquals(target.writes.get(0).length, 10);

        // An array as large as the full buffer is not copied: it goes out after the bytes before it
        byte[] large = filled(64, (byte) 2);
        stream.write(large);
        Assert.assertEquals(target.writes.size(), 3);
        Assert.assertEquals(target.writes.get(1), filled(10, (byte) 1));
        Assert.assertEquals(target.writes.get(2), large);

        byte[] larger = filled(200, (byte) 3);
        stream.write(larger, 50, 100);
        Assert.assertEquals(target.writes.size(), 4);
        Assert.assertEquals(target.writes.get(3), filled(100, (byte) 3));

        stream.write(7);
        stream.close();
        Assert.assertEquals(target.writes.size(), 5);
        Assert.assertEquals(target.writes.get(4), new byte[]{7});
        Assert.assertEquals(target.all.size(), 10 + 10 + 64 + 100 + 1);
    }

    @Test
    public void testAllBytesArriveInOrder() throws IOException {
        Random random = new Random(20261203);
        for (int round = 0; round < 50; round++) {
            Target target = new Target();
            RequestBodyOutputStream stream = round % 2 == 0
                    ? new RequestBodyOutputStream(target)
                    : new RequestBodyOutputStream(target, 1 + random.nextInt(64), 64 + random.nextInt(512));
            ByteArrayOutputStream expected = new ByteArrayOutputStream();
            int total = 0;
            while (total < 300_000) {
                int kind = random.nextInt(10);
                if (kind == 0) {
                    int b = random.nextInt(256);
                    stream.write(b);
                    expected.write(b);
                    total++;
                } else if (kind == 1) {
                    stream.flush();
                } else {
                    // Mostly small arrays, as a row writer makes them, and some large ones
                    byte[] bytes = new byte[kind == 2 ? random.nextInt(200_000) : random.nextInt(24)];
                    random.nextBytes(bytes);
                    int off = bytes.length == 0 ? 0 : random.nextInt(bytes.length);
                    int len = bytes.length == 0 ? 0 : random.nextInt(bytes.length - off + 1);
                    stream.write(bytes, off, len);
                    expected.write(bytes, off, len);
                    total += len;
                }
            }
            stream.close();
            Assert.assertEquals(target.all.toByteArray(), expected.toByteArray(), "round " + round);
            Assert.assertEquals(target.closes, 1);
        }
    }

    @Test
    public void testSmallWritesBecomeFewLargeWrites() throws IOException {
        Target target = new Target();
        RequestBodyOutputStream stream = new RequestBodyOutputStream(target);
        byte[] value = new byte[8];
        int values = 100_000;
        for (int i = 0; i < values; i++) {
            stream.write(value, 0, value.length);
        }
        stream.close();

        Assert.assertEquals(target.all.size(), values * value.length);
        // 8 KiB first, then 64 KiB pieces
        Assert.assertEquals(target.writes.get(0).length, RequestBodyOutputStream.INITIAL_BUFFER_SIZE);
        Assert.assertEquals(target.writes.get(1).length, RequestBodyOutputStream.BUFFER_SIZE);
        Assert.assertTrue(target.writes.size() <= 2 + values * value.length / RequestBodyOutputStream.BUFFER_SIZE,
                "writes: " + target.writes.size());
    }

    @Test
    public void testCloseWritesTheBufferAndClosesTheTarget() throws IOException {
        Target target = new Target();
        RequestBodyOutputStream stream = new RequestBodyOutputStream(target, 16, 64);
        stream.write(new byte[]{1, 2, 3});

        stream.close();
        Assert.assertEquals(target.all.toByteArray(), new byte[]{1, 2, 3});
        Assert.assertEquals(target.closes, 1);
        Assert.assertEquals(target.flushes, 0);

        // The second close and a flush after the close do nothing
        stream.close();
        stream.flush();
        Assert.assertEquals(target.closes, 1);
        Assert.assertEquals(target.flushes, 0);
        Assert.assertEquals(target.writes.size(), 1);

        Assert.assertThrows(IOException.class, () -> stream.write(1));
        Assert.assertThrows(IOException.class, () -> stream.write(new byte[2], 0, 2));
        Assert.assertEquals(target.writes.size(), 1);
    }

    @Test
    public void testBytesAreNotWrittenAgainAfterAFailedWrite() throws IOException {
        Target target = new Target();
        RequestBodyOutputStream stream = new RequestBodyOutputStream(target, 16, 64);
        stream.write(new byte[]{1, 2, 3});
        target.failNextWrite = true;

        Assert.assertThrows(IllegalStateException.class, stream::flush);
        // The target is closed, and the bytes of the failed write do not go out a second time
        stream.close();
        Assert.assertEquals(target.closes, 1);
        Assert.assertEquals(target.writes.size(), 0);
    }

    @Test
    public void testCloseClosesTheTargetWhenTheLastWriteFails() {
        Target target = new Target();
        RequestBodyOutputStream stream = new RequestBodyOutputStream(target, 16, 64);
        Assert.assertThrows(IllegalStateException.class, () -> {
            stream.write(new byte[]{1});
            target.failNextWrite = true;
            stream.close();
        });
        Assert.assertEquals(target.closes, 1);
    }

    @Test
    public void testWrongArguments() {
        Target target = new Target();
        RequestBodyOutputStream stream = new RequestBodyOutputStream(target, 16, 64);
        Assert.assertThrows(NullPointerException.class, () -> stream.write(null, 0, 1));
        Assert.assertThrows(IndexOutOfBoundsException.class, () -> stream.write(new byte[4], -1, 2));
        Assert.assertThrows(IndexOutOfBoundsException.class, () -> stream.write(new byte[4], 0, -1));
        Assert.assertThrows(IndexOutOfBoundsException.class, () -> stream.write(new byte[4], 3, 2));
        Assert.assertThrows(NullPointerException.class, () -> new RequestBodyOutputStream(null));
        Assert.assertThrows(IllegalArgumentException.class, () -> new RequestBodyOutputStream(target, 0, 64));
        Assert.assertThrows(IllegalArgumentException.class, () -> new RequestBodyOutputStream(target, 65, 64));
        Assert.assertEquals(target.writes.size(), 0);
    }

    @DataProvider(name = "strings")
    public static Object[][] strings() {
        String atLimit = repeat('a', RequestBodyOutputStream.MAX_DIRECT_STRING_LENGTH);
        return new Object[][]{
                {""}, {"a"}, {"hello"}, {"\u0000"}, {"a\u0000b"}, {"\u007f"},
                {atLimit}, {atLimit + "b"}, {atLimit.substring(1)},
                {repeat('x', 127)}, {repeat('x', 128)}, {repeat('x', 300)}, {repeat('x', 70_000)},
                // Not ASCII: at the start, in the middle, at the end
                {"\u00e9t\u00e9"}, {"caf\u00e9"}, {"na\u00efve text"}, {"\u0080"}, {"abc\u00ff"},
                // The low byte of these characters is an ASCII byte: they must not go the short way
                {"\u0100"}, {"ab\u0141cd"}, {"\u0400\u0401"},
                {"\u041f\u0440\u0438\u0432\u0435\u0442"}, {"\u65e5\u672c\u8a9e"},
                // A character outside the basic plane, and a surrogate without its pair
                {"a\ud83d\ude00b"}, {"a\ud83db"}, {"\udc00"},
        };
    }

    /**
     * The bytes of {@code writeString} are those of {@code BinaryStreamUtils.writeString}, for a stream with the
     * normal buffer and for one with a very small buffer.
     */
    @Test(dataProvider = "strings")
    public void testWriteStringGivesTheBytesOfTheSerializer(String value) throws IOException {
        ByteArrayOutputStream expected = new ByteArrayOutputStream();
        BinaryStreamUtils.writeString(expected, value);

        for (int[] sizes : new int[][]{{RequestBodyOutputStream.INITIAL_BUFFER_SIZE, RequestBodyOutputStream.BUFFER_SIZE},
                {16, 64}, {1, 8}}) {
            Target target = new Target();
            RequestBodyOutputStream stream = new RequestBodyOutputStream(target, sizes[0], sizes[1]);
            stream.writeString(value);
            stream.close();
            Assert.assertEquals(target.all.toByteArray(), expected.toByteArray(),
                    "buffer " + sizes[0] + "/" + sizes[1] + ", string of " + value.length() + " characters");
        }
    }

    @Test
    public void testWriteStringBetweenOtherWrites() throws IOException {
        Random random = new Random(20261203);
        String alphabet = "abcXYZ019 _-\u0000\u007f\u0080\u00e9\u00ff\u0100\u0141\u0416\u65e5\ud83d\ude00";
        for (int round = 0; round < 40; round++) {
            Target target = new Target();
            RequestBodyOutputStream stream = round % 2 == 0
                    ? new RequestBodyOutputStream(target)
                    : new RequestBodyOutputStream(target, 1 + random.nextInt(32), 32 + random.nextInt(200));
            ByteArrayOutputStream expected = new ByteArrayOutputStream();
            for (int i = 0; i < 20_000; i++) {
                int kind = random.nextInt(4);
                if (kind == 0) {
                    byte[] number = new byte[8];
                    random.nextBytes(number);
                    stream.write(number, 0, 8);
                    expected.write(number, 0, 8);
                } else {
                    // Mostly ASCII strings near the limit of the short way, some with other characters
                    int length = random.nextInt(2 * RequestBodyOutputStream.MAX_DIRECT_STRING_LENGTH);
                    StringBuilder text = new StringBuilder();
                    for (int c = 0; c < length; c++) {
                        text.append(kind == 1 ? alphabet.charAt(random.nextInt(alphabet.length()))
                                : (char) ('a' + random.nextInt(26)));
                    }
                    stream.writeString(text.toString());
                    BinaryStreamUtils.writeString(expected, text.toString());
                }
            }
            stream.close();
            Assert.assertEquals(target.all.toByteArray(), expected.toByteArray(), "round " + round);
        }
    }

    @Test
    public void testShortAsciiStringMakesNoWriteOfItsOwn() throws IOException {
        Target target = new Target();
        RequestBodyOutputStream stream = new RequestBodyOutputStream(target);
        for (int i = 0; i < 100; i++) {
            stream.writeString("value" + i);
        }
        Assert.assertEquals(target.writes.size(), 0);
        stream.close();
        Assert.assertEquals(target.writes.size(), 1);
    }

    @Test
    public void testWriteStringAfterClose() throws IOException {
        Target target = new Target();
        RequestBodyOutputStream stream = new RequestBodyOutputStream(target);
        stream.close();
        Assert.assertThrows(IOException.class, () -> stream.writeString("a"));
        Assert.assertThrows(IOException.class, () -> stream.writeString("caf\u00e9"));
        Assert.assertThrows(NullPointerException.class, () -> new RequestBodyOutputStream(new Target()).writeString(null));
        Assert.assertEquals(target.writes.size(), 0);
    }

    private static String repeat(char c, int count) {
        char[] chars = new char[count];
        java.util.Arrays.fill(chars, c);
        return new String(chars);
    }

    private static byte[] filled(int length, byte value) {
        byte[] bytes = new byte[length];
        java.util.Arrays.fill(bytes, value);
        return bytes;
    }
}
