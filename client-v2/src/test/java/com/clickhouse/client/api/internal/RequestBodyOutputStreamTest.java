package com.clickhouse.client.api.internal;

import org.testng.Assert;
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

    private static byte[] filled(int length, byte value) {
        byte[] bytes = new byte[length];
        java.util.Arrays.fill(bytes, value);
        return bytes;
    }
}
