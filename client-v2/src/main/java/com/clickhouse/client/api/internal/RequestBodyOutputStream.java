package com.clickhouse.client.api.internal;

import java.io.IOException;
import java.io.OutputStream;

/**
 * Collects the bytes of a request body and gives them to the stream of the HTTP client in large pieces.
 *
 * <p>The code that writes the rows of an insert writes each value by itself: the 8 bytes of a number, or the
 * length and the bytes of a string. Without this stream each of these writes goes into the chunked stream of the
 * HTTP client.</p>
 *
 * <p>The buffer belongs to one request body. It is made when the body is written and it is not used for another
 * request. Only the bytes that were written into it go to the stream of the HTTP client. The buffer starts
 * small and gets its full size when it is full for the first time, so that a small request does not pay for a
 * large buffer.</p>
 *
 * <p>The class is not safe for use by several threads. {@link java.io.BufferedOutputStream} is not used here
 * because it takes a lock for each write.</p>
 */
public final class RequestBodyOutputStream extends OutputStream {

    /**
     * Size of the buffer after it was full for the first time.
     */
    public static final int BUFFER_SIZE = 64 * 1024;

    static final int INITIAL_BUFFER_SIZE = 8 * 1024;

    private final OutputStream out;

    private final int fullSize;

    private byte[] buffer;

    private int position;

    private boolean closed;

    public RequestBodyOutputStream(OutputStream out) {
        this(out, INITIAL_BUFFER_SIZE, BUFFER_SIZE);
    }

    RequestBodyOutputStream(OutputStream out, int initialSize, int fullSize) {
        if (out == null) {
            throw new NullPointerException("out is null");
        }
        if (initialSize <= 0 || fullSize < initialSize) {
            throw new IllegalArgumentException("Wrong buffer sizes: " + initialSize + ", " + fullSize);
        }
        this.out = out;
        this.fullSize = fullSize;
        this.buffer = new byte[initialSize];
    }

    @Override
    public void write(int b) throws IOException {
        if (closed) {
            throw new IOException("Stream is closed");
        }
        if (position == buffer.length) {
            writeBuffer();
            grow();
        }
        buffer[position++] = (byte) b;
    }

    @Override
    public void write(byte[] b, int off, int len) throws IOException {
        if (b == null) {
            throw new NullPointerException("b is null");
        } else if (off < 0 || len < 0 || len > b.length - off) {
            throw new IndexOutOfBoundsException("off = " + off + ", len = " + len + ", b.length = " + b.length);
        }
        if (closed) {
            throw new IOException("Stream is closed");
        }
        if (len >= fullSize) {
            // As large as the buffer: no reason to copy it.
            writeBuffer();
            out.write(b, off, len);
            return;
        }
        if (len > buffer.length - position) {
            writeBuffer();
            grow();
        }
        System.arraycopy(b, off, buffer, position, len);
        position += len;
    }

    /**
     * Gives the collected bytes to the stream of the HTTP client and flushes that stream.
     * Does nothing after {@link #close()}.
     */
    @Override
    public void flush() throws IOException {
        if (closed) {
            return;
        }
        writeBuffer();
        out.flush();
    }

    /**
     * Gives the collected bytes to the stream of the HTTP client and closes that stream.
     */
    @Override
    public void close() throws IOException {
        if (closed) {
            return;
        }
        closed = true;
        try {
            writeBuffer();
        } finally {
            out.close();
        }
    }

    private void writeBuffer() throws IOException {
        if (position > 0) {
            // The position goes back first: after a failed write the bytes must not be written again.
            final int length = position;
            position = 0;
            out.write(buffer, 0, length);
        }
    }

    private void grow() {
        if (buffer.length < fullSize) {
            buffer = new byte[fullSize];
        }
    }
}
