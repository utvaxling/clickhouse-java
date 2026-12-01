/*
 * Copyright 2023 ClickHouse, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

/*
 * Copyright (C) 2012 tamtam180
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.clickhouse.client.api.internal;

/**
 * CityHash128 as ClickHouse uses it for the checksum of a compressed block.
 * <p>
 * This is the algorithm of {@code com.clickhouse.data.ClickHouseCityHash} and gives the same result. That
 * class returns each pair of 64-bit values as a new {@code long[]}, which is one array for each 32 bytes of
 * input. This class keeps all values in local variables and makes no object.
 */
final class CityHash128 {

    private static final long K0 = 0xc3a5c85c97cb3127L;
    private static final long K1 = 0xb492b66fbe98f273L;
    private static final long K2 = 0x9ae16a3b2f90404fL;
    private static final long K3 = 0xc949d7c7509e6557L;
    private static final long K_MUL = 0x9ddfea08eb382d69L;

    private static final byte[] NO_BYTES = new byte[0];

    private CityHash128() {
    }

    /**
     * Writes the checksum of {@code len} bytes of {@code s} from {@code pos} into 16 bytes of {@code target}
     * from {@code targetPos}: the two 64-bit halves, each little-endian.
     */
    static void write(byte[] s, int pos, int len, byte[] target, int targetPos) {
        hash(s, pos, len, target, targetPos, true);
    }

    /**
     * Tells if the checksum of {@code len} bytes of {@code s} from {@code pos} is equal to the 16 bytes of
     * {@code expected} from {@code expectedPos}.
     */
    static boolean matches(byte[] s, int pos, int len, byte[] expected, int expectedPos) {
        return hash(s, pos, len, expected, expectedPos, false);
    }

    private static boolean hash(byte[] s, int pos, int len, byte[] target, int targetPos, boolean write) {
        long seed0;
        long seed1;
        if (len >= 16) {
            seed0 = fetch64(s, pos) ^ K3;
            seed1 = fetch64(s, pos + 8);
            pos += 16;
            len -= 16;
        } else if (len >= 8) {
            seed0 = fetch64(s, pos) ^ (len * K0);
            seed1 = fetch64(s, pos + len - 8) ^ K1;
            s = NO_BYTES;
            pos = 0;
            len = 0;
        } else {
            seed0 = K0;
            seed1 = K1;
        }

        long low;
        long high;
        if (len < 128) {
            long a = seed0;
            long b = seed1;
            long c;
            long d;
            int l = len - 16;
            if (l <= 0) {
                a = shiftMix(a * K1) * K1;
                c = b * K1 + hashLen0to16(s, pos, len);
                d = shiftMix(a + (len >= 8 ? fetch64(s, pos) : c));
            } else {
                c = hashLen16(fetch64(s, pos + len - 8) + K1, a);
                d = hashLen16(b + len, c + fetch64(s, pos + len - 16));
                a += d;
                int p = pos;
                do {
                    a ^= shiftMix(fetch64(s, p) * K1) * K1;
                    a *= K1;
                    b ^= a;
                    c ^= shiftMix(fetch64(s, p + 8) * K1) * K1;
                    c *= K1;
                    d ^= c;
                    p += 16;
                    l -= 16;
                } while (l > 0);
            }
            a = hashLen16(a, c);
            b = hashLen16(d, b);
            low = a ^ b;
            high = hashLen16(b, a);
        } else {
            long x = seed0;
            long y = seed1;
            long z = K1 * len;
            long v0 = Long.rotateRight(y ^ K1, 49) * K1 + fetch64(s, pos);
            long v1 = Long.rotateRight(v0, 42) * K1 + fetch64(s, pos + 8);
            long w0 = Long.rotateRight(y + z, 35) * K1 + x;
            long w1 = Long.rotateRight(x + fetch64(s, pos + 88), 53) * K1;

            // Each round takes 64 bytes, and the loop takes two rounds at a time, as the original code does.
            // (v0, v1) and (w0, w1) are the pairs that the original code keeps in arrays.
            do {
                for (int round = 0; round < 2; round++) {
                    x = Long.rotateRight(x + y + v0 + fetch64(s, pos + 16), 37) * K1;
                    y = Long.rotateRight(y + v1 + fetch64(s, pos + 48), 42) * K1;
                    x ^= w1;
                    y ^= v0;
                    z = Long.rotateRight(z ^ w0, 33);
                    long a = v1 * K1 + fetch64(s, pos);
                    long b = Long.rotateRight(x + w0 + a + fetch64(s, pos + 24), 21);
                    long c = a;
                    a += fetch64(s, pos + 8);
                    a += fetch64(s, pos + 16);
                    b += Long.rotateRight(a, 44);
                    v0 = a + fetch64(s, pos + 24);
                    v1 = b + c;
                    a = z + w1 + fetch64(s, pos + 32);
                    b = Long.rotateRight(y + a + fetch64(s, pos + 56), 21);
                    c = a;
                    a += fetch64(s, pos + 40);
                    a += fetch64(s, pos + 48);
                    b += Long.rotateRight(a, 44);
                    w0 = a + fetch64(s, pos + 56);
                    w1 = b + c;
                    long swap = z;
                    z = x;
                    x = swap;
                    pos += 64;
                }
                len -= 128;
            } while (len >= 128);

            y += Long.rotateRight(w0, 37) * K0 + z;
            x += Long.rotateRight(v0 + z, 49) * K0;
            // If 0 < len < 128, hash up to 4 chunks of 32 bytes each from the end of s.
            for (int tailDone = 0; tailDone < len; ) {
                tailDone += 32;
                y = Long.rotateRight(y - x, 42) * K0 + v1;
                w0 += fetch64(s, pos + len - tailDone + 16);
                x = Long.rotateRight(x, 49) * K0 + w0;
                w0 += v0;
                int q = pos + len - tailDone;
                long a = v0 + fetch64(s, q);
                long b = Long.rotateRight(v1 + a + fetch64(s, q + 24), 21);
                long c = a;
                a += fetch64(s, q + 8);
                a += fetch64(s, q + 16);
                b += Long.rotateRight(a, 44);
                v0 = a + fetch64(s, q + 24);
                v1 = b + c;
            }
            x = hashLen16(x, v0);
            y = hashLen16(y, w0);
            low = hashLen16(x + v1, w1) + y;
            high = hashLen16(x + w1, y + v1);
        }

        if (write) {
            CompressedBlockOutputStream.setInt64(target, targetPos, low);
            CompressedBlockOutputStream.setInt64(target, targetPos + 8, high);
            return true;
        }
        return CompressedBlockInputStream.getInt64(target, targetPos) == low
                && CompressedBlockInputStream.getInt64(target, targetPos + 8) == high;
    }

    private static long fetch64(byte[] b, int i) {
        return ((long) b[i + 7] << 56) + ((long) (b[i + 6] & 255) << 48) + ((long) (b[i + 5] & 255) << 40)
                + ((long) (b[i + 4] & 255) << 32) + ((long) (b[i + 3] & 255) << 24) + ((b[i + 2] & 255) << 16)
                + ((b[i + 1] & 255) << 8) + (b[i] & 255);
    }

    private static long fetch32(byte[] b, int i) {
        return 0xffffffffL & (((b[i + 3] & 255) << 24) + ((b[i + 2] & 255) << 16) + ((b[i + 1] & 255) << 8)
                + (b[i] & 255));
    }

    private static long shiftMix(long val) {
        return val ^ (val >>> 47);
    }

    private static long hashLen16(long u, long v) {
        long a = (u ^ v) * K_MUL;
        a ^= (a >>> 47);
        long b = (v ^ a) * K_MUL;
        b ^= (b >>> 47);
        b *= K_MUL;
        return b;
    }

    private static long hashLen0to16(byte[] s, int pos, int len) {
        if (len > 8) {
            long a = fetch64(s, pos);
            long b = fetch64(s, pos + len - 8);
            return hashLen16(a, Long.rotateRight(b + len, len)) ^ b;
        }
        if (len >= 4) {
            long a = fetch32(s, pos);
            return hashLen16((a << 3) + len, fetch32(s, pos + len - 4));
        }
        if (len > 0) {
            int y = (s[pos] & 0xFF) + ((s[pos + (len >>> 1)] & 0xFF) << 8);
            int z = len + ((s[pos + len - 1] & 0xFF) << 2);
            return shiftMix(y * K2 ^ z * K3) * K2;
        }
        return K2;
    }
}
