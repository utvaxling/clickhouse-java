package com.clickhouse.client.api.internal;

import com.clickhouse.data.ClickHouseCityHash;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import java.util.Random;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;

@Test(groups = {"unit"})
public class CityHash128Test {

    @DataProvider(name = "inputs")
    public static Object[][] inputs() {
        // every length up to 600 covers all branches (below 8, 16 and 144 bytes) and all tail sizes;
        // the long inputs are the size of compressed blocks
        Object[][] inputs = new Object[601 + 3][];
        for (int len = 0; len <= 600; len++) {
            inputs[len] = new Object[] {len, len % 7};
        }
        inputs[601] = new Object[] {4096, 0};
        inputs[602] = new Object[] {65_536 + 25, 16};
        inputs[603] = new Object[] {1_048_576 + 13, 3};
        return inputs;
    }

    @Test(dataProvider = "inputs")
    public void testSameResultAsClickHouseCityHash(int len, int pos) {
        byte[] data = new byte[pos + len + 5];
        new Random(len * 31L + pos).nextBytes(data);
        long[] expected = ClickHouseCityHash.cityHash128(data, pos, len);

        byte[] written = new byte[20];
        CityHash128.write(data, pos, len, written, 2);
        assertEquals(CompressedBlockInputStream.getInt64(written, 2), expected[0]);
        assertEquals(CompressedBlockInputStream.getInt64(written, 10), expected[1]);
        assertEquals(written[0] | written[1] | written[18] | written[19], 0);

        assertTrue(CityHash128.matches(data, pos, len, written, 2));
        for (int i = 2; i < 18; i++) {
            written[i] ^= 1;
            assertFalse(CityHash128.matches(data, pos, len, written, 2), "checksum byte " + (i - 2));
            written[i] ^= 1;
        }
        if (len > 0) {
            data[pos + len / 2] ^= 1;
            assertFalse(CityHash128.matches(data, pos, len, written, 2));
        }
    }
}
