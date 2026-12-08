package com.clickhouse.client;

import com.clickhouse.client.api.Client;
import com.clickhouse.client.api.data_formats.ClickHouseBinaryFormatReader;
import com.clickhouse.client.api.enums.Protocol;
import com.clickhouse.client.api.query.QueryResponse;
import com.github.tomakehurst.wiremock.WireMockServer;
import com.github.tomakehurst.wiremock.client.WireMock;
import com.github.tomakehurst.wiremock.core.WireMockConfiguration;
import com.github.tomakehurst.wiremock.http.Fault;
import eu.rekawek.toxiproxy.Proxy;
import eu.rekawek.toxiproxy.ToxiproxyClient;
import eu.rekawek.toxiproxy.model.ToxicDirection;
import org.testcontainers.containers.ToxiproxyContainer;
import org.testng.Assert;
import org.testng.SkipException;
import org.testng.annotations.AfterClass;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import java.io.IOException;
import java.io.InputStream;
import java.net.SocketException;
import java.net.SocketTimeoutException;
import java.time.temporal.ChronoUnit;
import java.util.concurrent.TimeUnit;

/**
 * A response that does not arrive whole must end in an exception, and never as a shorter result.
 *
 * <p>Two causes are tested with a real server: a query that fails after the server sent the first rows, and a
 * connection that is closed or silent in the middle of the response (a TCP proxy between the client and the server
 * makes the fault). A reset connection is tested with a mock server.
 */
@Test(groups = {"integration"})
public class ResponseDisruptionTests extends BaseIntegrationTest {

    /** Listen port of the proxy inside its container. */
    private static final int PROXY_PORT = 8666;

    /** One UInt64 column: each group of 8 bytes is a row, so no end of the body falls inside a later column. */
    private static final String FAILING_QUERY =
            "SELECT number FROM numbers(4000000) WHERE NOT ignore(throwIf(number = 3000000, 'stop'))";
    private static final long FAILING_QUERY_ROWS = 4_000_000L;

    /** Large enough that the client is in the middle of it when the fault starts. */
    private static final String LONG_QUERY = "SELECT number FROM numbers(300000000)";
    private static final long LONG_QUERY_ROWS = 300_000_000L;

    private ToxiproxyContainer toxiproxy;
    private Proxy proxy;

    @BeforeClass(groups = {"integration"})
    public void startProxy() throws IOException {
        if (isCloud() || !ClickHouseServerForTest.hasClickHouseContainer()) {
            return; // the tests skip themselves
        }
        toxiproxy = new ToxiproxyContainer(ClickHouseServerForTest.getProxyImage())
                .withNetwork(ClickHouseServerForTest.getNetwork());
        toxiproxy.start();
        proxy = new ToxiproxyClient(toxiproxy.getHost(), toxiproxy.getControlPort()).createProxy("clickhouse",
                "0.0.0.0:" + PROXY_PORT, "clickhouse:" + ClickHouseContainerStarter.HTTP_PORT);
    }

    @AfterClass(groups = {"integration"}, alwaysRun = true)
    public void stopProxy() {
        if (toxiproxy != null) {
            toxiproxy.stop();
        }
    }

    @AfterMethod(groups = {"integration"}, alwaysRun = true)
    public void removeFaults() throws IOException {
        if (proxy != null) {
            for (eu.rekawek.toxiproxy.model.Toxic toxic : proxy.toxics().getAll()) {
                toxic.remove();
            }
        }
    }

    // ---- a query that fails after the first rows were sent ----

    @DataProvider(name = "blockCompression")
    public static Object[][] blockCompression() {
        return new Object[][] {
                // compressServerResponse
                {false},
                {true},
        };
    }

    @Test(groups = {"integration"}, dataProvider = "blockCompression")
    public void failedQueryIsReportedByReader(boolean compressServerResponse) throws Exception {
        assertFailedQueryIsReportedByReader(compressServerResponse, false);
    }

    @Test(groups = {"integration"}, dataProvider = "blockCompression")
    public void failedQueryIsReportedByResponseStream(boolean compressServerResponse) throws Exception {
        assertFailedQueryIsReportedByResponseStream(compressServerResponse, false);
    }

    /**
     * Disabled: with HTTP compression the decoder stops at the end of the compressed frame. The server ends the frame
     * properly after the error text, so nothing reads the end of the chunked body, where the missing last chunk is the
     * only sign of the failure. The read ends with rows that are the error text, and no exception.
     */
    @Test(groups = {"integration"}, enabled = false,
            description = "HTTP compression hides a query that fails after the first rows; not reported upstream yet")
    public void failedQueryIsReportedByReaderWithHttpCompression() throws Exception {
        assertFailedQueryIsReportedByReader(true, true);
    }

    /** Disabled for the same reason as {@link #failedQueryIsReportedByReaderWithHttpCompression()}. */
    @Test(groups = {"integration"}, enabled = false,
            description = "HTTP compression hides a query that fails after the first rows; not reported upstream yet")
    public void failedQueryIsReportedByResponseStreamWithHttpCompression() throws Exception {
        assertFailedQueryIsReportedByResponseStream(true, true);
    }

    private void assertFailedQueryIsReportedByReader(boolean compressServerResponse, boolean useHttpCompression)
            throws Exception {
        skipWithoutLocalServer();
        try (Client client = directClient().compressServerResponse(compressServerResponse)
                .useHttpCompression(useHttpCompression).build();
             QueryResponse response = client.query(FAILING_QUERY).get(60, TimeUnit.SECONDS);
             ClickHouseBinaryFormatReader reader = client.newBinaryFormatReader(response)) {
            long[] rows = new long[1];
            Assert.expectThrows(Exception.class, () -> {
                while (reader.next() != null) {
                    rows[0]++;
                }
            });
            Assert.assertTrue(rows[0] > 0 && rows[0] < FAILING_QUERY_ROWS,
                    "The query must fail after the first rows, but rows read: " + rows[0]);
        }
    }

    private void assertFailedQueryIsReportedByResponseStream(boolean compressServerResponse,
                                                             boolean useHttpCompression) throws Exception {
        skipWithoutLocalServer();
        try (Client client = directClient().compressServerResponse(compressServerResponse)
                .useHttpCompression(useHttpCompression).build();
             QueryResponse response = client.query(FAILING_QUERY).get(60, TimeUnit.SECONDS)) {
            InputStream in = response.getInputStream();
            long[] bytes = new long[1];
            Assert.expectThrows(IOException.class, () -> {
                byte[] buffer = new byte[8192];
                int n;
                while ((n = in.read(buffer)) != -1) {
                    bytes[0] += n;
                }
            });
            Assert.assertTrue(bytes[0] > 0, "The query must fail after the first rows");
        }
    }

    // ---- a connection that is cut, reset or silent in the middle of the response ----

    /** Without a fault the proxy passes the whole response: the tests below fail for their fault only. */
    @Test(groups = {"integration"})
    public void proxyPassesCompleteResponse() throws Exception {
        skipWithoutLocalServer();
        try (Client client = proxyClient().build();
             QueryResponse response = client.query("SELECT number FROM numbers(100000)").get(60, TimeUnit.SECONDS);
             ClickHouseBinaryFormatReader reader = client.newBinaryFormatReader(response)) {
            long rows = 0;
            while (reader.next() != null) {
                rows++;
            }
            Assert.assertEquals(rows, 100000L);
        }
    }

    @DataProvider(name = "cutPositions")
    public static Object[][] cutPositions() {
        return new Object[][] {
                // compressServerResponse, bytes of the HTTP response that pass before the connection is closed
                {false, 100L},        // inside the response headers
                {false, 5_000L},      // in the first bytes of the body
                {false, 3_000_000L},  // in the middle of the body
                {true, 100L},
                {true, 5_000L},
                {true, 3_000_000L},
        };
    }

    @Test(groups = {"integration"}, dataProvider = "cutPositions")
    public void closedConnectionIsReported(boolean compressServerResponse, long bytes) throws Exception {
        skipWithoutLocalServer();
        proxy.toxics().limitData("cut", ToxicDirection.DOWNSTREAM, bytes);
        try (Client client = proxyClient().compressServerResponse(compressServerResponse).build()) {
            long[] rows = new long[1];
            Assert.expectThrows(Exception.class, () -> readAllRows(client, rows));
            Assert.assertTrue(rows[0] < LONG_QUERY_ROWS, "rows read: " + rows[0]);
        }
    }

    /** The mock server answers the request with a TCP reset. */
    @Test(groups = {"integration"})
    public void resetConnectionIsReported() throws Exception {
        WireMockServer mockServer = new WireMockServer(WireMockConfiguration.options().dynamicPort());
        mockServer.start();
        try {
            mockServer.addStubMapping(WireMock.post(WireMock.anyUrl())
                    .willReturn(WireMock.aResponse().withFault(Fault.CONNECTION_RESET_BY_PEER)).build());
            try (Client client = newClient("localhost", mockServer.port()).build()) {
                long[] rows = new long[1];
                Throwable thrown = Assert.expectThrows(Exception.class, () -> readAllRows(client, rows));
                Assert.assertNotNull(findCause(thrown, SocketException.class),
                        "Unexpected failure: " + causeChain(thrown));
            }
        } finally {
            mockServer.stop();
        }
    }

    @Test(groups = {"integration"}, dataProvider = "blockCompression")
    public void silentConnectionIsReportedBySocketTimeout(boolean compressServerResponse) throws Exception {
        skipWithoutLocalServer();
        try (Client client = proxyClient().compressServerResponse(compressServerResponse)
                .setSocketTimeout(2, ChronoUnit.SECONDS).build()) {
            long[] rows = new long[1];
            // timeout 0: the proxy stops passing data and keeps the connection open
            Throwable thrown = Assert.expectThrows(Exception.class, () -> readAllRows(client, rows,
                    () -> proxy.toxics().timeout("silence", ToxicDirection.DOWNSTREAM, 0)));
            Assert.assertNotNull(findCause(thrown, SocketTimeoutException.class), "Unexpected failure: " + causeChain(thrown));
            Assert.assertTrue(rows[0] < LONG_QUERY_ROWS, "rows read: " + rows[0]);
        }
    }

    // ---- helpers ----

    private interface ConnectionFault {
        void start() throws IOException;
    }

    private static void readAllRows(Client client, long[] rows) throws Exception {
        readAllRows(client, rows, null);
    }

    /** Reads the long result to its end; starts the fault after the first rows. */
    private static void readAllRows(Client client, long[] rows, ConnectionFault fault) throws Exception {
        try (QueryResponse response = client.query(LONG_QUERY).get(60, TimeUnit.SECONDS);
             ClickHouseBinaryFormatReader reader = client.newBinaryFormatReader(response)) {
            while (reader.next() != null) {
                if (++rows[0] == 1000 && fault != null) {
                    fault.start();
                }
            }
        }
    }

    private void skipWithoutLocalServer() {
        if (isCloud() || !ClickHouseServerForTest.hasClickHouseContainer()) {
            throw new SkipException("Needs a local server container: a proxy can change how a response ends");
        }
    }

    private Client.Builder directClient() {
        ClickHouseNode server = getServer(ClickHouseProtocol.HTTP);
        return newClient(server.getHost(), server.getPort());
    }

    private Client.Builder proxyClient() {
        return newClient(toxiproxy.getHost(), toxiproxy.getMappedPort(PROXY_PORT));
    }

    private static Client.Builder newClient(String host, int port) {
        return new Client.Builder()
                .addEndpoint(Protocol.HTTP, host, port, false)
                .setUsername("default")
                .setPassword(ClickHouseServerForTest.getPassword())
                .setDefaultDatabase(ClickHouseServerForTest.getDatabase())
                .setMaxRetries(0);
    }

    private static String causeChain(Throwable throwable) {
        StringBuilder chain = new StringBuilder();
        for (Throwable current = throwable; current != null; current = current.getCause()) {
            chain.append(chain.length() == 0 ? "" : " <- ").append(current);
        }
        return chain.toString();
    }

    private static <T extends Throwable> T findCause(Throwable throwable, Class<T> clazz) {
        for (Throwable current = throwable; current != null; current = current.getCause()) {
            if (clazz.isInstance(current)) {
                return clazz.cast(current);
            }
        }
        return null;
    }
}
