package com.corecache.proxy;

import com.corecache.proxy.cache.HttpCache;
import com.corecache.proxy.server.ProxyServer;
import com.sun.net.httpserver.HttpServer;

import java.io.BufferedReader;
import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.InetSocketAddress;
import java.net.Proxy;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

public class ProxyServerIntegrationTest {

    private static int passedCount = 0;

    private static void verify(boolean condition, String message) {
        if (!condition) {
            throw new AssertionError("Integration test failed: " + message);
        }
    }

    private static void pass(String testName) {
        passedCount++;
        System.out.println("[PASS] " + testName);
    }

    public static void main(String[] args) throws Exception {
        System.out.println("==================================================================");
        System.out.println("               PROXYSERVER INTEGRATION TEST SUITE                 ");
        System.out.println("==================================================================");

        ExecutorService upstreamExecutor = Executors.newFixedThreadPool(8);
        AtomicInteger cacheableHits = new AtomicInteger(0);
        AtomicInteger errorHits = new AtomicInteger(0);
        AtomicInteger noStoreHits = new AtomicInteger(0);
        AtomicInteger shortMaxAgeHits = new AtomicInteger(0);

        HttpServer upstream = HttpServer.create(new InetSocketAddress(0), 0);
        int upstreamPort = upstream.getAddress().getPort();

        upstream.createContext("/cacheable", exchange -> {
            cacheableHits.incrementAndGet();
            byte[] body = "Cacheable Payload".getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, "HEAD".equals(exchange.getRequestMethod()) ? -1 : body.length);
            if (!"HEAD".equals(exchange.getRequestMethod())) {
                try (OutputStream os = exchange.getResponseBody()) {
                    os.write(body);
                }
            } else {
                exchange.close();
            }
        });

        upstream.createContext("/error-500", exchange -> {
            errorHits.incrementAndGet();
            byte[] body = "Internal Error".getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(500, body.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(body);
            }
        });

        upstream.createContext("/no-store", exchange -> {
            noStoreHits.incrementAndGet();
            byte[] body = "No Store Body".getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Cache-Control", "no-store");
            exchange.sendResponseHeaders(200, body.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(body);
            }
        });

        upstream.createContext("/short-ttl", exchange -> {
            int count = shortMaxAgeHits.incrementAndGet();
            byte[] body = ("TTL-v" + count).getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Cache-Control", "max-age=1");
            exchange.sendResponseHeaders(200, body.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(body);
            }
        });

        upstream.createContext("/echo", exchange -> {
            byte[] reqBody = exchange.getRequestBody().readAllBytes();
            String resp = exchange.getRequestMethod() + ":" + new String(reqBody, StandardCharsets.UTF_8);
            byte[] respBytes = resp.getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, respBytes.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(respBytes);
            }
        });

        upstream.setExecutor(upstreamExecutor);
        upstream.start();

        int proxyPort = findFreePort();
        HttpCache cache = new HttpCache(50, 60_000);
        ProxyServer proxyServer = new ProxyServer(proxyPort, cache);
        Thread serverThread = new Thread(proxyServer, "Integration-ProxyServer");
        serverThread.setDaemon(true);
        serverThread.start();
        Thread.sleep(300);

        try {
            String base = "http://localhost:" + upstreamPort;

            testGetMissThenHit(base + "/cacheable", proxyPort, cacheableHits);
            testClientCacheControlBypass(base + "/cacheable", proxyPort, cacheableHits);
            testErrorNotCached(base + "/error-500", proxyPort, errorHits);
            testResponseNoStoreAndMaxAge(base, proxyPort, noStoreHits, shortMaxAgeHits);
            testOriginFormWithAndWithoutHost(upstreamPort, proxyPort);
            testNonGetPassThroughMethods(base + "/echo", base + "/cacheable", proxyPort);
            testConnectTunneling(proxyPort);
            testSsrfGuardrails(proxyPort);
            testMalformedRequestReturns400(proxyPort);
            testConnectionCounterAndIdempotentStop(proxyServer);

            System.out.println("------------------------------------------------------------------");
            System.out.println("ProxyServerIntegrationTest Summary: " + passedCount + " / " + passedCount + " tests passed.");
            System.out.println("==================================================================");
        } finally {
            proxyServer.stop();
            upstream.stop(0);
            upstreamExecutor.shutdownNow();
        }
    }

    private static void testGetMissThenHit(String url, int proxyPort, AtomicInteger upstreamHits) throws Exception {
        HttpResult r1 = sendHttpViaProxy("GET", url, proxyPort, null, null);
        HttpResult r2 = sendHttpViaProxy("GET", url, proxyPort, null, null);
        verify(r1.status == 200 && "MISS".equals(r1.xCache), "First GET must return 200 with X-Cache: MISS");
        verify(r2.status == 200 && "HIT".equals(r2.xCache), "Second GET must return 200 with X-Cache: HIT");
        verify("Cacheable Payload".equals(r1.body) && r1.body.equals(r2.body), "Body mismatch between MISS and HIT");
        verify(upstreamHits.get() == 1, "Upstream must only be hit once for cached GET, got " + upstreamHits.get());
        pass("testGetMissThenHit");
    }

    private static void testClientCacheControlBypass(String url, int proxyPort, AtomicInteger upstreamHits) throws Exception {
        int before = upstreamHits.get();
        HttpResult r = sendHttpViaProxy("GET", url, proxyPort, "no-cache", null);
        verify(r.status == 200 && "MISS".equals(r.xCache), "Client Cache-Control: no-cache should bypass cache lookup");
        verify(upstreamHits.get() == before + 1, "Expected upstream hit on client no-cache bypass");
        pass("testClientCacheControlBypass");
    }

    private static void testErrorNotCached(String url, int proxyPort, AtomicInteger errorHits) throws Exception {
        HttpResult r1 = sendHttpViaProxy("GET", url, proxyPort, null, null);
        HttpResult r2 = sendHttpViaProxy("GET", url, proxyPort, null, null);
        verify(r1.status == 500 && r2.status == 500, "Expected 500 from error endpoint");
        verify("BYPASS".equals(r1.xCache) && "BYPASS".equals(r2.xCache), "5xx must return X-Cache: BYPASS");
        verify(errorHits.get() == 2, "5xx response must never be cached");
        pass("testErrorNotCached");
    }

    private static void testResponseNoStoreAndMaxAge(
            String base, int proxyPort, AtomicInteger noStoreHits, AtomicInteger maxAgeHits) throws Exception {
        HttpResult ns1 = sendHttpViaProxy("GET", base + "/no-store", proxyPort, null, null);
        HttpResult ns2 = sendHttpViaProxy("GET", base + "/no-store", proxyPort, null, null);
        verify("BYPASS".equals(ns1.xCache) && "BYPASS".equals(ns2.xCache), "no-store must return X-Cache: BYPASS");
        verify(noStoreHits.get() == 2, "no-store must hit upstream every time");

        HttpResult m1 = sendHttpViaProxy("GET", base + "/short-ttl", proxyPort, null, null);
        HttpResult m2 = sendHttpViaProxy("GET", base + "/short-ttl", proxyPort, null, null);
        verify("MISS".equals(m1.xCache) && "HIT".equals(m2.xCache), "max-age=1 must cache initially");
        verify("TTL-v1".equals(m1.body) && "TTL-v1".equals(m2.body), "Cached max-age=1 body mismatch");
        Thread.sleep(1150);
        HttpResult m3 = sendHttpViaProxy("GET", base + "/short-ttl", proxyPort, null, null);
        verify("MISS".equals(m3.xCache) && "TTL-v2".equals(m3.body), "max-age=1 entry must expire after 1s");
        verify(maxAgeHits.get() == 2, "Expected 2 upstream hits across max-age expiration");
        pass("testResponseNoStoreAndMaxAge");
    }

    private static void testOriginFormWithAndWithoutHost(int upstreamPort, int proxyPort) throws Exception {
        String ok = sendRawRequest(proxyPort,
                "GET /cacheable HTTP/1.1\r\nHost: localhost:" + upstreamPort + "\r\n\r\n");
        verify(ok.startsWith("HTTP/1.1 200"), "Expected 200 for origin-form GET with Host, got: " + ok);

        String missingHost = sendRawRequest(proxyPort, "GET /cacheable HTTP/1.1\r\n\r\n");
        verify(missingHost.startsWith("HTTP/1.1 400"), "Expected 400 for origin-form GET without Host, got: " + missingHost);
        pass("testOriginFormWithAndWithoutHost");
    }

    private static void testNonGetPassThroughMethods(String echoUrl, String headUrl, int proxyPort) throws Exception {
        HttpResult post = sendHttpViaProxy("POST", echoUrl, proxyPort, null, "payload-post");
        verify(post.status == 200 && "BYPASS".equals(post.xCache), "POST must succeed with X-Cache: BYPASS");
        verify("POST:payload-post".equals(post.body), "POST echo mismatch: " + post.body);

        HttpResult put = sendHttpViaProxy("PUT", echoUrl, proxyPort, null, "payload-put");
        verify(put.status == 200 && "BYPASS".equals(put.xCache), "PUT must succeed with X-Cache: BYPASS");
        verify("PUT:payload-put".equals(put.body), "PUT echo mismatch: " + put.body);

        HttpResult del = sendHttpViaProxy("DELETE", echoUrl, proxyPort, null, null);
        verify(del.status == 200 && "BYPASS".equals(del.xCache), "DELETE must succeed with X-Cache: BYPASS");

        HttpResult head = sendHttpViaProxy("HEAD", headUrl, proxyPort, null, null);
        verify(head.status == 200 && "BYPASS".equals(head.xCache), "HEAD must succeed with X-Cache: BYPASS");
        pass("testNonGetPassThroughMethods");
    }

    private static void testConnectTunneling(int proxyPort) throws Exception {
        try (ServerSocket echoServer = new ServerSocket(0)) {
            int echoPort = echoServer.getLocalPort();
            Thread echoThread = new Thread(() -> {
                try (Socket accepted = echoServer.accept();
                     InputStream in = accepted.getInputStream();
                     OutputStream out = accepted.getOutputStream()) {
                    byte[] buf = new byte[64];
                    int n = in.read(buf);
                    if (n > 0) {
                        out.write(buf, 0, n);
                        out.flush();
                    }
                } catch (Exception ignored) {
                }
            });
            echoThread.setDaemon(true);
            echoThread.start();

            try (Socket tunnelSock = new Socket("localhost", proxyPort);
                 OutputStream out = tunnelSock.getOutputStream();
                 InputStream in = tunnelSock.getInputStream()) {
                tunnelSock.setSoTimeout(3000);
                out.write(("CONNECT localhost:" + echoPort + " HTTP/1.1\r\nHost: localhost:" + echoPort + "\r\n\r\n")
                        .getBytes(StandardCharsets.ISO_8859_1));
                out.flush();

                String headerBlock = readHeaderBlock(in);
                verify(headerBlock.startsWith("HTTP/1.1 200 Connection Established"),
                        "Expected 200 Connection Established, got: " + headerBlock);

                byte[] ping = "TLS_TUNNEL_DATA".getBytes(StandardCharsets.UTF_8);
                out.write(ping);
                out.flush();

                byte[] pong = new byte[ping.length];
                int readTotal = 0;
                while (readTotal < pong.length) {
                    int n = in.read(pong, readTotal, pong.length - readTotal);
                    if (n == -1) break;
                    readTotal += n;
                }
                verify("TLS_TUNNEL_DATA".equals(new String(pong, 0, readTotal, StandardCharsets.UTF_8)),
                        "CONNECT tunnel echo mismatch");
            }
        }
        pass("testConnectTunneling");
    }

    private static void testSsrfGuardrails(int proxyPort) throws Exception {
        HttpResult ipBlocked = sendHttpViaProxy("GET", "http://169.254.169.254/latest/meta-data/", proxyPort, null, null);
        verify(ipBlocked.status == 403, "Expected 403 for 169.254.169.254, got " + ipBlocked.status);

        HttpResult gcpBlocked = sendHttpViaProxy("GET", "http://metadata.google.internal/computeMetadata/v1/", proxyPort, null, null);
        verify(gcpBlocked.status == 403, "Expected 403 for metadata.google.internal, got " + gcpBlocked.status);

        String connectBlocked = sendRawRequest(proxyPort, "CONNECT 169.254.169.254:443 HTTP/1.1\r\n\r\n");
        verify(connectBlocked.startsWith("HTTP/1.1 403"), "Expected 403 for CONNECT 169.254.169.254, got: " + connectBlocked);
        pass("testSsrfGuardrails");
    }

    private static void testMalformedRequestReturns400(int proxyPort) throws Exception {
        String resp = sendRawRequest(proxyPort, "BADREQUEST\r\n\r\n");
        verify(resp.startsWith("HTTP/1.1 400"), "Expected 400 for malformed request line, got: " + resp);
        pass("testMalformedRequestReturns400");
    }

    private static void testConnectionCounterAndIdempotentStop(ProxyServer proxyServer) {
        verify(proxyServer.getTotalConnectionsAccepted() > 0, "Expected positive connection counter");
        proxyServer.stop();
        proxyServer.stop(); // Must be idempotent
        pass("testConnectionCounterAndIdempotentStop");
    }

    private static int findFreePort() throws Exception {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }

    private static String sendRawRequest(int proxyPort, String rawRequest) throws Exception {
        try (Socket sock = new Socket("localhost", proxyPort);
             OutputStream out = sock.getOutputStream();
             BufferedReader in = new BufferedReader(new InputStreamReader(sock.getInputStream(), StandardCharsets.ISO_8859_1))) {
            sock.setSoTimeout(3000);
            out.write(rawRequest.getBytes(StandardCharsets.ISO_8859_1));
            out.flush();
            String statusLine = in.readLine();
            return statusLine != null ? statusLine : "";
        }
    }

    private static String readHeaderBlock(InputStream in) throws Exception {
        ByteArrayOutputStream buf = new ByteArrayOutputStream();
        int b;
        while ((b = in.read()) != -1) {
            buf.write(b);
            byte[] arr = buf.toByteArray();
            int len = arr.length;
            if (len >= 4 && arr[len - 4] == '\r' && arr[len - 3] == '\n'
                    && arr[len - 2] == '\r' && arr[len - 1] == '\n') {
                break;
            }
        }
        return buf.toString(StandardCharsets.ISO_8859_1);
    }

    private static HttpResult sendHttpViaProxy(
            String method, String targetUrl, int proxyPort, String cacheControl, String body) throws Exception {
        URL parsedUrl = new URL(targetUrl);
        HttpURLConnection conn = (HttpURLConnection) parsedUrl.openConnection(
                new Proxy(Proxy.Type.HTTP, new InetSocketAddress("localhost", proxyPort))
        );
        conn.setRequestMethod(method);
        conn.setConnectTimeout(3000);
        conn.setReadTimeout(3000);
        if (cacheControl != null) {
            conn.setRequestProperty("Cache-Control", cacheControl);
        }
        if (body != null) {
            conn.setDoOutput(true);
            try (OutputStream os = conn.getOutputStream()) {
                os.write(body.getBytes(StandardCharsets.UTF_8));
            }
        }
        int status = conn.getResponseCode();
        String xCache = conn.getHeaderField("X-Cache");
        InputStream stream = (status >= 400) ? conn.getErrorStream() : conn.getInputStream();
        String respBody = "";
        if (stream != null) {
            try (InputStream in = stream) {
                respBody = new String(in.readAllBytes(), StandardCharsets.UTF_8);
            }
        }
        conn.disconnect();
        return new HttpResult(status, xCache, respBody);
    }

    private static class HttpResult {
        final int status;
        final String xCache;
        final String body;

        HttpResult(int status, String xCache, String body) {
            this.status = status;
            this.xCache = xCache;
            this.body = body;
        }
    }
}
