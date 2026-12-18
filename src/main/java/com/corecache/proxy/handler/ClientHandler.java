package com.corecache.proxy.handler;

import com.corecache.proxy.cache.HttpCache;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Proxy;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

public class ClientHandler implements Runnable {

    private static final int DEFAULT_IO_TIMEOUT_MS = 5000;
    private static final int TUNNEL_IDLE_TIMEOUT_MS = 60_000;
    private static final int DEFAULT_HTTPS_PORT = 443;

    private static final Set<String> HOP_BY_HOP_HEADERS = Set.of(
            "transfer-encoding",
            "connection",
            "keep-alive",
            "proxy-connection",
            "proxy-authenticate",
            "proxy-authorization",
            "upgrade",
            "te",
            "trailer",
            "content-length"
    );

    private static final Set<String> BLOCKED_METADATA_HOSTS = Set.of(
            "169.254.169.254",
            "metadata.google.internal",
            "metadata.goog",
            "instance-data"
    );

    private final Socket clientSocket;
    private final HttpCache responseCache;
    private final ExecutorService tunnelRelayExecutor;

    public ClientHandler(Socket clientSocket, HttpCache responseCache) {
        this(clientSocket, responseCache, null);
    }

    public ClientHandler(Socket clientSocket, HttpCache responseCache, ExecutorService tunnelRelayExecutor) {
        this.clientSocket = clientSocket;
        this.responseCache = responseCache;
        this.tunnelRelayExecutor = tunnelRelayExecutor;
    }

    @Override
    public void run() {
        try (Socket activeSocket = this.clientSocket;
             InputStream inputStream = activeSocket.getInputStream();
             OutputStream outputStream = activeSocket.getOutputStream()) {

            activeSocket.setSoTimeout(DEFAULT_IO_TIMEOUT_MS);

            String requestLine = readRawLine(inputStream);
            if (requestLine == null || requestLine.isBlank()) {
                return;
            }

            Map<String, List<String>> requestHeaders = readRequestHeaders(inputStream);

            String[] requestTokens = requestLine.trim().split("\\s+");
            if (requestTokens.length < 2) {
                sendErrorResponse(outputStream, "400 Bad Request", "Malformed request line.");
                return;
            }

            String httpMethod = requestTokens[0].toUpperCase(Locale.ROOT);
            String targetUri = requestTokens[1];

            if ("CONNECT".equals(httpMethod)) {
                handleConnectTunnel(activeSocket, inputStream, outputStream, targetUri);
                return;
            }

            String hostHeader = getFirstHeader(requestHeaders, "host");
            String formattedUrl = normalizeUrl(targetUri, hostHeader);
            if (formattedUrl == null) {
                sendErrorResponse(outputStream, "400 Bad Request", "Invalid target URL or missing Host header.");
                return;
            }

            URL parsedTargetUrl;
            try {
                parsedTargetUrl = new URL(formattedUrl);
            } catch (Exception e) {
                sendErrorResponse(outputStream, "400 Bad Request", "Malformed target URL.");
                return;
            }

            if (isBlockedTarget(parsedTargetUrl.getHost())) {
                sendErrorResponse(outputStream, "403 Forbidden", "Access to restricted link-local or metadata host is blocked.");
                return;
            }

            if (!"GET".equals(httpMethod)) {
                handlePassThrough(httpMethod, parsedTargetUrl, requestHeaders, inputStream, outputStream);
                return;
            }

            String reqCacheControl = getJoinedHeader(requestHeaders, "cache-control").toLowerCase(Locale.ROOT);
            String reqPragma = getJoinedHeader(requestHeaders, "pragma").toLowerCase(Locale.ROOT);
            boolean bypassCacheLookup = reqCacheControl.contains("no-cache")
                    || reqCacheControl.contains("no-store")
                    || reqPragma.contains("no-cache");
            boolean skipCacheStore = reqCacheControl.contains("no-store");

            if (!bypassCacheLookup) {
                byte[] cachedPayload = responseCache.get(formattedUrl);
                if (cachedPayload != null) {
                    writeResponseWithXCache(outputStream, cachedPayload, "HIT");
                    return;
                }
            }

            // Upstream fetch on cache miss (or cache bypass)
            UpstreamResponse upstreamResponse = fetchUpstreamResponse("GET", parsedTargetUrl, requestHeaders, null, false);
            if (upstreamResponse != null) {
                String xCacheValue;
                if (!skipCacheStore && upstreamResponse.cacheable) {
                    if (upstreamResponse.ttlOverrideMs > 0) {
                        responseCache.put(formattedUrl, upstreamResponse.rawBytes, upstreamResponse.ttlOverrideMs);
                    } else {
                        responseCache.put(formattedUrl, upstreamResponse.rawBytes);
                    }
                    xCacheValue = "MISS";
                } else {
                    xCacheValue = "BYPASS";
                }
                writeResponseWithXCache(outputStream, upstreamResponse.rawBytes, xCacheValue);
            } else {
                sendErrorResponse(outputStream, "502 Bad Gateway", "Unable to fetch upstream resource.");
            }

        } catch (SocketTimeoutException ignored) {
        } catch (Exception ignored) {
        }
    }

    private void handleConnectTunnel(Socket clientSock, InputStream clientIn, OutputStream clientOut, String authority) {
        HostPort target = parseHostPort(authority, DEFAULT_HTTPS_PORT);
        if (target == null) {
            sendErrorResponse(clientOut, "400 Bad Request", "Invalid CONNECT authority.");
            return;
        }
        if (isBlockedTarget(target.host)) {
            sendErrorResponse(clientOut, "403 Forbidden", "Access to restricted link-local or metadata host is blocked.");
            return;
        }

        try (Socket upstreamSocket = new Socket()) {
            upstreamSocket.connect(new InetSocketAddress(target.host, target.port), DEFAULT_IO_TIMEOUT_MS);
            upstreamSocket.setSoTimeout(TUNNEL_IDLE_TIMEOUT_MS);
            clientSock.setSoTimeout(TUNNEL_IDLE_TIMEOUT_MS);

            clientOut.write("HTTP/1.1 200 Connection Established\r\n\r\n".getBytes(StandardCharsets.ISO_8859_1));
            clientOut.flush();

            InputStream upstreamIn = upstreamSocket.getInputStream();
            OutputStream upstreamOut = upstreamSocket.getOutputStream();

            ExecutorService executor = tunnelRelayExecutor;
            boolean ownsExecutor = false;
            if (executor == null) {
                executor = Executors.newSingleThreadExecutor(r -> {
                    Thread t = new Thread(r, "CoreCache-Tunnel-Fallback");
                    t.setDaemon(true);
                    return t;
                });
                ownsExecutor = true;
            }

            try {
                Future<?> upstreamToClient = executor.submit(() -> relayStream(upstreamIn, clientOut, clientSock));
                relayStream(clientIn, upstreamOut, upstreamSocket);
                try {
                    upstreamToClient.get();
                } catch (Exception ignored) {
                }
            } finally {
                if (ownsExecutor) {
                    executor.shutdownNow();
                }
            }
        } catch (IOException e) {
            sendErrorResponse(clientOut, "502 Bad Gateway", "Unable to establish tunnel to upstream host.");
        }
    }

    private void relayStream(InputStream source, OutputStream sink, Socket targetSocketToShutdown) {
        byte[] buffer = new byte[8192];
        try {
            int bytesRead;
            while ((bytesRead = source.read(buffer)) != -1) {
                sink.write(buffer, 0, bytesRead);
                sink.flush();
            }
        } catch (IOException ignored) {
        } finally {
            try {
                if (!targetSocketToShutdown.isClosed()) {
                    targetSocketToShutdown.shutdownOutput();
                }
            } catch (IOException ignored) {
            }
        }
    }

    private void handlePassThrough(
            String method,
            URL targetUrl,
            Map<String, List<String>> requestHeaders,
            InputStream clientIn,
            OutputStream clientOut) throws IOException {

        byte[] requestBody = readRequestBody(clientIn, requestHeaders);
        boolean isHead = "HEAD".equals(method);

        UpstreamResponse upstreamResponse = fetchUpstreamResponse(method, targetUrl, requestHeaders, requestBody, isHead);
        if (upstreamResponse != null) {
            writeResponseWithXCache(clientOut, upstreamResponse.rawBytes, "BYPASS");
        } else {
            sendErrorResponse(clientOut, "502 Bad Gateway", "Unable to forward request to upstream resource.");
        }
    }

    private byte[] readRequestBody(InputStream inputStream, Map<String, List<String>> headers) throws IOException {
        String contentLengthHeader = getFirstHeader(headers, "content-length");
        if (contentLengthHeader == null) {
            return null;
        }
        int contentLength;
        try {
            contentLength = Integer.parseInt(contentLengthHeader.trim());
        } catch (NumberFormatException e) {
            return null;
        }
        if (contentLength <= 0) {
            return new byte[0];
        }

        byte[] body = new byte[contentLength];
        int totalRead = 0;
        while (totalRead < contentLength) {
            int read = inputStream.read(body, totalRead, contentLength - totalRead);
            if (read == -1) {
                break;
            }
            totalRead += read;
        }
        if (totalRead == contentLength) {
            return body;
        }
        byte[] truncated = new byte[totalRead];
        System.arraycopy(body, 0, truncated, 0, totalRead);
        return truncated;
    }

    private String readRawLine(InputStream inputStream) throws IOException {
        ByteArrayOutputStream lineBuffer = new ByteArrayOutputStream();
        int prev = -1;
        int curr;
        while ((curr = inputStream.read()) != -1) {
            if (curr == '\n') {
                byte[] bytes = lineBuffer.toByteArray();
                int len = (prev == '\r' && bytes.length > 0) ? bytes.length - 1 : bytes.length;
                return new String(bytes, 0, len, StandardCharsets.ISO_8859_1);
            }
            lineBuffer.write(curr);
            prev = curr;
        }
        if (lineBuffer.size() == 0) {
            return null;
        }
        return lineBuffer.toString(StandardCharsets.ISO_8859_1);
    }

    private Map<String, List<String>> readRequestHeaders(InputStream inputStream) throws IOException {
        Map<String, List<String>> headers = new LinkedHashMap<>();
        String headerLine;
        while ((headerLine = readRawLine(inputStream)) != null && !headerLine.isEmpty()) {
            int colonIdx = headerLine.indexOf(':');
            if (colonIdx > 0) {
                String name = headerLine.substring(0, colonIdx).trim();
                String value = headerLine.substring(colonIdx + 1).trim();
                headers.computeIfAbsent(name.toLowerCase(Locale.ROOT), k -> new ArrayList<>()).add(value);
            }
        }
        return headers;
    }

    private String getFirstHeader(Map<String, List<String>> headers, String lowerName) {
        List<String> values = headers.get(lowerName);
        return (values != null && !values.isEmpty()) ? values.get(0) : null;
    }

    private String getJoinedHeader(Map<String, List<String>> headers, String lowerName) {
        List<String> values = headers.get(lowerName);
        return (values != null && !values.isEmpty()) ? String.join(", ", values) : "";
    }

    private String normalizeUrl(String rawUrl, String hostHeader) {
        if (rawUrl.startsWith("http://") || rawUrl.startsWith("https://")) {
            return rawUrl;
        }
        if (rawUrl.startsWith("/") && hostHeader != null && !hostHeader.isBlank()) {
            return "http://" + hostHeader.trim() + rawUrl;
        }
        return null;
    }

    private HostPort parseHostPort(String authority, int defaultPort) {
        if (authority == null || authority.isBlank()) {
            return null;
        }
        String trimmed = authority.trim();
        String host;
        int port = defaultPort;

        if (trimmed.startsWith("[")) {
            int closeBracket = trimmed.indexOf(']');
            if (closeBracket <= 1) {
                return null;
            }
            host = trimmed.substring(1, closeBracket);
            if (closeBracket + 1 < trimmed.length()) {
                if (trimmed.charAt(closeBracket + 1) != ':') {
                    return null;
                }
                port = parsePort(trimmed.substring(closeBracket + 2));
                if (port == -1) {
                    return null;
                }
            }
        } else {
            int colonIdx = trimmed.lastIndexOf(':');
            if (colonIdx > 0) {
                host = trimmed.substring(0, colonIdx);
                port = parsePort(trimmed.substring(colonIdx + 1));
                if (port == -1) {
                    return null;
                }
            } else {
                host = trimmed;
            }
        }

        if (host.isBlank()) {
            return null;
        }
        return new HostPort(host, port);
    }

    private int parsePort(String portStr) {
        try {
            int parsed = Integer.parseInt(portStr);
            return (parsed >= 1 && parsed <= 65535) ? parsed : -1;
        } catch (NumberFormatException e) {
            return -1;
        }
    }

    private boolean isBlockedTarget(String host) {
        if (host == null || host.isBlank()) {
            return true;
        }
        String normalized = host.trim().toLowerCase(Locale.ROOT);
        if (normalized.startsWith("[") && normalized.endsWith("]")) {
            normalized = normalized.substring(1, normalized.length() - 1);
        }
        if (BLOCKED_METADATA_HOSTS.contains(normalized) || normalized.startsWith("169.254.")) {
            return true;
        }
        try {
            for (InetAddress address : InetAddress.getAllByName(normalized)) {
                if (address.isLinkLocalAddress()) {
                    return true;
                }
            }
        } catch (Exception ignored) {
        }
        return false;
    }

    private UpstreamResponse fetchUpstreamResponse(
            String method,
            URL parsedUrl,
            Map<String, List<String>> requestHeaders,
            byte[] requestBody,
            boolean isHeadRequest) {
        HttpURLConnection connection = null;
        try {
            connection = (HttpURLConnection) parsedUrl.openConnection(Proxy.NO_PROXY);
            connection.setRequestMethod(method);
            connection.setConnectTimeout(DEFAULT_IO_TIMEOUT_MS);
            connection.setReadTimeout(DEFAULT_IO_TIMEOUT_MS);
            connection.setInstanceFollowRedirects("GET".equals(method) || isHeadRequest);

            boolean hasUserAgent = false;
            for (Map.Entry<String, List<String>> entry : requestHeaders.entrySet()) {
                String key = entry.getKey();
                if (HOP_BY_HOP_HEADERS.contains(key) || "host".equals(key)) {
                    continue;
                }
                if ("user-agent".equals(key)) {
                    hasUserAgent = true;
                }
                for (String value : entry.getValue()) {
                    connection.addRequestProperty(key, value);
                }
            }
            if (!hasUserAgent) {
                connection.setRequestProperty("User-Agent", "CoreCache-Http-Proxy/1.0");
            }

            if (requestBody != null) {
                connection.setDoOutput(true);
                connection.setFixedLengthStreamingMode(requestBody.length);
                try (OutputStream reqOut = connection.getOutputStream()) {
                    reqOut.write(requestBody);
                    reqOut.flush();
                }
            }

            int statusCode = connection.getResponseCode();
            String statusMessage = connection.getResponseMessage();

            byte[] bodyBytes = isHeadRequest ? new byte[0] : readBodyBytes(connection, statusCode);

            ByteArrayOutputStream responseStream = new ByteArrayOutputStream();
            String statusLine = "HTTP/1.1 " + statusCode + " " + (statusMessage != null ? statusMessage : "") + "\r\n";
            responseStream.write(statusLine.getBytes(StandardCharsets.ISO_8859_1));

            String responseCacheControl = null;
            String upstreamContentLength = null;
            Map<String, List<String>> headerMap = connection.getHeaderFields();
            for (Map.Entry<String, List<String>> headerEntry : headerMap.entrySet()) {
                String headerKey = headerEntry.getKey();
                if (headerKey == null) {
                    continue;
                }
                String lowerKey = headerKey.toLowerCase(Locale.ROOT);
                if ("content-length".equals(lowerKey)) {
                    if (!headerEntry.getValue().isEmpty()) {
                        upstreamContentLength = headerEntry.getValue().get(0);
                    }
                    continue;
                }
                if (HOP_BY_HOP_HEADERS.contains(lowerKey) || "x-cache".equals(lowerKey)) {
                    continue;
                }
                for (String headerVal : headerEntry.getValue()) {
                    if ("cache-control".equals(lowerKey)) {
                        responseCacheControl = (responseCacheControl == null)
                                ? headerVal
                                : responseCacheControl + ", " + headerVal;
                    }
                    String formattedHeader = headerKey + ": " + headerVal + "\r\n";
                    responseStream.write(formattedHeader.getBytes(StandardCharsets.ISO_8859_1));
                }
            }

            String effectiveContentLength = (isHeadRequest && upstreamContentLength != null)
                    ? upstreamContentLength
                    : String.valueOf(bodyBytes.length);
            responseStream.write(("Content-Length: " + effectiveContentLength + "\r\n").getBytes(StandardCharsets.ISO_8859_1));
            responseStream.write("Connection: close\r\n\r\n".getBytes(StandardCharsets.ISO_8859_1));
            if (!isHeadRequest && bodyBytes.length > 0) {
                responseStream.write(bodyBytes);
            }

            CachePolicy policy = "GET".equals(method)
                    ? evaluateCachePolicy(statusCode, responseCacheControl)
                    : new CachePolicy(false, -1);
            return new UpstreamResponse(responseStream.toByteArray(), policy.cacheable, policy.ttlOverrideMs);
        } catch (Exception e) {
            return null;
        } finally {
            if (connection != null) {
                connection.disconnect();
            }
        }
    }

    private void writeResponseWithXCache(OutputStream outputStream, byte[] rawResponse, String xCacheValue) throws IOException {
        int lineBreakIdx = -1;
        for (int i = 0; i < rawResponse.length - 1; i++) {
            if (rawResponse[i] == '\r' && rawResponse[i + 1] == '\n') {
                lineBreakIdx = i + 2;
                break;
            }
        }
        if (lineBreakIdx > 0) {
            outputStream.write(rawResponse, 0, lineBreakIdx);
            outputStream.write(("X-Cache: " + xCacheValue + "\r\n").getBytes(StandardCharsets.ISO_8859_1));
            outputStream.write(rawResponse, lineBreakIdx, rawResponse.length - lineBreakIdx);
        } else {
            outputStream.write(rawResponse);
        }
        outputStream.flush();
    }

    private byte[] readBodyBytes(HttpURLConnection connection, int statusCode) throws IOException {
        InputStream stream = (statusCode >= 400) ? connection.getErrorStream() : connection.getInputStream();
        if (stream == null) {
            return new byte[0];
        }
        try (InputStream responseStream = stream;
             ByteArrayOutputStream bodyBuffer = new ByteArrayOutputStream()) {
            byte[] readBuffer = new byte[8192];
            int bytesRead;
            while ((bytesRead = responseStream.read(readBuffer)) != -1) {
                bodyBuffer.write(readBuffer, 0, bytesRead);
            }
            return bodyBuffer.toByteArray();
        }
    }

    private CachePolicy evaluateCachePolicy(int statusCode, String cacheControlHeader) {
        if (statusCode < 200 || statusCode >= 300) {
            return new CachePolicy(false, -1);
        }
        if (cacheControlHeader == null || cacheControlHeader.isBlank()) {
            return new CachePolicy(true, -1);
        }

        String lower = cacheControlHeader.toLowerCase(Locale.ROOT);
        if (lower.contains("no-store") || lower.contains("no-cache") || lower.contains("private")) {
            return new CachePolicy(false, -1);
        }

        long maxAgeMs = -1;
        for (String directive : lower.split(",")) {
            String trimmed = directive.trim();
            if (trimmed.startsWith("max-age=")) {
                try {
                    long seconds = Long.parseLong(trimmed.substring("max-age=".length()).trim());
                    if (seconds <= 0) {
                        return new CachePolicy(false, -1);
                    }
                    maxAgeMs = seconds * 1000L;
                } catch (NumberFormatException ignored) {
                }
            }
        }
        return new CachePolicy(true, maxAgeMs);
    }

    private void sendErrorResponse(OutputStream outputStream, String statusText, String errorMsg) {
        try {
            byte[] bodyBytes = ("<html><body><h1>" + statusText + "</h1><p>" + errorMsg + "</p></body></html>")
                    .getBytes(StandardCharsets.UTF_8);
            String headers = "HTTP/1.1 " + statusText + "\r\n" +
                    "Content-Type: text/html; charset=utf-8\r\n" +
                    "Content-Length: " + bodyBytes.length + "\r\n" +
                    "Connection: close\r\n\r\n";
            outputStream.write(headers.getBytes(StandardCharsets.ISO_8859_1));
            outputStream.write(bodyBytes);
            outputStream.flush();
        } catch (Exception ignored) {
        }
    }

    private static class HostPort {
        final String host;
        final int port;

        HostPort(String host, int port) {
            this.host = host;
            this.port = port;
        }
    }

    private static class UpstreamResponse {
        final byte[] rawBytes;
        final boolean cacheable;
        final long ttlOverrideMs;

        UpstreamResponse(byte[] rawBytes, boolean cacheable, long ttlOverrideMs) {
            this.rawBytes = rawBytes;
            this.cacheable = cacheable;
            this.ttlOverrideMs = ttlOverrideMs;
        }
    }

    private static class CachePolicy {
        final boolean cacheable;
        final long ttlOverrideMs;

        CachePolicy(boolean cacheable, long ttlOverrideMs) {
            this.cacheable = cacheable;
            this.ttlOverrideMs = ttlOverrideMs;
        }
    }
}
