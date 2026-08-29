import java.io.BufferedReader;
import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.Proxy;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.net.URL;
import java.util.List;
import java.util.Map;

public class ClientHandler implements Runnable {

    private final Socket clientSocket;
    private final HttpCache responseCache;

    public ClientHandler(Socket clientSocket, HttpCache responseCache) {
        this.clientSocket = clientSocket;
        this.responseCache = responseCache;
    }

    @Override
    public void run() {
        try (Socket activeSocket = this.clientSocket;
             InputStream inputStream = activeSocket.getInputStream();
             OutputStream outputStream = activeSocket.getOutputStream()) {

            activeSocket.setSoTimeout(5000);

            BufferedReader requestReader = new BufferedReader(new InputStreamReader(inputStream));
            String requestLine = requestReader.readLine();

            if (requestLine == null || requestLine.isBlank()) {
                return;
            }

            // Drain remaining HTTP headers
            String headerLine;
            while ((headerLine = requestReader.readLine()) != null && !headerLine.isEmpty()) {
            }

            String[] requestTokens = requestLine.split("\\s+");
            if (requestTokens.length < 2) {
                sendErrorResponse(outputStream, "400 Bad Request", "Malformed request line.");
                return;
            }

            String httpMethod = requestTokens[0];
            String targetUri = requestTokens[1];

            if (!"GET".equalsIgnoreCase(httpMethod)) {
                sendErrorResponse(outputStream, "400 Bad Request", "Only HTTP GET method is supported.");
                return;
            }

            String formattedUrl = normalizeUrl(targetUri);
            if (formattedUrl == null) {
                sendErrorResponse(outputStream, "400 Bad Request", "Invalid target URL.");
                return;
            }

            // Check cache
            byte[] cachedPayload = responseCache.get(formattedUrl);
            if (cachedPayload != null) {
                outputStream.write(cachedPayload);
                outputStream.flush();
                return;
            }

            // Upstream fetch on cache miss
            byte[] upstreamPayload = fetchUpstreamResponse(formattedUrl);
            if (upstreamPayload != null) {
                responseCache.put(formattedUrl, upstreamPayload);
                outputStream.write(upstreamPayload);
                outputStream.flush();
            } else {
                sendErrorResponse(outputStream, "502 Bad Gateway", "Unable to fetch upstream resource.");
            }

        } catch (SocketTimeoutException ignored) {
        } catch (Exception e) {
        }
    }

    private String normalizeUrl(String rawUrl) {
        if (rawUrl.startsWith("http://") || rawUrl.startsWith("https://")) {
            return rawUrl;
        }
        if (rawUrl.startsWith("/")) {
            return "http://" + rawUrl;
        }
        return null;
    }

    private byte[] fetchUpstreamResponse(String targetUrl) {
        HttpURLConnection connection = null;
        try {
            URL parsedUrl = new URL(targetUrl);
            connection = (HttpURLConnection) parsedUrl.openConnection(Proxy.NO_PROXY);
            connection.setRequestMethod("GET");
            connection.setConnectTimeout(5000);
            connection.setReadTimeout(5000);
            connection.setInstanceFollowRedirects(true);
            connection.setRequestProperty("User-Agent", "CoreCache-Http-Proxy/1.0");

            int statusCode = connection.getResponseCode();
            String statusMessage = connection.getResponseMessage();

            ByteArrayOutputStream byteBufferStream = new ByteArrayOutputStream();

            String statusLine = "HTTP/1.1 " + statusCode + " " + (statusMessage != null ? statusMessage : "") + "\r\n";
            byteBufferStream.write(statusLine.getBytes());

            Map<String, List<String>> headerMap = connection.getHeaderFields();
            for (Map.Entry<String, List<String>> headerEntry : headerMap.entrySet()) {
                String headerKey = headerEntry.getKey();
                if (headerKey == null || headerKey.equalsIgnoreCase("Transfer-Encoding")) {
                    continue;
                }
                for (String headerVal : headerEntry.getValue()) {
                    String formattedHeader = headerKey + ": " + headerVal + "\r\n";
                    byteBufferStream.write(formattedHeader.getBytes());
                }
            }
            byteBufferStream.write("\r\n".getBytes());

            InputStream responseStream = (statusCode >= 400) ? connection.getErrorStream() : connection.getInputStream();
            if (responseStream != null) {
                byte[] readBuffer = new byte[8192];
                int bytesRead;
                while ((bytesRead = responseStream.read(readBuffer)) != -1) {
                    byteBufferStream.write(readBuffer, 0, bytesRead);
                }
                responseStream.close();
            }

            return byteBufferStream.toByteArray();
        } catch (Exception e) {
            return null;
        } finally {
            if (connection != null) {
                connection.disconnect();
            }
        }
    }

    private void sendErrorResponse(OutputStream outputStream, String statusText, String errorMsg) {
        try {
            String htmlBody = "<html><body><h1>" + statusText + "</h1><p>" + errorMsg + "</p></body></html>";
            String rawResponse = "HTTP/1.1 " + statusText + "\r\n" +
                                "Content-Type: text/html\r\n" +
                                "Content-Length: " + htmlBody.getBytes().length + "\r\n" +
                                "Connection: close\r\n\r\n" +
                                htmlBody;
            outputStream.write(rawResponse.getBytes());
            outputStream.flush();
        } catch (Exception ignored) {
        }
    }
}
