import java.io.IOException;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

public class ProxyServer implements Runnable {

    private static final int DEFAULT_SERVER_PORT = 7001;
    private static final int INITIAL_THREAD_POOL_SIZE = 16;

    private final int serverPort;
    private final HttpCache cacheManager;
    private final ExecutorService threadExecutor;
    private ServerSocket serverSocket;
    private volatile boolean isServerActive = true;

    public ProxyServer(int serverPort, HttpCache cacheManager) {
        this.serverPort = serverPort;
        this.cacheManager = cacheManager;
        this.threadExecutor = Executors.newFixedThreadPool(INITIAL_THREAD_POOL_SIZE);
    }

    public ProxyServer(int serverPort) {
        this(serverPort, new HttpCache());
    }

    public ProxyServer() {
        this(DEFAULT_SERVER_PORT);
    }

    public static void main(String[] cliArgs) {
        int targetPort = DEFAULT_SERVER_PORT;
        if (cliArgs.length > 0) {
            try {
                targetPort = Integer.parseInt(cliArgs[0]);
            } catch (NumberFormatException e) {
                System.err.println("Invalid port provided, using default: " + DEFAULT_SERVER_PORT);
            }
        }

        ProxyServer serverInstance = new ProxyServer(targetPort);
        Runtime.getRuntime().addShutdownHook(new Thread(serverInstance::stop, "CoreCache-Proxy-ShutdownHook"));

        System.out.println("Starting CoreCache HTTP Proxy on port " + targetPort + "...");
        serverInstance.run();
    }

    @Override
    public void run() {
        try {
            serverSocket = new ServerSocket(serverPort);
            System.out.println("ProxyServer listening on http://localhost:" + serverPort);

            while (isServerActive) {
                try {
                    Socket clientSocket = serverSocket.accept();
                    threadExecutor.submit(new ClientHandler(clientSocket, cacheManager));
                } catch (SocketException se) {
                    if (!isServerActive) {
                        System.out.println("ProxyServer socket closed.");
                        break;
                    }
                    System.err.println("Socket exception: " + se.getMessage());
                } catch (IOException e) {
                    if (isServerActive) {
                        System.err.println("Error accepting connection: " + e.getMessage());
                    }
                }
            }
        } catch (IOException e) {
            System.err.println("Could not bind ServerSocket on port " + serverPort + ": " + e.getMessage());
        } finally {
            stop();
        }
    }

    public void stop() {
        if (!isServerActive) {
            return;
        }
        isServerActive = false;
        System.out.println("Shutting down ProxyServer...");

        if (serverSocket != null && !serverSocket.isClosed()) {
            try {
                serverSocket.close();
            } catch (IOException ignored) {
            }
        }

        threadExecutor.shutdown();
        try {
            if (!threadExecutor.awaitTermination(5, TimeUnit.SECONDS)) {
                threadExecutor.shutdownNow();
            }
        } catch (InterruptedException e) {
            threadExecutor.shutdownNow();
            Thread.currentThread().interrupt();
        }

        System.out.println("ProxyServer stopped.");
    }

    public HttpCache getCache() {
        return cacheManager;
    }
}
