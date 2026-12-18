package com.corecache.proxy.server;

import com.corecache.proxy.cache.HttpCache;
import com.corecache.proxy.handler.ClientHandler;

import java.io.IOException;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

public class ProxyServer implements Runnable {

    private static final int DEFAULT_SERVER_PORT = 7001;
    private static final int INITIAL_THREAD_POOL_SIZE = 16;
    private static final int SERVER_SOCKET_BACKLOG = 1024;

    private final int serverPort;
    private final HttpCache cacheManager;
    private final ExecutorService threadExecutor;
    private final ExecutorService tunnelRelayExecutor;
    private ServerSocket serverSocket;
    private final AtomicBoolean isServerActive = new AtomicBoolean(true);
    private final AtomicLong totalConnectionsAccepted = new AtomicLong(0);

    public ProxyServer(int serverPort, HttpCache cacheManager) {
        this.serverPort = serverPort;
        this.cacheManager = cacheManager;
        this.threadExecutor = Executors.newFixedThreadPool(INITIAL_THREAD_POOL_SIZE);
        this.tunnelRelayExecutor = Executors.newCachedThreadPool(runnable -> {
            Thread t = new Thread(runnable, "CoreCache-Tunnel-Relay");
            t.setDaemon(true);
            return t;
        });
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
                int parsedPort = Integer.parseInt(cliArgs[0]);
                if (parsedPort < 1 || parsedPort > 65535) {
                    System.err.println("Port out of range (1-65535), using default: " + DEFAULT_SERVER_PORT);
                } else {
                    targetPort = parsedPort;
                }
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
            serverSocket = new ServerSocket(serverPort, SERVER_SOCKET_BACKLOG);
            System.out.println("ProxyServer listening on http://localhost:" + serverPort);

            while (isServerActive.get()) {
                try {
                    Socket clientSocket = serverSocket.accept();
                    totalConnectionsAccepted.incrementAndGet();
                    try {
                        threadExecutor.submit(new ClientHandler(clientSocket, cacheManager, tunnelRelayExecutor));
                    } catch (RejectedExecutionException rejected) {
                        try {
                            clientSocket.close();
                        } catch (IOException ignored) {
                        }
                    }
                } catch (SocketException se) {
                    if (!isServerActive.get()) {
                        System.out.println("ProxyServer socket closed.");
                        break;
                    }
                    System.err.println("Socket exception: " + se.getMessage());
                } catch (IOException e) {
                    if (isServerActive.get()) {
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
        if (!isServerActive.compareAndSet(true, false)) {
            return;
        }
        System.out.println("Shutting down ProxyServer...");

        if (serverSocket != null && !serverSocket.isClosed()) {
            try {
                serverSocket.close();
            } catch (IOException ignored) {
            }
        }

        threadExecutor.shutdown();
        tunnelRelayExecutor.shutdown();
        try {
            if (!threadExecutor.awaitTermination(5, TimeUnit.SECONDS)) {
                threadExecutor.shutdownNow();
            }
            if (!tunnelRelayExecutor.awaitTermination(2, TimeUnit.SECONDS)) {
                tunnelRelayExecutor.shutdownNow();
            }
        } catch (InterruptedException e) {
            threadExecutor.shutdownNow();
            tunnelRelayExecutor.shutdownNow();
            Thread.currentThread().interrupt();
        }

        System.out.println("ProxyServer stopped.");
    }

    public HttpCache getCache() {
        return cacheManager;
    }

    public long getTotalConnectionsAccepted() {
        return totalConnectionsAccepted.get();
    }
}
