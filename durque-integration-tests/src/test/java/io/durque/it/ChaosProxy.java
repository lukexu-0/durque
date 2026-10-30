package io.durque.it;

import static java.util.concurrent.TimeUnit.SECONDS;

import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketException;
import java.net.URI;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicReference;

/** A loopback TCP link that can sever current sessions and reject reconnects. */
final class ChaosProxy implements AutoCloseable {
    private final ServerSocket listener;
    private final URI database;
    private final InetSocketAddress upstream;
    private final ExecutorService io = Executors.newVirtualThreadPerTaskExecutor();
    private final AtomicReference<IOException> failure = new AtomicReference<>();
    private final Set<Socket> sockets = new HashSet<>();
    private boolean partitioned;

    ChaosProxy(String jdbcUrl) throws IOException {
        database = URI.create(jdbcUrl.substring("jdbc:".length()));
        upstream = new InetSocketAddress(database.getHost(), database.getPort());
        listener = new ServerSocket(0, 50, InetAddress.getByName("127.0.0.1"));
        io.execute(this::accept);
    }

    String jdbcUrl() {
        return "jdbc:postgresql://127.0.0.1:" + listener.getLocalPort() + database.getRawPath();
    }

    private void accept() {
        try {
            while (!listener.isClosed()) {
                connect(listener.accept());
            }
        } catch (IOException e) {
            if (!listener.isClosed()) {
                failure.compareAndSet(null, e);
            }
        }
    }

    private synchronized void connect(Socket client) throws IOException {
        if (partitioned) {
            client.close();
            return;
        }
        var server = new Socket();
        sockets.add(client);
        sockets.add(server);
        server.connect(upstream, 3000);
        io.execute(() -> relay(client, server));
        io.execute(() -> relay(server, client));
    }

    private void relay(Socket from, Socket to) {
        try (from;
                to) {
            from.getInputStream().transferTo(to.getOutputStream());
        } catch (SocketException expected) {
            // The other direction closes both ends on EOF, as does an injected partition.
        } catch (IOException e) {
            failure.compareAndSet(null, e);
        } finally {
            synchronized (this) {
                sockets.remove(from);
                sockets.remove(to);
            }
        }
    }

    synchronized void partition() throws IOException {
        partitioned = true;
        for (Socket socket : sockets) {
            socket.close();
        }
    }

    synchronized void heal() {
        partitioned = false;
    }

    @Override
    public void close() throws IOException {
        try {
            listener.close();
            partition();
        } finally {
            io.shutdown();
            try {
                if (!io.awaitTermination(5, SECONDS)) {
                    io.shutdownNow();
                    throw new IOException("TCP relay failed to stop");
                }
            } catch (InterruptedException e) {
                io.shutdownNow();
                Thread.currentThread().interrupt();
                throw new IOException("Interrupted stopping TCP relay", e);
            }
        }
        IOException error = failure.get();
        if (error != null) {
            throw error;
        }
    }
}
