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
}
