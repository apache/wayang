/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.wayang.api.python.executor;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.io.DataOutputStream;
import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketException;
import java.net.SocketTimeoutException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import com.google.protobuf.ByteString;

class PythonProcessCallerTest {

    private static final byte[] SECRET = "0123456789abcdef".getBytes(StandardCharsets.US_ASCII);

    private static ServerSocket newServerSocket() throws IOException {
        return new ServerSocket(0, 1, InetAddress.getLoopbackAddress());
    }

    private static Socket connect(final ServerSocket serverSocket) throws IOException {
        final Socket socket = new Socket(InetAddress.getLoopbackAddress(), serverSocket.getLocalPort());
        socket.setSoTimeout(5000);
        return socket;
    }

    private static void sendFrame(final Socket socket, final byte[] bytes) throws IOException {
        final DataOutputStream out = new DataOutputStream(socket.getOutputStream());
        out.writeInt(bytes.length);
        out.write(bytes);
        out.flush();
    }

    /** Checks that {@code accepted} is the other end of {@code client} by sending one byte through it. */
    private static void assertConnected(final Socket accepted, final Socket client) throws IOException {
        accepted.getOutputStream().write(42);
        accepted.getOutputStream().flush();
        assertEquals(42, client.getInputStream().read());
    }

    /** Checks that the other side closed {@code socket} without sending anything. */
    private static void assertClosedWithoutData(final Socket socket) throws IOException {
        try {
            assertEquals(-1, socket.getInputStream().read());
        } catch (final SocketException e) {
            // Closing a socket with unread input resets the connection, which also means it was closed.
        }
    }

    @Test
    void acceptsConnectionThatSendsTheSecret() throws Exception {
        try (ServerSocket serverSocket = newServerSocket()) {
            final CompletableFuture<Socket> accepted = CompletableFuture.supplyAsync(() -> accept(serverSocket, 5000));
            try (Socket worker = connect(serverSocket)) {
                sendFrame(worker, SECRET);
                try (Socket socket = accepted.get(5, TimeUnit.SECONDS)) {
                    assertConnected(socket, worker);
                }
            }
        }
    }

    @Test
    void dropsConnectionsWithoutTheSecretAndWaitsForTheWorker() throws Exception {
        try (ServerSocket serverSocket = newServerSocket()) {
            final CompletableFuture<Socket> accepted = CompletableFuture.supplyAsync(() -> accept(serverSocket, 8000));

            final List<byte[]> wrongFrames = new ArrayList<>();
            wrongFrames.add("fedcba9876543210".getBytes(StandardCharsets.US_ASCII)); // wrong secret, same length
            wrongFrames.add("0123456789abcde".getBytes(StandardCharsets.US_ASCII)); // prefix of the secret
            wrongFrames.add(new byte[0]);
            for (final byte[] frame : wrongFrames) {
                try (Socket other = connect(serverSocket)) {
                    sendFrame(other, frame);
                    assertClosedWithoutData(other);
                }
            }
            try (Socket other = connect(serverSocket)) {
                // A huge length is rejected without reading or allocating that much.
                new DataOutputStream(other.getOutputStream()).writeInt(Integer.MAX_VALUE);
                assertClosedWithoutData(other);
            }
            try (Socket other = connect(serverSocket)) {
                other.shutdownOutput(); // closes before sending a secret
                assertClosedWithoutData(other);
            }
            try (Socket other = connect(serverSocket)) {
                // Connects but never sends anything: dropped after a while, so the worker can still connect.
                assertClosedWithoutData(other);
            }

            try (Socket worker = connect(serverSocket)) {
                sendFrame(worker, SECRET);
                try (Socket socket = accepted.get(5, TimeUnit.SECONDS)) {
                    assertConnected(socket, worker);
                }
            }
        }
    }

    @Test
    void timesOutWhenNoConnectionSendsTheSecret() throws Exception {
        try (ServerSocket serverSocket = newServerSocket(); Socket other = connect(serverSocket)) {
            // `other` connects but never sends anything.
            assertThrows(SocketTimeoutException.class, () -> PythonProcessCaller.acceptWorker(serverSocket, SECRET, 500));
            assertClosedWithoutData(other);
        }
    }

    @Test
    void slowConnectionCannotOutlastTheOverallTimeout() throws Exception {
        try (ServerSocket serverSocket = newServerSocket(); Socket other = connect(serverSocket)) {
            sendSlowly(other, 300);
            final long start = System.nanoTime();
            assertThrows(SocketTimeoutException.class, () -> PythonProcessCaller.acceptWorker(serverSocket, SECRET, 500));
            final long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
            assertTrue(elapsedMillis < 1500, "acceptWorker took " + elapsedMillis + " ms with a 500 ms timeout");
        }
    }

    @Test
    void slowConnectionIsDroppedAfterTheSecretTimeout() throws Exception {
        try (ServerSocket serverSocket = newServerSocket()) {
            final long start = System.nanoTime();
            final CompletableFuture<Socket> accepted = CompletableFuture.supplyAsync(() -> accept(serverSocket, 8000));
            try (Socket other = connect(serverSocket)) {
                sendSlowly(other, 300);
                try (Socket worker = connect(serverSocket)) {
                    sendFrame(worker, SECRET);
                    try (Socket socket = accepted.get(8, TimeUnit.SECONDS)) {
                        final long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
                        assertTrue(elapsedMillis < 3500, "the worker was accepted after " + elapsedMillis + " ms");
                        assertConnected(socket, worker);
                    }
                }
            }
        }
    }

    /**
     * Sends a frame with a wrong secret of the right length one byte every {@code intervalMillis}, in the
     * background, until the frame is sent or the socket is closed.
     */
    private static void sendSlowly(final Socket socket, final int intervalMillis) {
        final byte[] wrong = "fedcba9876543210".getBytes(StandardCharsets.US_ASCII);
        final byte[] frame = ByteBuffer.allocate(4 + wrong.length).putInt(wrong.length).put(wrong).array();
        CompletableFuture.runAsync(() -> {
            try {
                for (final byte b : frame) {
                    socket.getOutputStream().write(b);
                    socket.getOutputStream().flush();
                    Thread.sleep(intervalMillis);
                }
            } catch (final IOException | InterruptedException e) {
                // The other side dropped the connection.
            }
        });
    }

    /** Runs the real worker.py through {@link PythonWorkerManager}, if python3 with numpy is available. */
    @Test
    void workerSendsTheSecret(@TempDir final Path tempDir) throws Exception {
        final Path pythonSrc = Paths.get("../../python/src").toAbsolutePath().normalize();
        final Path worker = pythonSrc.resolve("pywy/execution/worker.py");
        assumeTrue(Files.exists(worker), "worker.py not found");
        assumeTrue(pythonWithNumpy(), "python3 with numpy not available");

        final Path properties = tempDir.resolve("wayang.properties");
        Files.writeString(properties, String.join("\n",
                "wayang.api.python.path = python3",
                "wayang.api.python.worker = " + worker,
                "wayang.api.python.env.path = " + pythonSrc));
        final String previous = System.getProperty("wayang.configuration");
        System.setProperty("wayang.configuration", properties.toUri().toString());
        try {
            // base64(pickle.dumps(iter)): the identity on the partition iterator
            final ByteString udf = ByteString.copyFromUtf8("gASVFQAAAAAAAACMCGJ1aWx0aW5zlIwEaXRlcpSTlC4=");
            final List<String> output = new ArrayList<>();
            new PythonWorkerManager<String, String>(udf, List.of("a", "", "b")).execute().forEach(output::add);
            assertEquals(List.of("a", "", "b"), output);
        } finally {
            if (previous == null) {
                System.clearProperty("wayang.configuration");
            } else {
                System.setProperty("wayang.configuration", previous);
            }
        }
    }

    private static Socket accept(final ServerSocket serverSocket, final int timeoutMillis) {
        try {
            return PythonProcessCaller.acceptWorker(serverSocket, SECRET, timeoutMillis);
        } catch (final IOException e) {
            throw new RuntimeException(e);
        }
    }

    private static boolean pythonWithNumpy() {
        try {
            final Process process = new ProcessBuilder("python3", "-c", "import numpy").start();
            return process.waitFor(30, TimeUnit.SECONDS) && process.exitValue() == 0;
        } catch (final IOException e) {
            return false;
        } catch (final InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }
}
