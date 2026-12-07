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

import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.net.URL;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.Map;

import org.apache.wayang.core.api.Configuration;
import org.apache.wayang.core.api.exception.WayangException;
import org.apache.wayang.core.util.ReflectionUtils;

public class PythonProcessCaller {

    /** Environment variable that passes the worker its secret, see {@link #acceptWorker}. */
    static final String SECRET_ENV = "PYTHON_WORKER_FACTORY_SECRET";

    private static final int CONNECT_TIMEOUT_MILLIS = 10000;

    /** The worker sends the secret right after connecting, so a connection that takes longer is dropped. */
    private static final int SECRET_TIMEOUT_MILLIS = 2000;

    private final Process process;
    private final Socket socket;
    private final ServerSocket serverSocket;
    private boolean ready;

    // TODO How to get the config
    private final Configuration configuration;

    public PythonProcessCaller() {

        // TODO create documentation to how to the configuration in the code
        this.configuration = createConfiguration();
        this.ready = false;
        final byte[] addr = new byte[4];
        addr[0] = 127;
        addr[1] = 0;
        addr[2] = 0;
        addr[3] = 1;
        final String secret = newSecret();

        try {
            /* TODO should NOT be assigned an specific port, set port as 0 (zero) */
            this.serverSocket = new ServerSocket(0, 1, InetAddress.getByAddress(addr));
            final ProcessBuilder pb = new ProcessBuilder(
                    Arrays.asList(
                            this.configuration.getStringProperty("wayang.api.python.path"),
                            this.configuration.getStringProperty("wayang.api.python.worker")));
            final Map<String, String> workerEnv = pb.environment();
            workerEnv.put("PYTHON_WORKER_FACTORY_PORT", String.valueOf(this.serverSocket.getLocalPort()));
            workerEnv.put(SECRET_ENV, secret);
            workerEnv.put("PYTHONPATH", this.configuration.getStringProperty("wayang.api.python.env.path"));

            // Redirect worker stdout and stderr
            pb.redirectOutput(ProcessBuilder.Redirect.INHERIT);
            pb.redirectError(ProcessBuilder.Redirect.INHERIT);

            this.process = pb.start();

        } catch (final Exception e) {
            final String msg = String.format(
                    "Python worker failed with config %s, using python path %s, using worker %s, using env %s", configuration,
                    this.configuration.getStringProperty("wayang.api.python.path", "<unset>"),
                    this.configuration.getStringProperty("wayang.api.python.worker", "<unset>"),
                    this.configuration.getStringProperty("wayang.api.python.env.path", "<unset>"));
            throw new WayangException(msg, e);
        }

        try {
            // Wait for the worker to connect to our socket. No other connection is needed after that.
            this.socket = acceptWorker(this.serverSocket, secret.getBytes(StandardCharsets.US_ASCII),
                    CONNECT_TIMEOUT_MILLIS);
            this.serverSocket.close();

            if (socket.isConnected())
                this.ready = true;
        } catch (final Exception e) {
            final String msg = String.format(
                    "Python worker failed to connect back, with config %s, using python path %s, using worker %s, using env %s",
                    configuration,
                    this.configuration.getStringProperty("wayang.api.python.path", "<unset>"),
                    this.configuration.getStringProperty("wayang.api.python.worker", "<unset>"),
                    this.configuration.getStringProperty("wayang.api.python.env.path", "<unset>"));
            throw new WayangException(msg, e);
        }
    }

    private static String newSecret() {
        final byte[] bytes = new byte[32];
        new SecureRandom().nextBytes(bytes);
        return HexFormat.of().formatHex(bytes);
    }

    /**
     * Accepts connections until one sends {@code secret} as its first frame (length, then bytes), or until
     * {@code timeoutMillis} runs out. Only the worker started by this caller gets the secret, in its
     * environment.
     */
    static Socket acceptWorker(final ServerSocket serverSocket, final byte[] secret, final int timeoutMillis)
            throws IOException {
        final long deadline = System.currentTimeMillis() + timeoutMillis;
        while (true) {
            final long remaining = deadline - System.currentTimeMillis();
            if (remaining <= 0) {
                throw new SocketTimeoutException(
                        "No Python worker sent the expected secret within " + timeoutMillis + " ms.");
            }
            serverSocket.setSoTimeout((int) remaining);
            final Socket socket = serverSocket.accept();
            final long secretDeadline = Math.min(deadline, System.currentTimeMillis() + SECRET_TIMEOUT_MILLIS);
            try {
                if (sentSecret(socket, secret, secretDeadline)) {
                    socket.setSoTimeout(0);
                    return socket;
                }
            } catch (final IOException e) {
                // A connection that fails or stalls before sending the secret is dropped as well.
            }
            socket.close();
        }
    }

    private static boolean sentSecret(final Socket socket, final byte[] secret, final long deadline)
            throws IOException {
        final byte[] length = new byte[4];
        readFully(socket, length, deadline);
        if (ByteBuffer.wrap(length).getInt() != secret.length) {
            return false;
        }
        final byte[] received = new byte[secret.length];
        readFully(socket, received, deadline);
        return MessageDigest.isEqual(received, secret);
    }

    /**
     * Reads {@code buffer.length} bytes, or throws once {@code deadline} has passed. The socket timeout
     * applies to each read, so it is set to the remaining time before every read.
     */
    private static void readFully(final Socket socket, final byte[] buffer, final long deadline) throws IOException {
        final InputStream in = socket.getInputStream();
        int offset = 0;
        while (offset < buffer.length) {
            final long remaining = deadline - System.currentTimeMillis();
            if (remaining <= 0) {
                throw new SocketTimeoutException("The connection did not send the secret in time.");
            }
            socket.setSoTimeout((int) remaining);
            final int read = in.read(buffer, offset, buffer.length - offset);
            if (read < 0) {
                throw new EOFException();
            }
            offset += read;
        }
    }

    private static Configuration createConfiguration() {
        final Configuration configuration = new Configuration((String) null);
        final URL pythonDefaults = ReflectionUtils.getResourceURL("wayang-api-python-defaults.properties");
        if (pythonDefaults != null) {
            try (InputStream inputStream = pythonDefaults.openStream()) {
                configuration.load(inputStream);
            } catch (IOException e) {
                throw new WayangException("Could not load Python API defaults.", e);
            }
        }
        final String configurationFileUrl = System.getProperty("wayang.configuration");
        if (configurationFileUrl != null) {
            configuration.load(configurationFileUrl);
        }
        return configuration;
    }

    public Process getProcess() {
        return process;
    }

    public Socket getSocket() {
        return socket;
    }

    public boolean isReady() {
        return ready;
    }

    public void close() {
        try {
            this.process.destroy();
            this.socket.close();
            this.serverSocket.close();
        } catch (final IOException e) {
            e.printStackTrace();
        }
    }
}
