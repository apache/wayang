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

package org.apache.wayang.java.operators;

import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.RawLocalFileSystem;

import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * A local file system for tests that counts how many files are open. Use it with URLs
 * like {@code countingfile:///path/to/file}.
 */
public class CountingLocalFileSystem extends RawLocalFileSystem {

    public static final String SCHEME = "countingfile";

    private static final AtomicInteger OPEN_FILES = new AtomicInteger();

    public static int getOpenFiles() {
        return OPEN_FILES.get();
    }

    @Override
    public String getScheme() {
        return SCHEME;
    }

    @Override
    public URI getUri() {
        return URI.create(SCHEME + ":///");
    }

    @Override
    public FSDataInputStream open(Path path, int bufferSize) throws IOException {
        FSDataInputStream in = super.open(path, bufferSize);
        OPEN_FILES.incrementAndGet();
        return new FSDataInputStream(new CountedStream(in));
    }

    /**
     * Counts the file as closed the first time the stream is closed.
     */
    private static class CountedStream extends FilterInputStream
            implements org.apache.hadoop.fs.Seekable, org.apache.hadoop.fs.PositionedReadable {

        private final FSDataInputStream in;
        private boolean closed = false;

        CountedStream(FSDataInputStream in) {
            super(in);
            this.in = in;
        }

        @Override
        public void close() throws IOException {
            if (!this.closed) {
                this.closed = true;
                OPEN_FILES.decrementAndGet();
            }
            super.close();
        }

        @Override
        public void seek(long pos) throws IOException {
            this.in.seek(pos);
        }

        @Override
        public long getPos() throws IOException {
            return this.in.getPos();
        }

        @Override
        public boolean seekToNewSource(long targetPos) throws IOException {
            return this.in.seekToNewSource(targetPos);
        }

        @Override
        public int read(long position, byte[] buffer, int offset, int length) throws IOException {
            return this.in.read(position, buffer, offset, length);
        }

        @Override
        public void readFully(long position, byte[] buffer, int offset, int length) throws IOException {
            this.in.readFully(position, buffer, offset, length);
        }

        @Override
        public void readFully(long position, byte[] buffer) throws IOException {
            this.in.readFully(position, buffer);
        }
    }
}
