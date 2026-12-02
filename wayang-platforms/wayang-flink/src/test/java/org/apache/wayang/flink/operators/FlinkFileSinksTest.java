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

package org.apache.wayang.flink.operators;

import org.apache.wayang.core.function.TransformationDescriptor;
import org.apache.wayang.core.platform.ChannelInstance;
import org.apache.wayang.core.types.DataSetType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Test suite for the Flink file sinks.
 * <p>
 * Flink only registers file sinks lazily. A sink models an eager execution, so it must run the Flink job itself
 * instead of relying on the {@link org.apache.wayang.flink.execution.FlinkExecutor} to do so.
 */
class FlinkFileSinksTest extends FlinkOperatorTestBase {

    private static final List<String> LINES = Arrays.asList("one", "two", "three", "four", "five");

    /**
     * Reads all lines from the {@code path}, which Flink writes as a directory when the parallelism exceeds 1.
     */
    private static List<String> readLines(Path path) throws IOException {
        if (!Files.isDirectory(path)) return Files.readAllLines(path);
        try (Stream<Path> files = Files.list(path)) {
            return files.filter(Files::isRegularFile)
                    .flatMap(file -> {
                        try {
                            return Files.readAllLines(file).stream();
                        } catch (IOException e) {
                            throw new RuntimeException(e);
                        }
                    })
                    .collect(Collectors.toList());
        }
    }

    private static long totalSize(Path path) throws IOException {
        try (Stream<Path> files = Files.walk(path)) {
            return files.filter(Files::isRegularFile).mapToLong(file -> file.toFile().length()).sum();
        }
    }

    @Test
    void testTextFileSinkWritesOnEvaluation(@TempDir Path tempDir) throws Exception {
        final Path target = tempDir.resolve("lines.txt");
        final FlinkTextFileSink<String> sink = new FlinkTextFileSink<>(
                target.toUri().toString(), new TransformationDescriptor<>(s -> s, String.class, String.class));

        this.evaluate(sink, new ChannelInstance[]{this.createDataSetChannelInstance(LINES)}, new ChannelInstance[0]);

        assertTrue(Files.exists(target), "The text file sink did not write " + target);
        assertEquals(LINES.stream().sorted().collect(Collectors.toList()),
                readLines(target).stream().sorted().collect(Collectors.toList()));
    }

    @Test
    void testObjectFileSinkWritesOnEvaluation(@TempDir Path tempDir) throws Exception {
        final Path target = tempDir.resolve("lines.obj");
        final FlinkObjectFileSink<String> sink =
                new FlinkObjectFileSink<>(target.toUri().toString(), DataSetType.createDefault(String.class));

        this.evaluate(sink, new ChannelInstance[]{this.createDataSetChannelInstance(LINES)}, new ChannelInstance[0]);

        assertTrue(Files.exists(target), "The object file sink did not write " + target);
        assertTrue(totalSize(target) > 0, "The object file sink wrote empty files to " + target);
    }
}
