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

package org.apache.wayang.flink.execution;

import org.apache.wayang.basic.data.Record;
import org.apache.wayang.basic.operators.CollectionSource;
import org.apache.wayang.basic.operators.LocalCallbackSink;
import org.apache.wayang.basic.operators.ReduceByOperator;
import org.apache.wayang.basic.operators.TextFileSink;
import org.apache.wayang.core.api.WayangContext;
import org.apache.wayang.core.function.ReduceDescriptor;
import org.apache.wayang.core.function.TransformationDescriptor;
import org.apache.wayang.core.plan.wayangplan.WayangPlan;
import org.apache.wayang.core.types.DataSetType;
import org.apache.wayang.flink.Flink;
import org.apache.wayang.java.Java;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * End-to-end tests for the {@link FlinkExecutor}: whole plans with a Flink operator are run through a
 * {@link WayangContext}.
 */
class FlinkExecutorTest {

    private static List<Record> sales() {
        return Arrays.asList(new Record("EU", 1), new Record("EU", 2), new Record("US", 3));
    }

    /**
     * Sums the amounts per region, pinned to Flink.
     */
    private static ReduceByOperator<Record, String> sumPerRegionOnFlink() {
        final ReduceByOperator<Record, String> reduceBy = new ReduceByOperator<>(
                new TransformationDescriptor<>(r -> (String) r.getField(0), Record.class, String.class),
                new ReduceDescriptor<>((a, b) -> new Record(a.getField(0), a.getInt(1) + b.getInt(1)), Record.class),
                DataSetType.createDefault(Record.class));
        reduceBy.addTargetPlatform(Flink.platform());
        return reduceBy;
    }

    private static WayangContext createContext() {
        return new WayangContext().with(Java.basicPlugin()).with(Flink.basicPlugin());
    }

    /**
     * Collecting the result of a Flink operator already runs the Flink job. Running it once more afterwards, with
     * no new data sinks, used to fail.
     */
    @Test
    void testCollectsResultOfFlinkOperator() {
        final List<Record> collector = new ArrayList<>();
        final CollectionSource<Record> source = new CollectionSource<>(sales(), Record.class);
        final ReduceByOperator<Record, String> reduceBy = sumPerRegionOnFlink();
        final LocalCallbackSink<Record> sink = LocalCallbackSink.createCollectingSink(collector, Record.class);
        source.connectTo(0, reduceBy, 0);
        reduceBy.connectTo(0, sink, 0);

        createContext().execute(new WayangPlan(sink));

        assertEquals(Set.of(new Record("EU", 3), new Record("US", 3)), new HashSet<>(collector));
        assertEquals(2, collector.size());
    }

    /**
     * Flink's file sinks are lazy, so this guards that the job still runs when nothing collects the data.
     */
    @Test
    void testWritesResultOfFlinkOperatorToTextFile(@TempDir Path tempDir) throws IOException {
        final Path target = tempDir.resolve("sums.txt");
        final CollectionSource<Record> source = new CollectionSource<>(sales(), Record.class);
        final ReduceByOperator<Record, String> reduceBy = sumPerRegionOnFlink();
        final TextFileSink<Record> sink = new TextFileSink<>(
                target.toUri().toString(), r -> r.getField(0) + "," + r.getInt(1), Record.class);
        sink.addTargetPlatform(Flink.platform());
        source.connectTo(0, reduceBy, 0);
        reduceBy.connectTo(0, sink, 0);

        createContext().execute(new WayangPlan(sink));

        assertEquals(2, readLines(target).size(), () -> "Unexpected content in " + target);
    }

    /**
     * Reads all lines from the {@code path}, which Flink writes as a directory when the parallelism exceeds 1.
     */
    private static List<String> readLines(Path path) throws IOException {
        if (!Files.isDirectory(path)) return Files.readAllLines(path);
        try (Stream<Path> files = Files.list(path)) {
            final List<String> lines = new ArrayList<>();
            for (Path file : files.filter(Files::isRegularFile).collect(Collectors.toList())) {
                lines.addAll(Files.readAllLines(file));
            }
            return lines;
        }
    }
}
