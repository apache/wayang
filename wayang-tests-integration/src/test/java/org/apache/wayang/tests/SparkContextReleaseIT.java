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

package org.apache.wayang.tests;

import org.apache.spark.SparkEnv;
import org.apache.wayang.basic.WayangBasics;
import org.apache.wayang.basic.data.Tuple2;
import org.apache.wayang.basic.operators.CollectionSource;
import org.apache.wayang.basic.operators.LocalCallbackSink;
import org.apache.wayang.basic.operators.MapOperator;
import org.apache.wayang.core.api.Configuration;
import org.apache.wayang.core.api.WayangContext;
import org.apache.wayang.core.plan.wayangplan.WayangPlan;
import org.apache.wayang.java.Java;
import org.apache.wayang.spark.Spark;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Checks that a Wayang job releases its SparkContext when it is done, so that the next job gets a fresh SparkContext
 * with its own settings.
 * <p>
 * Wayang reuses a SparkContext that is still alive and then silently ignores the Spark settings of the new job. Loops
 * used to leak the SparkContext: their loop heads produce a final output in every iteration, but only the last one is
 * consumed, so the others stay pinned down by their lineage and keep the Spark executor and its SparkContext alive.
 * <p>
 * A leak also breaks every later test in this class, so the plain job runs first as a baseline.
 */
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class SparkContextReleaseIT {

    private static final String KRYO_SERIALIZER = "org.apache.spark.serializer.KryoSerializer";

    /**
     * The serializers that the probe UDF ran with.
     */
    private static final Set<String> OBSERVED_SERIALIZERS = ConcurrentHashMap.newKeySet();

    @BeforeEach
    void clearObservedSerializers() {
        OBSERVED_SERIALIZERS.clear();
    }

    /**
     * Runs a job on Spark that asks for Kryo and asserts that it got it, i.e., that it runs on a fresh SparkContext.
     */
    private static void assertNextJobGetsFreshSparkContext() {
        final Configuration configuration = new Configuration();
        configuration.setProperty("spark.serializer", KRYO_SERIALIZER);

        final List<Integer> collector = new ArrayList<>();
        final CollectionSource<Integer> source = new CollectionSource<>(Arrays.asList(1, 2, 3), Integer.class);
        final MapOperator<Integer, Integer> probe = new MapOperator<>(i -> {
            final SparkEnv sparkEnv = SparkEnv.get();
            if (sparkEnv != null) OBSERVED_SERIALIZERS.add(sparkEnv.serializer().getClass().getName());
            return i;
        }, Integer.class, Integer.class);
        probe.addTargetPlatform(Spark.platform());
        final LocalCallbackSink<Integer> sink = LocalCallbackSink.createCollectingSink(collector, Integer.class);
        source.connectTo(0, probe, 0);
        probe.connectTo(0, sink, 0);

        new WayangContext(configuration).with(Java.basicPlugin()).with(Spark.basicPlugin())
                .execute("probe", new WayangPlan(sink));

        assertEquals(3, collector.size());
        assertEquals(Set.of(KRYO_SERIALIZER), OBSERVED_SERIALIZERS,
                "The job ran on a SparkContext of a previous job, which ignores its settings.");
    }

    @Test
    @Order(1)
    void testReleasesSparkContextAfterPlainJob() {
        final List<Integer> collector = new ArrayList<>();
        final CollectionSource<Integer> source = new CollectionSource<>(Arrays.asList(1, 2, 3), Integer.class);
        final MapOperator<Integer, Integer> increment = new MapOperator<>(i -> i + 1, Integer.class, Integer.class);
        increment.addTargetPlatform(Spark.platform());
        final LocalCallbackSink<Integer> sink = LocalCallbackSink.createCollectingSink(collector, Integer.class);
        source.connectTo(0, increment, 0);
        increment.connectTo(0, sink, 0);
        new WayangContext().with(Spark.basicPlugin()).execute("plain", new WayangPlan(sink));

        assertNextJobGetsFreshSparkContext();
    }

    @Test
    @Order(2)
    void testReleasesSparkContextAfterRepeatLoop() {
        final List<Integer> collector = new ArrayList<>();
        new WayangContext().with(Spark.basicPlugin()).execute("repeat", WayangPlans.repeat(collector, 5, 0, 10, 20));
        assertEquals(Arrays.asList(5, 15, 25), collector.stream().sorted().toList());

        assertNextJobGetsFreshSparkContext();
    }

    /**
     * This loop leaked the SparkContext in {@code SparkIntegrationIT}.
     */
    @Test
    @Order(3)
    void testReleasesSparkContextAfterPageRankLoop() {
        final List<Tuple2<Long, Long>> edges = Arrays.asList(
                new Tuple2<>(0L, 1L), new Tuple2<>(0L, 2L), new Tuple2<>(0L, 3L),
                new Tuple2<>(1L, 2L), new Tuple2<>(1L, 3L), new Tuple2<>(2L, 3L), new Tuple2<>(3L, 0L));
        final List<Tuple2<Long, Float>> pageRanks = new LinkedList<>();
        new WayangContext().with(Spark.basicPlugin()).with(WayangBasics.graphPlugin())
                .execute("page-rank", WayangPlans.pageRank(edges, pageRanks));
        assertEquals(4, pageRanks.size());

        assertNextJobGetsFreshSparkContext();
    }
}
