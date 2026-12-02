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

import org.apache.wayang.basic.data.Record;
import org.apache.wayang.basic.operators.CollectionSource;
import org.apache.wayang.basic.operators.CubeOperator;
import org.apache.wayang.basic.operators.GroupingSetsOperator;
import org.apache.wayang.basic.operators.LocalCallbackSink;
import org.apache.wayang.basic.operators.RollupOperator;
import org.apache.wayang.core.api.WayangContext;
import org.apache.wayang.core.function.FunctionDescriptor;
import org.apache.wayang.core.plan.executionplan.ExecutionPlan;
import org.apache.wayang.core.plan.wayangplan.ExecutionOperator;
import org.apache.wayang.core.plan.executionplan.ExecutionTask;
import org.apache.wayang.core.plan.wayangplan.WayangPlan;
import org.apache.wayang.core.platform.Platform;
import org.apache.wayang.core.plugin.Plugin;
import org.apache.wayang.flink.Flink;
import org.apache.wayang.java.Java;
import org.apache.wayang.spark.Spark;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Runs the same ROLLUP and CUBE plans on every platform that implements them and checks that all of them
 * compute the same result.
 * <p>
 * The {@link GroupingSetsOperator} of each plan is pinned to the platform under test, so that the optimizer cannot
 * fall back to another platform. Sources and sinks may still run anywhere. Each platform is checked against
 * hand-computed results on a small data set, and against the Java platform, which serves as the reference, on a
 * larger random data set that spreads across several partitions.
 */
class GroupingSetsIntegrationIT {

    /**
     * The platforms under test.
     */
    enum TestPlatform {
        JAVA(Java::basicPlugin, Java::platform),
        FLINK(Flink::basicPlugin, Flink::platform),
        SPARK(Spark::basicPlugin, Spark::platform);

        private final Supplier<Plugin> plugin;

        private final Supplier<Platform> platform;

        TestPlatform(Supplier<Plugin> plugin, Supplier<Platform> platform) {
            this.plugin = plugin;
            this.platform = platform;
        }

        Platform platform() {
            return this.platform.get();
        }

        WayangContext createContext() {
            // The Java plugin is always present so that sources and sinks can run there, as in a typical setup.
            return new WayangContext().with(Java.basicPlugin()).with(this.plugin.get());
        }
    }

    /**
     * Large sales records: {@code (region, product, year, amount)}.
     */
    private static final int REGION = 0, PRODUCT = 1, YEAR = 2, AMOUNT = 3;

    private static final FunctionDescriptor.SerializableBinaryOperator<Record> SUM_AMOUNTS =
            (r1, r2) -> new Record(r1.getField(REGION), r1.getField(PRODUCT), r1.getField(YEAR),
                    r1.getInt(AMOUNT) + r2.getInt(AMOUNT));

    /**
     * Small sales records: {@code (region, product, amount)}.
     */
    private static List<Record> smallSales() {
        return Arrays.asList(
                new Record("EU", "apple", 10),
                new Record("EU", "pear", 5),
                new Record("US", "apple", 7),
                new Record("US", "apple", 3),
                // A genuine null must not be confused with a rolled-up dimension.
                new Record("EU", null, 1)
        );
    }

    private static final FunctionDescriptor.SerializableBinaryOperator<Record> SUM_SMALL_AMOUNTS =
            (r1, r2) -> new Record(r1.getField(0), r1.getField(1), r1.getInt(2) + r2.getInt(2));

    /**
     * A deterministic, random data set that is large enough to be split across partitions, with a few nulls in the
     * dimensions.
     */
    private static List<Record> largeSales() {
        final Random random = new Random(42);
        final String[] regions = {"EU", "US", "APAC", "LATAM", null};
        final String[] products = {"apple", "pear", "plum", "kiwi", "fig", "lime", null};
        final List<Record> sales = new ArrayList<>();
        for (int i = 0; i < 5_000; i++) {
            sales.add(new Record(
                    regions[random.nextInt(regions.length)],
                    products[random.nextInt(products.length)],
                    2020 + random.nextInt(5),
                    random.nextInt(100)));
        }
        return sales;
    }

    /**
     * Builds the plan {@code source -> operator -> sink} with the {@code operator} pinned to the {@code platform}.
     */
    private static WayangPlan createPlan(List<Record> input,
                                         GroupingSetsOperator<Record> operator,
                                         Platform platform,
                                         Collection<Record> collector) {
        final CollectionSource<Record> source = new CollectionSource<>(input, Record.class);
        final LocalCallbackSink<Record> sink = LocalCallbackSink.createCollectingSink(collector, Record.class);
        operator.addTargetPlatform(platform);
        source.connectTo(0, operator, 0);
        operator.connectTo(0, sink, 0);
        return new WayangPlan(sink);
    }

    private static List<Record> run(TestPlatform platform,
                                    Supplier<GroupingSetsOperator<Record>> operatorFactory,
                                    List<Record> input) {
        final List<Record> collector = new ArrayList<>();
        platform.createContext().execute(
                "grouping-sets-" + platform, createPlan(input, operatorFactory.get(), platform.platform(), collector));
        return collector;
    }

    /**
     * Asserts that the optimizer executes the grouping-sets operator on the {@code platform}.
     */
    private static void assertExecutesOn(TestPlatform platform,
                                         Supplier<GroupingSetsOperator<Record>> operatorFactory,
                                         Class<?> logicalOperatorClass) {
        final ExecutionPlan executionPlan = platform.createContext().buildInitialExecutionPlan(
                "grouping-sets-plan-" + platform,
                createPlan(smallSales(), operatorFactory.get(), platform.platform(), new ArrayList<>()));

        final List<ExecutionOperator> groupingSetsOperators = executionPlan.collectAllTasks().stream()
                .map(ExecutionTask::getOperator)
                .filter(logicalOperatorClass::isInstance)
                .collect(Collectors.toList());
        assertFalse(groupingSetsOperators.isEmpty(),
                () -> "No " + logicalOperatorClass.getSimpleName() + " in the execution plan:\n"
                        + executionPlan.toExtensiveString());
        for (ExecutionOperator operator : groupingSetsOperators) {
            assertEquals(platform.platform(), operator.getPlatform(), () -> operator + " runs on the wrong platform.");
        }
    }

    /**
     * Compares two collections as multisets, i.e., ignoring order but respecting duplicates.
     */
    private static void assertSameMultiset(Collection<Record> expected, Collection<Record> actual, String message) {
        assertEquals(counts(expected), counts(actual), message);
    }

    private static Map<Record, Long> counts(Collection<Record> records) {
        return records.stream().collect(Collectors.groupingBy(Function.identity(), HashMap::new, Collectors.counting()));
    }

    @Nested
    class Rollup {

        /**
         * ROLLUP(region, product).
         */
        private GroupingSetsOperator<Record> rollup() {
            return RollupOperator.forRecords(new int[]{0, 1}, SUM_SMALL_AMOUNTS);
        }

        /**
         * ROLLUP(region, product, year).
         */
        private GroupingSetsOperator<Record> threeDimensionalRollup() {
            return RollupOperator.forRecords(new int[]{REGION, PRODUCT, YEAR}, SUM_AMOUNTS);
        }

        @ParameterizedTest
        @EnumSource(TestPlatform.class)
        void testExecutesOnPlatform(TestPlatform platform) {
            assertExecutesOn(platform, this::rollup, RollupOperator.class);
        }

        @ParameterizedTest
        @EnumSource(TestPlatform.class)
        void testComputesExpectedResult(TestPlatform platform) {
            final List<Record> result = run(platform, this::rollup, smallSales());

            assertSameMultiset(Arrays.asList(
                    // GROUP BY region, product
                    new Record("EU", "apple", 10),
                    new Record("EU", "pear", 5),
                    new Record("EU", null, 1),
                    new Record("US", "apple", 10),
                    // GROUP BY region
                    new Record("EU", null, 16),
                    new Record("US", null, 10),
                    // grand total
                    new Record(null, null, 26)
            ), result, "Wrong ROLLUP result on " + platform);
        }

        @ParameterizedTest
        @EnumSource(value = TestPlatform.class, names = "JAVA", mode = EnumSource.Mode.EXCLUDE)
        void testAgreesWithJavaPlatform(TestPlatform platform) {
            final List<Record> expected = run(TestPlatform.JAVA, this::threeDimensionalRollup, largeSales());
            final List<Record> actual = run(platform, this::threeDimensionalRollup, largeSales());

            assertTrue(expected.size() > 100, "The reference result is suspiciously small: " + expected.size());
            assertSameMultiset(expected, actual, "ROLLUP on " + platform + " disagrees with Java");
        }
    }

    @Nested
    class Cube {

        /**
         * CUBE(region, product).
         */
        private GroupingSetsOperator<Record> cube() {
            return CubeOperator.forRecords(new int[]{0, 1}, SUM_SMALL_AMOUNTS);
        }

        /**
         * CUBE(region, product, year).
         */
        private GroupingSetsOperator<Record> threeDimensionalCube() {
            return CubeOperator.forRecords(new int[]{REGION, PRODUCT, YEAR}, SUM_AMOUNTS);
        }

        @ParameterizedTest
        @EnumSource(TestPlatform.class)
        void testExecutesOnPlatform(TestPlatform platform) {
            assertExecutesOn(platform, this::cube, CubeOperator.class);
        }

        @ParameterizedTest
        @EnumSource(TestPlatform.class)
        void testComputesExpectedResult(TestPlatform platform) {
            final List<Record> result = run(platform, this::cube, smallSales());

            assertSameMultiset(Arrays.asList(
                    // GROUP BY region, product
                    new Record("EU", "apple", 10),
                    new Record("EU", "pear", 5),
                    new Record("EU", null, 1),
                    new Record("US", "apple", 10),
                    // GROUP BY region
                    new Record("EU", null, 16),
                    new Record("US", null, 10),
                    // GROUP BY product
                    new Record(null, "apple", 20),
                    new Record(null, "pear", 5),
                    new Record(null, null, 1),
                    // grand total
                    new Record(null, null, 26)
            ), result, "Wrong CUBE result on " + platform);
        }

        @ParameterizedTest
        @EnumSource(value = TestPlatform.class, names = "JAVA", mode = EnumSource.Mode.EXCLUDE)
        void testAgreesWithJavaPlatform(TestPlatform platform) {
            final List<Record> expected = run(TestPlatform.JAVA, this::threeDimensionalCube, largeSales());
            final List<Record> actual = run(platform, this::threeDimensionalCube, largeSales());

            assertTrue(expected.size() > 100, "The reference result is suspiciously small: " + expected.size());
            assertSameMultiset(expected, actual, "CUBE on " + platform + " disagrees with Java");
        }
    }
}
