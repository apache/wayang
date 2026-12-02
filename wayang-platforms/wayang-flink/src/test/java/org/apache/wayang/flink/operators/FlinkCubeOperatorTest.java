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

import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.wayang.basic.data.GroupingKey;
import org.apache.wayang.basic.data.Record;
import org.apache.wayang.basic.function.RollUpDescriptor;
import org.apache.wayang.basic.operators.CubeOperator;
import org.apache.wayang.core.function.ReduceDescriptor;
import org.apache.wayang.core.plan.wayangplan.ExecutionOperator;
import org.apache.wayang.core.platform.ChannelInstance;
import org.apache.wayang.core.types.DataSetType;
import org.apache.wayang.flink.channels.DataSetChannel;
import org.apache.wayang.flink.operators.GroupingSetsFixtures.Sale;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

import static org.apache.wayang.flink.operators.GroupingSetsFixtures.assertSameMultiset;
import static org.apache.wayang.flink.operators.GroupingSetsFixtures.mutatingSumAmounts;
import static org.apache.wayang.flink.operators.GroupingSetsFixtures.mutatingSumField2;
import static org.apache.wayang.flink.operators.GroupingSetsFixtures.product;
import static org.apache.wayang.flink.operators.GroupingSetsFixtures.region;
import static org.apache.wayang.flink.operators.GroupingSetsFixtures.rollUpSale;
import static org.apache.wayang.flink.operators.GroupingSetsFixtures.salesData;
import static org.apache.wayang.flink.operators.GroupingSetsFixtures.salesRecords;
import static org.apache.wayang.flink.operators.GroupingSetsFixtures.sumAmounts;
import static org.apache.wayang.flink.operators.GroupingSetsFixtures.sumField2;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Test suite for {@link FlinkCubeOperator}.
 */
class FlinkCubeOperatorTest extends FlinkOperatorTestBase {

    /**
     * CUBE(region, product).
     */
    private static FlinkCubeOperator<Sale> saleCube(ReduceDescriptor<Sale> reduce) {
        return new FlinkCubeOperator<>(
                Arrays.asList(region(), product()), reduce, rollUpSale(0, 1), DataSetType.createDefault(Sale.class));
    }

    private static List<Sale> expectedSalesCube() {
        return Arrays.asList(
                // GROUP BY region, product
                new Sale("EU", "apple", 10),
                new Sale("EU", "pear", 5),
                new Sale("US", "apple", 10),
                // GROUP BY region
                new Sale("EU", null, 15),
                new Sale("US", null, 10),
                // GROUP BY product
                new Sale(null, "apple", 20),
                new Sale(null, "pear", 5),
                // grand total
                new Sale(null, null, 25)
        );
    }

    private <T> List<T> runCube(FlinkCubeOperator<T> cube, List<T> input) throws Exception {
        return this.runCube(cube, this.createDataSetChannelInstance(input));
    }

    private <T> List<T> runCube(FlinkCubeOperator<T> cube, DataSetChannel.Instance input) throws Exception {
        final DataSetChannel.Instance output = this.createDataSetChannelInstance();

        this.evaluate(cube, new ChannelInstance[]{input}, new ChannelInstance[]{output});

        return output.<T>provideDataSet().collect();
    }

    @Nested
    class Generic {

        @Test
        void testIsACubeOperator() {
            final FlinkCubeOperator<Sale> cube = saleCube(sumAmounts());

            assertInstanceOf(CubeOperator.class, cube);
            assertInstanceOf(FlinkExecutionOperator.class, cube);
        }

        @Test
        void testCubeOverTwoDimensions() throws Exception {
            final List<Sale> result = runCube(saleCube(sumAmounts()), salesData());

            assertSameMultiset(expectedSalesCube(), result);
        }

        @Test
        void testCubeOverSingleDimension() throws Exception {
            final FlinkCubeOperator<Sale> cube = new FlinkCubeOperator<>(
                    Collections.singletonList(region()),
                    sumAmounts(),
                    new RollUpDescriptor<>((sale, rolledUp) ->
                            new Sale(rolledUp.contains(0) ? null : sale.region, sale.product, sale.amount),
                            Sale.class),
                    DataSetType.createDefault(Sale.class));

            final List<Sale> result = runCube(cube, salesData());

            // The product is not a dimension: its value is taken from whichever element the reduce function keeps,
            // so we only check the region and the aggregate.
            final List<List<Object>> projected = result.stream()
                    .map(s -> Arrays.<Object>asList(s.region, s.amount))
                    .collect(Collectors.toList());
            assertSameMultiset(Arrays.asList(
                    Arrays.<Object>asList("EU", 15),
                    Arrays.<Object>asList("US", 10),
                    Arrays.<Object>asList(null, 25)
            ), projected);
        }

        @Test
        void testCubeWithoutDimensionsComputesGrandTotalOnly() throws Exception {
            final FlinkCubeOperator<Sale> cube = new FlinkCubeOperator<>(
                    Collections.emptyList(), sumAmounts(), rollUpSale(-1, -1), DataSetType.createDefault(Sale.class));

            final List<Sale> result = runCube(cube, salesData());

            assertEquals(1, result.size());
            assertEquals(25, result.get(0).amount);
        }

        @Test
        void testEmptyInputYieldsEmptyOutput() throws Exception {
            // Flink cannot infer the type of an empty collection, so we provide it explicitly.
            final DataSetChannel.Instance input = createDataSetChannelInstance();
            input.accept(getEnv().fromCollection(Collections.<Sale>emptyList(), TypeInformation.of(Sale.class)),
                    flinkExecutor);

            final List<Sale> result = runCube(saleCube(sumAmounts()), input);

            assertTrue(result.isEmpty(), () -> "Expected empty output but got " + result);
        }

        @Test
        void testSingleInputElementAppearsOncePerGroupingSet() throws Exception {
            final List<Sale> result = runCube(saleCube(sumAmounts()),
                    Collections.singletonList(new Sale("EU", "apple", 10)));

            assertSameMultiset(Arrays.asList(
                    new Sale("EU", "apple", 10),
                    new Sale("EU", null, 10),
                    new Sale(null, "apple", 10),
                    new Sale(null, null, 10)
            ), result);
        }

        @Test
        void testNullValuesInDataAreNotConfusedWithRolledUpDimensions() throws Exception {
            // A genuine null in a dimension must form its own group in each grouping set and must not be merged
            // with the elements of a coarser grouping set, even though both look the same in the output.
            final List<Sale> result = runCube(saleCube(sumAmounts()), Arrays.asList(
                    new Sale("EU", null, 4),
                    new Sale("EU", "pear", 1)
            ));

            assertSameMultiset(Arrays.asList(
                    // GROUP BY region, product
                    new Sale("EU", null, 4),
                    new Sale("EU", "pear", 1),
                    // GROUP BY region
                    new Sale("EU", null, 5),
                    // GROUP BY product
                    new Sale(null, null, 4),
                    new Sale(null, "pear", 1),
                    // grand total
                    new Sale(null, null, 5)
            ), result);
        }

        @Test
        void testGroupsWithCollidingHashCodesAreNotMerged() throws Exception {
            // The Flink implementation groups by the hash code of the grouping keys, so distinct keys with the same
            // hash code end up in the same Flink group and must still be told apart.
            assertEquals("Aa".hashCode(), "BB".hashCode());
            assertEquals(
                    new GroupingKey(Set.of(0, 1), Arrays.asList("Aa", "x")).hashCode(),
                    new GroupingKey(Set.of(0, 1), Arrays.asList("BB", "x")).hashCode());

            final List<Sale> result = runCube(saleCube(sumAmounts()), Arrays.asList(
                    new Sale("Aa", "x", 1),
                    new Sale("BB", "x", 2)
            ));

            assertSameMultiset(Arrays.asList(
                    // GROUP BY region, product
                    new Sale("Aa", "x", 1),
                    new Sale("BB", "x", 2),
                    // GROUP BY region
                    new Sale("Aa", null, 1),
                    new Sale("BB", null, 2),
                    // GROUP BY product
                    new Sale(null, "x", 3),
                    // grand total
                    new Sale(null, null, 3)
            ), result);
        }

        @Test
        void testMutatingReduceFunctionDoesNotCorruptOtherGroupingSets() throws Exception {
            final List<Sale> result = runCube(saleCube(mutatingSumAmounts()), salesData());

            assertSameMultiset(expectedSalesCube(), result);
        }


        @Test
        void testCopyConstructor() {
            final CubeOperator<Sale> logical = new CubeOperator<>(
                    Arrays.asList(region(), product()), sumAmounts(), rollUpSale(0, 1),
                    DataSetType.createDefault(Sale.class));

            final FlinkCubeOperator<Sale> flinkCube = new FlinkCubeOperator<>(logical);

            assertEquals(logical.getDimensionDescriptors(), flinkCube.getDimensionDescriptors());
            assertSame(logical.getReduceDescriptor(), flinkCube.getReduceDescriptor());
            assertSame(logical.getRollUpDescriptor(), flinkCube.getRollUpDescriptor());
            assertEquals(logical.getGroupingSets(), flinkCube.getGroupingSets());
            assertEquals(logical.getType(), flinkCube.getType());
        }

        @Test
        void testCreateCopy() {
            final FlinkCubeOperator<Sale> cube = saleCube(sumAmounts());

            final ExecutionOperator copy = cube.copy();

            assertNotSame(cube, copy);
            assertInstanceOf(FlinkCubeOperator.class, copy);
            final FlinkCubeOperator<?> flinkCopy = (FlinkCubeOperator<?>) copy;
            assertEquals(cube.getDimensionDescriptors(), flinkCopy.getDimensionDescriptors());
            assertSame(cube.getRollUpDescriptor(), flinkCopy.getRollUpDescriptor());
            assertEquals(cube.getGroupingSets(), flinkCopy.getGroupingSets());
        }

        @Test
        void testSupportedChannels() {
            final FlinkCubeOperator<Sale> cube = saleCube(sumAmounts());

            assertEquals(Arrays.asList(DataSetChannel.DESCRIPTOR, DataSetChannel.DESCRIPTOR_MANY),
                    cube.getSupportedInputChannels(0));
            assertEquals(Collections.singletonList(DataSetChannel.DESCRIPTOR),
                    cube.getSupportedOutputChannels(0));
        }

        @Test
        void testIsLazy() {
            assertFalse(saleCube(sumAmounts()).containsAction());
        }

        @Test
        void testLoadProfileEstimatorIsConfigured() {
            final FlinkCubeOperator<Sale> cube = saleCube(sumAmounts());

            assertEquals("wayang.flink.cube.load", cube.getLoadProfileEstimatorConfigurationKey());
            assertTrue(cube.createLoadProfileEstimator(configuration).isPresent());
        }
    }

    /**
     * End-to-end tests for {@link Record}s via {@link CubeOperator#forRecords}, as used by the SQL API.
     */
    @Nested
    class Records {

        private List<Record> expectedRecordCube() {
            return Arrays.asList(
                    new Record("EU", "apple", 10),
                    new Record("EU", "pear", 5),
                    new Record("US", "apple", 10),
                    new Record("EU", null, 15),
                    new Record("US", null, 10),
                    new Record(null, "apple", 20),
                    new Record(null, "pear", 5),
                    new Record(null, null, 25)
            );
        }

        @Test
        void testCubeOverTwoFields() throws Exception {
            final FlinkCubeOperator<Record> cube =
                    new FlinkCubeOperator<>(CubeOperator.forRecords(new int[]{0, 1}, sumField2()));

            assertSameMultiset(expectedRecordCube(), runCube(cube, salesRecords()));
        }

        @Test
        void testCubeOverNonAdjacentFields() throws Exception {
            final FlinkCubeOperator<Record> cube = new FlinkCubeOperator<>(CubeOperator.forRecords(
                    new int[]{0, 2},
                    (r1, r2) -> new Record(r1.getField(0), r1.getField(1), r1.getField(2), r1.getInt(3) + r2.getInt(3))));

            final List<Record> result = runCube(cube, Arrays.asList(
                    new Record("EU", "x", 2024, 1),
                    new Record("EU", "x", 2025, 2),
                    new Record("US", "x", 2024, 4)
            ));

            assertSameMultiset(Arrays.asList(
                    new Record("EU", "x", 2024, 1),
                    new Record("EU", "x", 2025, 2),
                    new Record("US", "x", 2024, 4),
                    new Record("EU", "x", null, 3),
                    new Record("US", "x", null, 4),
                    new Record(null, "x", 2024, 5),
                    new Record(null, "x", 2025, 2),
                    new Record(null, "x", null, 7)
            ), result);
        }

        @Test
        void testMutatingReduceFunction() throws Exception {
            final FlinkCubeOperator<Record> cube =
                    new FlinkCubeOperator<>(CubeOperator.forRecords(new int[]{0, 1}, mutatingSumField2()));

            assertSameMultiset(expectedRecordCube(), runCube(cube, salesRecords()));
        }
    }
}
