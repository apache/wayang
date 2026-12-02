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

package org.apache.wayang.spark.operators;

import org.apache.wayang.basic.data.Record;
import org.apache.wayang.basic.function.RollUpDescriptor;
import org.apache.wayang.basic.operators.CubeOperator;
import org.apache.wayang.core.function.ReduceDescriptor;
import org.apache.wayang.core.plan.wayangplan.ExecutionOperator;
import org.apache.wayang.core.platform.ChannelInstance;
import org.apache.wayang.core.types.DataSetType;
import org.apache.wayang.spark.channels.RddChannel;
import org.apache.wayang.spark.operators.GroupingSetsFixtures.Sale;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.stream.Collectors;

import static org.apache.wayang.spark.operators.GroupingSetsFixtures.assertSameMultiset;
import static org.apache.wayang.spark.operators.GroupingSetsFixtures.mutatingSumAmounts;
import static org.apache.wayang.spark.operators.GroupingSetsFixtures.mutatingSumField2;
import static org.apache.wayang.spark.operators.GroupingSetsFixtures.product;
import static org.apache.wayang.spark.operators.GroupingSetsFixtures.region;
import static org.apache.wayang.spark.operators.GroupingSetsFixtures.rollUpSale;
import static org.apache.wayang.spark.operators.GroupingSetsFixtures.salesData;
import static org.apache.wayang.spark.operators.GroupingSetsFixtures.salesRecords;
import static org.apache.wayang.spark.operators.GroupingSetsFixtures.sumAmounts;
import static org.apache.wayang.spark.operators.GroupingSetsFixtures.sumField2;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Test suite for {@link SparkCubeOperator}.
 */
class SparkCubeOperatorTest extends SparkOperatorTestBase {

    /**
     * CUBE(region, product).
     */
    private static SparkCubeOperator<Sale> saleCube(ReduceDescriptor<Sale> reduce) {
        return new SparkCubeOperator<>(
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

    private <T> List<T> runCube(SparkCubeOperator<T> cube, List<T> input) {
        return this.runCube(cube, this.createRddChannelInstance(input));
    }

    private <T> List<T> runCube(SparkCubeOperator<T> cube, RddChannel.Instance input) {
        final RddChannel.Instance output = this.createRddChannelInstance();

        this.evaluate(cube, new ChannelInstance[]{input}, new ChannelInstance[]{output});

        return output.<T>provideRdd().collect();
    }

    @Nested
    class Generic {

        @Test
        void testIsACubeOperator() {
            final SparkCubeOperator<Sale> cube = saleCube(sumAmounts());

            assertInstanceOf(CubeOperator.class, cube);
            assertInstanceOf(SparkExecutionOperator.class, cube);
        }

        @Test
        void testCubeOverTwoDimensions() {
            final List<Sale> result = runCube(saleCube(sumAmounts()), salesData());

            assertSameMultiset(expectedSalesCube(), result);
        }

        @Test
        void testCubeOverPartitionedInput() {
            // Spread the elements of every group across partitions, so that the result depends on the shuffle.
            final RddChannel.Instance input = createRddChannelInstance();
            input.accept(getSC().parallelize(salesData(), 4), sparkExecutor);

            final List<Sale> result = runCube(saleCube(sumAmounts()), input);

            assertSameMultiset(expectedSalesCube(), result);
        }

        @Test
        void testCubeOverSingleDimension() {
            final SparkCubeOperator<Sale> cube = new SparkCubeOperator<>(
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
        void testCubeWithoutDimensionsComputesGrandTotalOnly() {
            final SparkCubeOperator<Sale> cube = new SparkCubeOperator<>(
                    Collections.emptyList(), sumAmounts(), rollUpSale(-1, -1), DataSetType.createDefault(Sale.class));

            final List<Sale> result = runCube(cube, salesData());

            assertEquals(1, result.size());
            assertEquals(25, result.get(0).amount);
        }

        @Test
        void testEmptyInputYieldsEmptyOutput() {
            final List<Sale> result = runCube(saleCube(sumAmounts()), Collections.<Sale>emptyList());

            assertTrue(result.isEmpty(), () -> "Expected empty output but got " + result);
        }

        @Test
        void testSingleInputElementAppearsOncePerGroupingSet() {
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
        void testNullValuesInDataAreNotConfusedWithRolledUpDimensions() {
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
        void testMutatingReduceFunctionDoesNotCorruptOtherGroupingSets() {
            final List<Sale> result = runCube(saleCube(mutatingSumAmounts()), salesData());

            assertSameMultiset(expectedSalesCube(), result);
        }

        @Test
        void testCopyConstructor() {
            final CubeOperator<Sale> logical = new CubeOperator<>(
                    Arrays.asList(region(), product()), sumAmounts(), rollUpSale(0, 1),
                    DataSetType.createDefault(Sale.class));

            final SparkCubeOperator<Sale> sparkCube = new SparkCubeOperator<>(logical);

            assertEquals(logical.getDimensionDescriptors(), sparkCube.getDimensionDescriptors());
            assertSame(logical.getReduceDescriptor(), sparkCube.getReduceDescriptor());
            assertSame(logical.getRollUpDescriptor(), sparkCube.getRollUpDescriptor());
            assertEquals(logical.getGroupingSets(), sparkCube.getGroupingSets());
            assertEquals(logical.getType(), sparkCube.getType());
        }

        @Test
        void testCreateCopy() {
            final SparkCubeOperator<Sale> cube = saleCube(sumAmounts());

            final ExecutionOperator copy = cube.copy();

            assertNotSame(cube, copy);
            assertInstanceOf(SparkCubeOperator.class, copy);
            final SparkCubeOperator<?> sparkCopy = (SparkCubeOperator<?>) copy;
            assertEquals(cube.getDimensionDescriptors(), sparkCopy.getDimensionDescriptors());
            assertSame(cube.getRollUpDescriptor(), sparkCopy.getRollUpDescriptor());
            assertEquals(cube.getGroupingSets(), sparkCopy.getGroupingSets());
        }

        @Test
        void testSupportedChannels() {
            final SparkCubeOperator<Sale> cube = saleCube(sumAmounts());

            assertEquals(Arrays.asList(RddChannel.UNCACHED_DESCRIPTOR, RddChannel.CACHED_DESCRIPTOR),
                    cube.getSupportedInputChannels(0));
            assertEquals(Collections.singletonList(RddChannel.UNCACHED_DESCRIPTOR),
                    cube.getSupportedOutputChannels(0));
        }

        @Test
        void testIsLazy() {
            assertFalse(saleCube(sumAmounts()).containsAction());
        }

        @Test
        void testLoadProfileEstimatorIsConfigured() {
            final SparkCubeOperator<Sale> cube = saleCube(sumAmounts());

            assertEquals("wayang.spark.cube.load", cube.getLoadProfileEstimatorConfigurationKey());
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
        void testCubeOverTwoFields() {
            final SparkCubeOperator<Record> cube =
                    new SparkCubeOperator<>(CubeOperator.forRecords(new int[]{0, 1}, sumField2()));

            assertSameMultiset(expectedRecordCube(), runCube(cube, salesRecords()));
        }

        @Test
        void testCubeOverNonAdjacentFields() {
            final SparkCubeOperator<Record> cube = new SparkCubeOperator<>(CubeOperator.forRecords(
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
        void testMutatingReduceFunction() {
            final SparkCubeOperator<Record> cube =
                    new SparkCubeOperator<>(CubeOperator.forRecords(new int[]{0, 1}, mutatingSumField2()));

            assertSameMultiset(expectedRecordCube(), runCube(cube, salesRecords()));
        }
    }
}
