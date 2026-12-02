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
import org.apache.wayang.basic.operators.RollupOperator;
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
 * Test suite for {@link SparkRollupOperator}.
 */
class SparkRollupOperatorTest extends SparkOperatorTestBase {

    /**
     * ROLLUP(region, product).
     */
    private static SparkRollupOperator<Sale> regionProductRollup(ReduceDescriptor<Sale> reduce) {
        return new SparkRollupOperator<>(
                Arrays.asList(region(), product()), reduce, rollUpSale(0, 1), DataSetType.createDefault(Sale.class));
    }

    private static List<Sale> expectedRegionProductRollup() {
        return Arrays.asList(
                // GROUP BY region, product
                new Sale("EU", "apple", 10),
                new Sale("EU", "pear", 5),
                new Sale("US", "apple", 10),
                // GROUP BY region
                new Sale("EU", null, 15),
                new Sale("US", null, 10),
                // grand total
                new Sale(null, null, 25)
        );
    }

    private <T> List<T> runRollup(SparkRollupOperator<T> rollup, List<T> input) {
        return this.runRollup(rollup, this.createRddChannelInstance(input));
    }

    private <T> List<T> runRollup(SparkRollupOperator<T> rollup, RddChannel.Instance input) {
        final RddChannel.Instance output = this.createRddChannelInstance();

        this.evaluate(rollup, new ChannelInstance[]{input}, new ChannelInstance[]{output});

        return output.<T>provideRdd().collect();
    }

    @Nested
    class Generic {

        @Test
        void testIsARollupOperator() {
            final SparkRollupOperator<Sale> rollup = regionProductRollup(sumAmounts());

            assertInstanceOf(RollupOperator.class, rollup);
            assertInstanceOf(SparkExecutionOperator.class, rollup);
        }

        @Test
        void testRollupOverTwoDimensions() {
            final List<Sale> result = runRollup(regionProductRollup(sumAmounts()), salesData());

            assertSameMultiset(expectedRegionProductRollup(), result);
        }

        @Test
        void testRollupOverPartitionedInput() {
            // Spread the elements of every group across partitions, so that the result depends on the shuffle.
            final RddChannel.Instance input = createRddChannelInstance();
            input.accept(getSC().parallelize(salesData(), 4), sparkExecutor);

            final List<Sale> result = runRollup(regionProductRollup(sumAmounts()), input);

            assertSameMultiset(expectedRegionProductRollup(), result);
        }

        @Test
        void testDimensionOrderMatters() {
            // ROLLUP(product, region) subtotals per product rather than per region.
            final SparkRollupOperator<Sale> rollup = new SparkRollupOperator<>(
                    Arrays.asList(product(), region()), sumAmounts(), rollUpSale(1, 0),
                    DataSetType.createDefault(Sale.class));

            final List<Sale> result = runRollup(rollup, salesData());

            assertSameMultiset(Arrays.asList(
                    // GROUP BY product, region
                    new Sale("EU", "apple", 10),
                    new Sale("EU", "pear", 5),
                    new Sale("US", "apple", 10),
                    // GROUP BY product
                    new Sale(null, "apple", 20),
                    new Sale(null, "pear", 5),
                    // grand total
                    new Sale(null, null, 25)
            ), result);
        }

        @Test
        void testRollupWithoutDimensionsComputesGrandTotalOnly() {
            final SparkRollupOperator<Sale> rollup = new SparkRollupOperator<>(
                    Collections.emptyList(), sumAmounts(), rollUpSale(-1, -1), DataSetType.createDefault(Sale.class));

            final List<Sale> result = runRollup(rollup, salesData());

            assertEquals(1, result.size());
            assertEquals(25, result.get(0).amount);
        }

        @Test
        void testEmptyInputYieldsEmptyOutput() {
            final List<Sale> result = runRollup(regionProductRollup(sumAmounts()), Collections.<Sale>emptyList());

            assertTrue(result.isEmpty(), () -> "Expected empty output but got " + result);
        }

        @Test
        void testSingleInputElementAppearsOncePerGroupingSet() {
            final List<Sale> result = runRollup(regionProductRollup(sumAmounts()),
                    Collections.singletonList(new Sale("EU", "apple", 10)));

            assertSameMultiset(Arrays.asList(
                    new Sale("EU", "apple", 10),
                    new Sale("EU", null, 10),
                    new Sale(null, null, 10)
            ), result);
        }

        @Test
        void testNullValuesInDataAreNotConfusedWithRolledUpDimensions() {
            final List<Sale> result = runRollup(regionProductRollup(sumAmounts()), Arrays.asList(
                    new Sale("EU", null, 4),
                    new Sale("EU", "pear", 1)
            ));

            assertSameMultiset(Arrays.asList(
                    // GROUP BY region, product
                    new Sale("EU", null, 4),
                    new Sale("EU", "pear", 1),
                    // GROUP BY region
                    new Sale("EU", null, 5),
                    // grand total
                    new Sale(null, null, 5)
            ), result);
        }

        @Test
        void testMutatingReduceFunctionDoesNotCorruptOtherGroupingSets() {
            final List<Sale> result = runRollup(regionProductRollup(mutatingSumAmounts()), salesData());

            assertSameMultiset(expectedRegionProductRollup(), result);
        }

        @Test
        void testCopyConstructor() {
            final RollupOperator<Sale> logical = new RollupOperator<>(
                    Arrays.asList(region(), product()), sumAmounts(), rollUpSale(0, 1),
                    DataSetType.createDefault(Sale.class));

            final SparkRollupOperator<Sale> sparkRollup = new SparkRollupOperator<>(logical);

            assertEquals(logical.getDimensionDescriptors(), sparkRollup.getDimensionDescriptors());
            assertSame(logical.getReduceDescriptor(), sparkRollup.getReduceDescriptor());
            assertSame(logical.getRollUpDescriptor(), sparkRollup.getRollUpDescriptor());
            assertEquals(logical.getGroupingSets(), sparkRollup.getGroupingSets());
            assertEquals(logical.getType(), sparkRollup.getType());
        }

        @Test
        void testCreateCopy() {
            final SparkRollupOperator<Sale> rollup = regionProductRollup(sumAmounts());

            final ExecutionOperator copy = rollup.copy();

            assertNotSame(rollup, copy);
            assertInstanceOf(SparkRollupOperator.class, copy);
            final SparkRollupOperator<?> sparkCopy = (SparkRollupOperator<?>) copy;
            assertEquals(rollup.getDimensionDescriptors(), sparkCopy.getDimensionDescriptors());
            assertSame(rollup.getRollUpDescriptor(), sparkCopy.getRollUpDescriptor());
            assertEquals(rollup.getGroupingSets(), sparkCopy.getGroupingSets());
        }

        @Test
        void testSupportedChannels() {
            final SparkRollupOperator<Sale> rollup = regionProductRollup(sumAmounts());

            assertEquals(Arrays.asList(RddChannel.UNCACHED_DESCRIPTOR, RddChannel.CACHED_DESCRIPTOR),
                    rollup.getSupportedInputChannels(0));
            assertEquals(Collections.singletonList(RddChannel.UNCACHED_DESCRIPTOR),
                    rollup.getSupportedOutputChannels(0));
        }

        @Test
        void testIsLazy() {
            assertFalse(regionProductRollup(sumAmounts()).containsAction());
        }

        @Test
        void testLoadProfileEstimatorIsConfigured() {
            final SparkRollupOperator<Sale> rollup = regionProductRollup(sumAmounts());

            assertEquals("wayang.spark.rollup.load", rollup.getLoadProfileEstimatorConfigurationKey());
            assertTrue(rollup.createLoadProfileEstimator(configuration).isPresent());
        }
    }

    /**
     * End-to-end tests for {@link Record}s via {@link RollupOperator#forRecords}, as used by the SQL API.
     */
    @Nested
    class Records {

        private List<Record> expectedRecordRollup() {
            return Arrays.asList(
                    new Record("EU", "apple", 10),
                    new Record("EU", "pear", 5),
                    new Record("US", "apple", 10),
                    new Record("EU", null, 15),
                    new Record("US", null, 10),
                    new Record(null, null, 25)
            );
        }

        @Test
        void testRollupOverTwoFields() {
            final SparkRollupOperator<Record> rollup =
                    new SparkRollupOperator<>(RollupOperator.forRecords(new int[]{0, 1}, sumField2()));

            assertSameMultiset(expectedRecordRollup(), runRollup(rollup, salesRecords()));
        }

        @Test
        void testMutatingReduceFunction() {
            final SparkRollupOperator<Record> rollup =
                    new SparkRollupOperator<>(RollupOperator.forRecords(new int[]{0, 1}, mutatingSumField2()));

            assertSameMultiset(expectedRecordRollup(), runRollup(rollup, salesRecords()));
        }
    }
}
