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

import org.apache.wayang.basic.data.Record;
import org.apache.wayang.basic.function.RollUpDescriptor;
import org.apache.wayang.basic.operators.RollupOperator;
import org.apache.wayang.core.function.ReduceDescriptor;
import org.apache.wayang.core.function.TransformationDescriptor;
import org.apache.wayang.core.plan.wayangplan.ExecutionOperator;
import org.apache.wayang.core.types.DataSetType;
import org.apache.wayang.java.channels.CollectionChannel;
import org.apache.wayang.java.channels.JavaChannelInstance;
import org.apache.wayang.java.channels.StreamChannel;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Test suite for {@link JavaRollupOperator}.
 */
class JavaRollupOperatorTest extends JavaExecutionOperatorTestBase {

    static class Sale {
        String region;
        String product;
        int amount;

        Sale(String region, String product, int amount) {
            this.region = region;
            this.product = product;
            this.amount = amount;
        }

        Sale copy() {
            return new Sale(this.region, this.product, this.amount);
        }

        @Override
        public boolean equals(Object o) {
            if (!(o instanceof Sale)) return false;
            Sale that = (Sale) o;
            return this.amount == that.amount
                    && Objects.equals(this.region, that.region)
                    && Objects.equals(this.product, that.product);
        }

        @Override
        public int hashCode() {
            return Objects.hash(this.region, this.product, this.amount);
        }

        @Override
        public String toString() {
            return String.format("Sale[%s, %s, %d]", this.region, this.product, this.amount);
        }
    }

    private static final TransformationDescriptor<Sale, ?> REGION =
            new TransformationDescriptor<>(s -> s.region, Sale.class, String.class);

    private static final TransformationDescriptor<Sale, ?> PRODUCT =
            new TransformationDescriptor<>(s -> s.product, Sale.class, String.class);

    private static ReduceDescriptor<Sale> sumAmounts() {
        return new ReduceDescriptor<>((a, b) -> new Sale(a.region, a.product, a.amount + b.amount), Sale.class);
    }

    private static ReduceDescriptor<Sale> mutatingSumAmounts() {
        return new ReduceDescriptor<>((a, b) -> {
            a.amount += b.amount;
            return a;
        }, Sale.class);
    }

    /**
     * Rolls up a {@link Sale} given the dimension positions of region and product (-1 if not a dimension).
     */
    private static RollUpDescriptor<Sale> rollUpSale(int regionDimension, int productDimension) {
        return new RollUpDescriptor<>(
                (sale, rolledUp) -> new Sale(
                        rolledUp.contains(regionDimension) ? null : sale.region,
                        rolledUp.contains(productDimension) ? null : sale.product,
                        sale.amount),
                Sale.class);
    }

    /**
     * ROLLUP(region, product).
     */
    private static JavaRollupOperator<Sale> regionProductRollup(ReduceDescriptor<Sale> reduce) {
        return new JavaRollupOperator<>(
                Arrays.asList(REGION, PRODUCT), reduce, rollUpSale(0, 1), DataSetType.createDefault(Sale.class));
    }

    private static List<Sale> salesData() {
        return Arrays.asList(
                new Sale("EU", "apple", 10),
                new Sale("EU", "pear", 5),
                new Sale("US", "apple", 7),
                new Sale("US", "apple", 3)
        );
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

    private static <T> List<T> runRollup(JavaRollupOperator<T> rollup, Stream<T> input) {
        JavaChannelInstance[] inputs = new JavaChannelInstance[]{createStreamChannelInstance(input)};
        JavaChannelInstance[] outputs = new JavaChannelInstance[]{createCollectionChannelInstance()};

        evaluate(rollup, inputs, outputs);

        return outputs[0].<T>provideStream().collect(Collectors.toList());
    }

    private static <T> void assertSameMultiset(Collection<T> expected, Collection<T> actual) {
        final Map<T, Long> expectedCounts =
                expected.stream().collect(Collectors.groupingBy(Function.identity(), HashMap::new, Collectors.counting()));
        final Map<T, Long> actualCounts =
                actual.stream().collect(Collectors.groupingBy(Function.identity(), HashMap::new, Collectors.counting()));
        assertEquals(expectedCounts, actualCounts, () -> String.format("Expected %s but got %s", expected, actual));
    }

    @Nested
    class Generic {

        @Test
        void testIsARollupOperator() {
            final JavaRollupOperator<Sale> rollup = regionProductRollup(sumAmounts());

            assertInstanceOf(RollupOperator.class, rollup);
            assertInstanceOf(JavaExecutionOperator.class, rollup);
        }

        @Test
        void testRollupOverTwoDimensions() {
            final List<Sale> result = runRollup(regionProductRollup(sumAmounts()), salesData().stream());

            assertSameMultiset(expectedRegionProductRollup(), result);
        }

        @Test
        void testDimensionOrderMatters() {
            // ROLLUP(product, region) subtotals per product rather than per region.
            final JavaRollupOperator<Sale> rollup = new JavaRollupOperator<>(
                    Arrays.asList(PRODUCT, REGION), sumAmounts(), rollUpSale(1, 0),
                    DataSetType.createDefault(Sale.class));

            final List<Sale> result = runRollup(rollup, salesData().stream());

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
            final JavaRollupOperator<Sale> rollup = new JavaRollupOperator<>(
                    Collections.emptyList(), sumAmounts(), rollUpSale(-1, -1), DataSetType.createDefault(Sale.class));

            final List<Sale> result = runRollup(rollup, salesData().stream());

            assertEquals(1, result.size());
            assertEquals(25, result.get(0).amount);
        }

        @Test
        void testEmptyInputYieldsEmptyOutput() {
            final List<Sale> result = runRollup(regionProductRollup(sumAmounts()), Stream.empty());

            assertTrue(result.isEmpty(), () -> "Expected empty output but got " + result);
        }

        @Test
        void testNullValuesInDataAreNotConfusedWithRolledUpDimensions() {
            final List<Sale> result = runRollup(regionProductRollup(sumAmounts()), Stream.of(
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
        void testRollUpIsInvokedWithTheRolledUpDimensionsOfEveryGroupingSet() {
            final Set<Set<Integer>> observedRollUps = ConcurrentHashMap.newKeySet();
            final JavaRollupOperator<Sale> rollup = new JavaRollupOperator<>(
                    Arrays.asList(REGION, PRODUCT),
                    sumAmounts(),
                    new RollUpDescriptor<>((sale, rolledUp) -> {
                        observedRollUps.add(Set.copyOf(rolledUp));
                        return rollUpSale(0, 1).getJavaImplementation().apply(sale, rolledUp);
                    }, Sale.class),
                    DataSetType.createDefault(Sale.class));

            runRollup(rollup, Stream.of(new Sale("EU", "apple", 10)));

            assertEquals(Set.of(Set.of(), Set.of(1), Set.of(0, 1)), observedRollUps);
        }

        @Test
        void testMutatingReduceFunctionLeavesInputAndOtherGroupingSetsIntact() {
            final List<Sale> input = salesData();
            final List<Sale> inputSnapshot = input.stream().map(Sale::copy).collect(Collectors.toList());

            JavaChannelInstance[] inputs = new JavaChannelInstance[]{createCollectionChannelInstance(input)};
            JavaChannelInstance[] outputs = new JavaChannelInstance[]{createCollectionChannelInstance()};
            evaluate(regionProductRollup(mutatingSumAmounts()), inputs, outputs);

            assertSameMultiset(expectedRegionProductRollup(),
                    outputs[0].<Sale>provideStream().collect(Collectors.toList()));
            assertEquals(inputSnapshot, input);
        }

        @Test
        void testCopyConstructor() {
            final RollupOperator<Sale> logical = new RollupOperator<>(
                    Arrays.asList(REGION, PRODUCT), sumAmounts(), rollUpSale(0, 1),
                    DataSetType.createDefault(Sale.class));

            final JavaRollupOperator<Sale> javaRollup = new JavaRollupOperator<>(logical);

            assertEquals(logical.getDimensionDescriptors(), javaRollup.getDimensionDescriptors());
            assertSame(logical.getReduceDescriptor(), javaRollup.getReduceDescriptor());
            assertSame(logical.getRollUpDescriptor(), javaRollup.getRollUpDescriptor());
            assertEquals(logical.getGroupingSets(), javaRollup.getGroupingSets());
        }

        @Test
        void testCreateCopy() {
            final JavaRollupOperator<Sale> rollup = regionProductRollup(sumAmounts());

            final ExecutionOperator copy = rollup.copy();

            assertNotSame(rollup, copy);
            assertInstanceOf(JavaRollupOperator.class, copy);
            assertEquals(rollup.getGroupingSets(), ((JavaRollupOperator<?>) copy).getGroupingSets());
        }

        @Test
        void testSupportedChannels() {
            final JavaRollupOperator<Sale> rollup = regionProductRollup(sumAmounts());

            assertEquals(Arrays.asList(CollectionChannel.DESCRIPTOR, StreamChannel.DESCRIPTOR),
                    rollup.getSupportedInputChannels(0));
            assertEquals(Collections.singletonList(CollectionChannel.DESCRIPTOR),
                    rollup.getSupportedOutputChannels(0));
        }

        @Test
        void testLoadProfileEstimatorIsConfigured() {
            final JavaRollupOperator<Sale> rollup = regionProductRollup(sumAmounts());

            assertEquals("wayang.java.rollup.load", rollup.getLoadProfileEstimatorConfigurationKey());
            assertTrue(rollup.createLoadProfileEstimator(configuration).isPresent());
        }
    }

    @Nested
    class Records {

        @Test
        void testRollupOverTwoFields() {
            final JavaRollupOperator<Record> rollup = new JavaRollupOperator<>(RollupOperator.forRecords(
                    new int[]{0, 1},
                    (r1, r2) -> new Record(r1.getField(0), r1.getField(1), r1.getInt(2) + r2.getInt(2))));

            final List<Record> result = runRollup(rollup, Stream.of(
                    new Record("EU", "apple", 10),
                    new Record("EU", "pear", 5),
                    new Record("US", "apple", 7),
                    new Record("US", "apple", 3)
            ));

            assertSameMultiset(Arrays.asList(
                    new Record("EU", "apple", 10),
                    new Record("EU", "pear", 5),
                    new Record("US", "apple", 10),
                    new Record("EU", null, 15),
                    new Record("US", null, 10),
                    new Record(null, null, 25)
            ), result);
        }
    }
}
