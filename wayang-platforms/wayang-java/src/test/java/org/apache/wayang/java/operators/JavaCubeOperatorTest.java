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
import org.apache.wayang.basic.operators.CubeOperator;
import org.apache.wayang.core.function.ReduceDescriptor;
import org.apache.wayang.core.function.TransformationDescriptor;
import org.apache.wayang.core.plan.wayangplan.ExecutionOperator;
import org.apache.wayang.core.types.DataSetType;
import org.apache.wayang.java.channels.CollectionChannel;
import org.apache.wayang.java.channels.JavaChannelInstance;
import org.apache.wayang.java.channels.StreamChannel;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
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
 * Test suite for {@link JavaCubeOperator}.
 */
class JavaCubeOperatorTest extends JavaExecutionOperatorTestBase {

    /**
     * A plain POJO to show that the cube works on arbitrary data types.
     */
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

    private static final int REGION = 0, PRODUCT = 1;

    private static List<TransformationDescriptor<Sale, ?>> saleDimensions() {
        return Arrays.asList(
                new TransformationDescriptor<>(s -> s.region, Sale.class, String.class),
                new TransformationDescriptor<>(s -> s.product, Sale.class, String.class)
        );
    }

    /**
     * Sums up the amounts without mutating its inputs.
     */
    private static ReduceDescriptor<Sale> sumAmounts() {
        return new ReduceDescriptor<>((a, b) -> new Sale(a.region, a.product, a.amount + b.amount), Sale.class);
    }

    /**
     * Sums up the amounts by mutating the first argument in place - a common (and legal) style of reduce function in
     * Wayang. As every input element contributes to several grouping sets, the cube must not get confused by this.
     */
    private static ReduceDescriptor<Sale> mutatingSumAmounts() {
        return new ReduceDescriptor<>((a, b) -> {
            a.amount += b.amount;
            return a;
        }, Sale.class);
    }

    private static RollUpDescriptor<Sale> rollUpSale() {
        return new RollUpDescriptor<>(
                (sale, rolledUp) -> new Sale(
                        rolledUp.contains(REGION) ? null : sale.region,
                        rolledUp.contains(PRODUCT) ? null : sale.product,
                        sale.amount),
                Sale.class);
    }

    private static JavaCubeOperator<Sale> saleCube(ReduceDescriptor<Sale> reduce) {
        return new JavaCubeOperator<>(saleDimensions(), reduce, rollUpSale(), DataSetType.createDefault(Sale.class));
    }

    private static List<Sale> salesData() {
        return Arrays.asList(
                new Sale("EU", "apple", 10),
                new Sale("EU", "pear", 5),
                new Sale("US", "apple", 7),
                new Sale("US", "apple", 3)
        );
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

    private static <T> List<T> runCube(JavaCubeOperator<T> cube, Stream<T> input) {
        JavaChannelInstance[] inputs = new JavaChannelInstance[]{createStreamChannelInstance(input)};
        JavaChannelInstance[] outputs = new JavaChannelInstance[]{createCollectionChannelInstance()};

        evaluate(cube, inputs, outputs);

        return outputs[0].<T>provideStream().collect(Collectors.toList());
    }

    /**
     * Compares two collections as multisets, i.e., ignoring order but respecting duplicates.
     */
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
        void testIsACubeOperator() {
            final JavaCubeOperator<Sale> cube = saleCube(sumAmounts());

            assertInstanceOf(CubeOperator.class, cube);
            assertInstanceOf(JavaExecutionOperator.class, cube);
        }

        @Test
        void testCubeOverTwoDimensions() {
            final List<Sale> result = runCube(saleCube(sumAmounts()), salesData().stream());

            assertSameMultiset(expectedSalesCube(), result);
        }

        @Test
        void testCubeOverSingleDimension() {
            final JavaCubeOperator<Sale> cube = new JavaCubeOperator<>(
                    saleDimensions().subList(0, 1),
                    sumAmounts(),
                    new RollUpDescriptor<>((sale, rolledUp) ->
                            new Sale(rolledUp.contains(0) ? null : sale.region, sale.product, sale.amount),
                            Sale.class),
                    DataSetType.createDefault(Sale.class));

            final List<Sale> result = runCube(cube, salesData().stream());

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
            final JavaCubeOperator<Sale> cube = new JavaCubeOperator<>(
                    Collections.emptyList(), sumAmounts(), rollUpSale(), DataSetType.createDefault(Sale.class));

            final List<Sale> result = runCube(cube, salesData().stream());

            assertEquals(1, result.size());
            assertEquals(25, result.get(0).amount);
        }

        @Test
        void testEmptyInputYieldsEmptyOutput() {
            // Unlike SQL, reduce-based aggregates have no identity value, so not even a grand-total row can be
            // produced. This is consistent with JavaGlobalReduceOperator.
            final List<Sale> result = runCube(saleCube(sumAmounts()), Stream.empty());

            assertTrue(result.isEmpty(), () -> "Expected empty output but got " + result);
        }

        @Test
        void testSingleInputElementAppearsOncePerGroupingSet() {
            final List<Sale> result = runCube(saleCube(sumAmounts()), Stream.of(new Sale("EU", "apple", 10)));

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
            final List<Sale> result = runCube(saleCube(sumAmounts()), Stream.of(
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
        void testRollUpIsInvokedWithTheRolledUpDimensionsOfEveryGroupingSet() {
            // The roll-up is applied for every grouping set - including the finest one with no rolled-up
            // dimensions - so that every grouping set works on fresh elements.
            final Set<Set<Integer>> observedRollUps = ConcurrentHashMap.newKeySet();
            final JavaCubeOperator<Sale> cube = new JavaCubeOperator<>(
                    saleDimensions(),
                    sumAmounts(),
                    new RollUpDescriptor<>((sale, rolledUp) -> {
                        observedRollUps.add(Set.copyOf(rolledUp));
                        return rollUpSale().getJavaImplementation().apply(sale, rolledUp);
                    }, Sale.class),
                    DataSetType.createDefault(Sale.class));

            runCube(cube, Stream.of(new Sale("EU", "apple", 10)));

            assertEquals(Set.of(Set.of(), Set.of(REGION), Set.of(PRODUCT), Set.of(REGION, PRODUCT)), observedRollUps);
        }

        @Test
        void testMutatingReduceFunctionDoesNotCorruptOtherGroupingSets() {
            final List<Sale> result = runCube(saleCube(mutatingSumAmounts()), salesData().stream());

            assertSameMultiset(expectedSalesCube(), result);
        }

        @Test
        void testInputElementsAreNotModified() {
            final List<Sale> input = salesData();
            final List<Sale> inputSnapshot = input.stream().map(Sale::copy).collect(Collectors.toList());

            JavaChannelInstance[] inputs = new JavaChannelInstance[]{createCollectionChannelInstance(input)};
            JavaChannelInstance[] outputs = new JavaChannelInstance[]{createCollectionChannelInstance()};
            evaluate(saleCube(mutatingSumAmounts()), inputs, outputs);

            assertEquals(inputSnapshot, input);
        }

        @Test
        void testAcceptsCollectionChannelInput() {
            JavaChannelInstance[] inputs = new JavaChannelInstance[]{createCollectionChannelInstance(salesData())};
            JavaChannelInstance[] outputs = new JavaChannelInstance[]{createCollectionChannelInstance()};
            evaluate(saleCube(sumAmounts()), inputs, outputs);

            final List<Sale> result = new ArrayList<>(((CollectionChannel.Instance) outputs[0]).provideCollection());
            assertSameMultiset(expectedSalesCube(), result);
        }

        @Test
        void testCopyConstructor() {
            final CubeOperator<Sale> logical = new CubeOperator<>(
                    saleDimensions(), sumAmounts(), rollUpSale(), DataSetType.createDefault(Sale.class));

            final JavaCubeOperator<Sale> javaCube = new JavaCubeOperator<>(logical);

            assertEquals(logical.getDimensionDescriptors(), javaCube.getDimensionDescriptors());
            assertSame(logical.getReduceDescriptor(), javaCube.getReduceDescriptor());
            assertSame(logical.getRollUpDescriptor(), javaCube.getRollUpDescriptor());
            assertEquals(logical.getType(), javaCube.getType());
        }

        @Test
        void testCreateCopy() {
            final JavaCubeOperator<Sale> cube = saleCube(sumAmounts());

            final ExecutionOperator copy = cube.copy();

            assertNotSame(cube, copy);
            assertInstanceOf(JavaCubeOperator.class, copy);
            final JavaCubeOperator<?> javaCopy = (JavaCubeOperator<?>) copy;
            assertEquals(cube.getDimensionDescriptors(), javaCopy.getDimensionDescriptors());
            assertSame(cube.getRollUpDescriptor(), javaCopy.getRollUpDescriptor());
        }

        @Test
        void testSupportedChannels() {
            final JavaCubeOperator<Sale> cube = saleCube(sumAmounts());

            assertEquals(Arrays.asList(CollectionChannel.DESCRIPTOR, StreamChannel.DESCRIPTOR),
                    cube.getSupportedInputChannels(0));
            assertEquals(Collections.singletonList(CollectionChannel.DESCRIPTOR),
                    cube.getSupportedOutputChannels(0));
        }

        @Test
        void testLoadProfileEstimatorIsConfigured() {
            final JavaCubeOperator<Sale> cube = saleCube(sumAmounts());

            assertEquals("wayang.java.cube.load", cube.getLoadProfileEstimatorConfigurationKey());
            assertTrue(cube.createLoadProfileEstimator(configuration).isPresent());
        }
    }

    /**
     * End-to-end tests for {@link Record}s via {@link CubeOperator#forRecords}, as used by the SQL API.
     */
    @Nested
    class Records {

        private final ReduceDescriptor<Record> sumField2 = new ReduceDescriptor<>(
                (r1, r2) -> new Record(r1.getField(0), r1.getField(1), r1.getInt(2) + r2.getInt(2)),
                Record.class);

        private final ReduceDescriptor<Record> mutatingSumField2 = new ReduceDescriptor<>(
                (r1, r2) -> {
                    r1.setField(2, r1.getInt(2) + r2.getInt(2));
                    return r1;
                },
                Record.class);

        private List<Record> salesRecords() {
            return Arrays.asList(
                    new Record("EU", "apple", 10),
                    new Record("EU", "pear", 5),
                    new Record("US", "apple", 7),
                    new Record("US", "apple", 3)
            );
        }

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
            final JavaCubeOperator<Record> cube =
                    new JavaCubeOperator<>(CubeOperator.forRecords(new int[]{0, 1}, sumField2));

            assertSameMultiset(expectedRecordCube(), runCube(cube, salesRecords().stream()));
        }

        @Test
        void testCubeOverNonAdjacentFields() {
            final JavaCubeOperator<Record> cube = new JavaCubeOperator<>(CubeOperator.forRecords(
                    new int[]{0, 2},
                    (r1, r2) -> new Record(r1.getField(0), r1.getField(1), r1.getField(2), r1.getInt(3) + r2.getInt(3))));

            final List<Record> result = runCube(cube, Stream.of(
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
        void testMutatingReduceFunctionLeavesInputIntact() {
            final List<Record> input = salesRecords();
            final List<Record> inputSnapshot = input.stream().map(Record::copy).collect(Collectors.toList());
            final JavaCubeOperator<Record> cube =
                    new JavaCubeOperator<>(CubeOperator.forRecords(new int[]{0, 1}, mutatingSumField2));

            JavaChannelInstance[] inputs = new JavaChannelInstance[]{createCollectionChannelInstance(input)};
            JavaChannelInstance[] outputs = new JavaChannelInstance[]{createCollectionChannelInstance()};
            evaluate(cube, inputs, outputs);

            assertSameMultiset(expectedRecordCube(), outputs[0].<Record>provideStream().collect(Collectors.toList()));
            assertEquals(inputSnapshot, input);
        }
    }
}
