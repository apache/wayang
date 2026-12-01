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

package org.apache.wayang.basic.operators;

import org.apache.wayang.basic.data.GroupingKey;
import org.apache.wayang.basic.data.Record;
import org.apache.wayang.basic.function.RollUpDescriptor;
import org.apache.wayang.core.api.Configuration;
import org.apache.wayang.core.function.FunctionDescriptor;
import org.apache.wayang.core.function.ReduceDescriptor;
import org.apache.wayang.core.function.TransformationDescriptor;
import org.apache.wayang.core.types.DataSetType;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests for the {@link CubeOperator}.
 * <p>
 * A CUBE over dimensions {@code d_0, ..., d_(n-1)} aggregates the input once for every subset of the dimensions
 * (i.e., for {@code 2^n} grouping sets). Dimensions that are not part of a grouping set are "rolled up" by means of
 * a user-supplied {@link RollUpDescriptor}.
 */
class CubeOperatorTest {

    /**
     * A plain POJO to show that the {@link CubeOperator} is not tied to a specific data type.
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

    private static ReduceDescriptor<Sale> sumAmounts() {
        return new ReduceDescriptor<>((a, b) -> new Sale(a.region, a.product, a.amount + b.amount), Sale.class);
    }

    private static RollUpDescriptor<Sale> rollUpSale() {
        return new RollUpDescriptor<>(
                (sale, rolledUp) -> new Sale(
                        rolledUp.contains(REGION) ? null : sale.region,
                        rolledUp.contains(PRODUCT) ? null : sale.product,
                        sale.amount),
                Sale.class);
    }

    private static CubeOperator<Sale> saleCube() {
        return new CubeOperator<>(saleDimensions(), sumAmounts(), rollUpSale(), DataSetType.createDefault(Sale.class));
    }

    @Nested
    class Generic {

        @Test
        void testIsAnAggregate() {
            final CubeOperator<Sale> cube = saleCube();

            assertInstanceOf(ReduceByOperator.class, cube);
            assertEquals(1, cube.getNumInputs());
            assertEquals(1, cube.getNumOutputs());
        }

        @Test
        void testInputAndOutputTypes() {
            final CubeOperator<Sale> cube = saleCube();

            assertEquals(DataSetType.createDefault(Sale.class), cube.getInputType());
            assertEquals(DataSetType.createDefault(Sale.class), cube.getOutputType());
            assertEquals(DataSetType.createDefault(Sale.class), cube.getType());
        }

        @Test
        void testExposesItsDescriptors() {
            final List<TransformationDescriptor<Sale, ?>> dimensions = saleDimensions();
            final ReduceDescriptor<Sale> reduce = sumAmounts();
            final RollUpDescriptor<Sale> rollUp = rollUpSale();

            final CubeOperator<Sale> cube =
                    new CubeOperator<>(dimensions, reduce, rollUp, DataSetType.createDefault(Sale.class));

            assertEquals(dimensions, cube.getDimensionDescriptors());
            assertEquals(2, cube.getNumDimensions());
            assertSame(reduce, cube.getReduceDescriptor());
            assertSame(rollUp, cube.getRollUpDescriptor());
        }

        @Test
        void testDimensionDescriptorsAreUnmodifiable() {
            final List<TransformationDescriptor<Sale, ?>> dimensions = saleDimensions();
            final CubeOperator<Sale> cube =
                    new CubeOperator<>(dimensions, sumAmounts(), rollUpSale(), DataSetType.createDefault(Sale.class));

            final TransformationDescriptor<Sale, ?> originalFirst = dimensions.get(0);
            dimensions.set(0, dimensions.get(1));

            assertSame(originalFirst, cube.getDimensionDescriptors().get(0));
            assertThrows(UnsupportedOperationException.class, () -> cube.getDimensionDescriptors().clear());
        }

        @Test
        void testConvenienceConstructorWithPlainFunctions() {
            final List<FunctionDescriptor.SerializableFunction<Sale, ?>> dimensions =
                    Arrays.asList(s -> s.region, s -> s.product);
            final CubeOperator<Sale> cube = new CubeOperator<>(
                    dimensions,
                    (a, b) -> new Sale(a.region, a.product, a.amount + b.amount),
                    (sale, rolledUp) -> new Sale(null, null, sale.amount),
                    Sale.class);

            assertEquals(2, cube.getNumDimensions());
            assertEquals(DataSetType.createDefault(Sale.class), cube.getType());
            assertEquals(new Sale("EU", "apple", 3), cube.getReduceDescriptor().getJavaImplementation()
                    .apply(new Sale("EU", "apple", 1), new Sale("EU", "apple", 2)));
        }

        @Test
        void testKeyDescriptorYieldsTheFinestGroupingKey() {
            final CubeOperator<Sale> cube = saleCube();

            final GroupingKey key = cube.getKeyDescriptor().getJavaImplementation()
                    .apply(new Sale("EU", "apple", 10));

            assertEquals(new GroupingKey(Set.of(REGION, PRODUCT), Arrays.asList("EU", "apple")), key);
        }

        @Test
        void testGroupingSetsForTwoDimensions() {
            final List<Set<Integer>> groupingSets = saleCube().getGroupingSets();

            assertEquals(4, groupingSets.size());
            assertEquals(Set.of(Set.of(0, 1), Set.of(0), Set.of(1), Set.of()), new HashSet<>(groupingSets));
        }

        @Test
        void testGroupingSetsForThreeDimensions() {
            final List<TransformationDescriptor<Sale, ?>> dimensions = Arrays.asList(
                    new TransformationDescriptor<>(s -> s.region, Sale.class, String.class),
                    new TransformationDescriptor<>(s -> s.product, Sale.class, String.class),
                    new TransformationDescriptor<>(s -> s.amount > 5, Sale.class, Boolean.class));
            final CubeOperator<Sale> cube =
                    new CubeOperator<>(dimensions, sumAmounts(), rollUpSale(), DataSetType.createDefault(Sale.class));

            final List<Set<Integer>> groupingSets = cube.getGroupingSets();

            assertEquals(8, groupingSets.size());
            assertEquals(
                    Set.of(
                            Set.of(0, 1, 2),
                            Set.of(0, 1), Set.of(0, 2), Set.of(1, 2),
                            Set.of(0), Set.of(1), Set.of(2),
                            Set.of()),
                    new HashSet<>(groupingSets));
        }

        @Test
        void testGroupingSetsStartWithFinestAndEndWithGrandTotal() {
            final List<Set<Integer>> groupingSets = saleCube().getGroupingSets();

            assertEquals(Set.of(0, 1), groupingSets.get(0));
            assertEquals(Set.of(), groupingSets.get(groupingSets.size() - 1));
        }

        @Test
        void testCubeWithoutDimensionsIsAGlobalAggregate() {
            final CubeOperator<Sale> cube = new CubeOperator<>(
                    Collections.emptyList(), sumAmounts(), rollUpSale(), DataSetType.createDefault(Sale.class));

            assertEquals(0, cube.getNumDimensions());
            assertEquals(List.of(Set.of()), cube.getGroupingSets());
        }

        @Test
        void testRejectsNullArguments() {
            final DataSetType<Sale> type = DataSetType.createDefault(Sale.class);
            assertThrows(NullPointerException.class,
                    () -> new CubeOperator<>(null, sumAmounts(), rollUpSale(), type));
            assertThrows(NullPointerException.class,
                    () -> new CubeOperator<>(saleDimensions(), null, rollUpSale(), type));
            assertThrows(NullPointerException.class,
                    () -> new CubeOperator<>(saleDimensions(), sumAmounts(), null, type));
            assertThrows(NullPointerException.class,
                    () -> new CubeOperator<>(Arrays.asList(saleDimensions().get(0), null),
                            sumAmounts(), rollUpSale(), type));
        }

        @Test
        void testCopyConstructor() {
            final CubeOperator<Sale> original = saleCube();

            final CubeOperator<Sale> copy = new CubeOperator<>(original);

            assertNotSame(original, copy);
            assertEquals(original.getDimensionDescriptors(), copy.getDimensionDescriptors());
            assertSame(original.getReduceDescriptor(), copy.getReduceDescriptor());
            assertSame(original.getRollUpDescriptor(), copy.getRollUpDescriptor());
            assertEquals(original.getType(), copy.getType());
            assertEquals(original.getGroupingSets(), copy.getGroupingSets());
        }

        @Test
        void testCreatesCardinalityEstimatorForItsSingleOutput() {
            final CubeOperator<Sale> cube = saleCube();

            assertTrue(cube.createCardinalityEstimator(0, new Configuration()).isPresent());
            assertThrows(IllegalArgumentException.class,
                    () -> cube.createCardinalityEstimator(1, new Configuration()));
        }

        @Test
        void testConnectingToMap() {
            final CubeOperator<Sale> cube = saleCube();
            final MapOperator<Sale, Integer> mapOperator = new MapOperator<>(s -> s.amount, Sale.class, Integer.class);

            cube.connectTo(0, mapOperator, 0);

            assertSame(cube, mapOperator.getInput(0).getOccupant().getOwner());
        }
    }

    /**
     * Tests for {@link CubeOperator#forRecords}, which fills in dimensions and roll-up for {@link Record}s, where
     * grouping fields are addressed by index and rolled-up fields are set to {@code null}.
     */
    @Nested
    class ForRecords {

        private final FunctionDescriptor.SerializableBinaryOperator<Record> sumField3 =
                (r1, r2) -> new Record(r1.getField(0), r1.getField(1), r1.getField(2), r1.getInt(3) + r2.getInt(3));

        @Test
        void testTypesAreRecords() {
            final CubeOperator<Record> cube = CubeOperator.forRecords(new int[]{0, 2}, sumField3);

            assertEquals(DataSetType.createDefault(Record.class), cube.getInputType());
            assertEquals(DataSetType.createDefault(Record.class), cube.getOutputType());
        }

        @Test
        void testOneDimensionPerGroupingFieldInGivenOrder() {
            final CubeOperator<Record> cube = CubeOperator.forRecords(new int[]{2, 0}, sumField3);
            final Record record = new Record("EU", "apple", 2024, 10);

            assertEquals(2, cube.getNumDimensions());
            assertEquals(2024, cube.getDimensionDescriptors().get(0).getJavaImplementation().apply(record));
            assertEquals("EU", cube.getDimensionDescriptors().get(1).getJavaImplementation().apply(record));
        }

        @Test
        void testRollUpNullsOutRolledUpGroupingFieldsOnly() {
            final CubeOperator<Record> cube = CubeOperator.forRecords(new int[]{0, 2}, sumField3);
            final Record record = new Record("EU", "apple", 2024, 10);

            // Dimension 1 corresponds to field 2.
            final Record rolledUp = cube.getRollUpDescriptor().getJavaImplementation().apply(record, Set.of(1));

            assertEquals(new Record("EU", "apple", null, 10), rolledUp);
        }

        @Test
        void testRollUpReturnsAFreshRecord() {
            final CubeOperator<Record> cube = CubeOperator.forRecords(new int[]{0, 2}, sumField3);
            final Record record = new Record("EU", "apple", 2024, 10);

            final Record rolledUp = cube.getRollUpDescriptor().getJavaImplementation().apply(record, Set.of());

            assertEquals(record, rolledUp);
            assertNotSame(record, rolledUp);
            rolledUp.setField(3, 99);
            assertEquals(new Record("EU", "apple", 2024, 10), record);
        }

        @Test
        void testWithReduceDescriptor() {
            final ReduceDescriptor<Record> reduce = new ReduceDescriptor<>(sumField3, Record.class);

            final CubeOperator<Record> cube = CubeOperator.forRecords(new int[]{0, 1}, reduce);

            assertSame(reduce, cube.getReduceDescriptor());
        }

        @Test
        void testWithoutGroupingFields() {
            final CubeOperator<Record> cube = CubeOperator.forRecords(new int[]{}, sumField3);

            assertEquals(List.of(Set.of()), cube.getGroupingSets());
        }

        @Test
        void testRejectsNegativeGroupingField() {
            assertThrows(IllegalArgumentException.class, () -> CubeOperator.forRecords(new int[]{0, -1}, sumField3));
        }

        @Test
        void testRejectsDuplicateGroupingFields() {
            assertThrows(IllegalArgumentException.class, () -> CubeOperator.forRecords(new int[]{1, 1}, sumField3));
        }

        @Test
        void testGroupingFieldsAreDefensivelyCopied() {
            final int[] groupingFields = {0, 2};
            final CubeOperator<Record> cube = CubeOperator.forRecords(groupingFields, sumField3);

            groupingFields[0] = 1;

            final Record record = new Record("EU", "apple", 2024, 10);
            assertEquals("EU", cube.getDimensionDescriptors().get(0).getJavaImplementation().apply(record));
        }
    }
}
