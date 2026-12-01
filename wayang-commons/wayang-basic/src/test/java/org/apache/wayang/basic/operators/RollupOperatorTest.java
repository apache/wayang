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
import java.util.List;
import java.util.Objects;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests for the {@link RollupOperator}.
 * <p>
 * A ROLLUP over dimensions {@code d_0, ..., d_(n-1)} aggregates the input once for every prefix of the dimension
 * list, i.e., for the {@code n + 1} grouping sets {@code (d_0, ..., d_(n-1)), (d_0, ..., d_(n-2)), ..., (d_0), ()}.
 * Unlike a CUBE, the order of the dimensions matters.
 */
class RollupOperatorTest {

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

    private static RollupOperator<Sale> saleRollup() {
        return new RollupOperator<>(saleDimensions(), sumAmounts(), rollUpSale(), DataSetType.createDefault(Sale.class));
    }

    @Nested
    class Generic {

        @Test
        void testIsAGroupingSetsAggregateButNoCube() {
            final RollupOperator<Sale> rollup = saleRollup();

            assertInstanceOf(GroupingSetsOperator.class, rollup);
            assertInstanceOf(ReduceByOperator.class, rollup);
            assertFalse(CubeOperator.class.isInstance(rollup), "A ROLLUP is not a CUBE.");
            assertEquals(1, rollup.getNumInputs());
            assertEquals(1, rollup.getNumOutputs());
        }

        @Test
        void testInputAndOutputTypes() {
            final RollupOperator<Sale> rollup = saleRollup();

            assertEquals(DataSetType.createDefault(Sale.class), rollup.getInputType());
            assertEquals(DataSetType.createDefault(Sale.class), rollup.getOutputType());
            assertEquals(DataSetType.createDefault(Sale.class), rollup.getType());
        }

        @Test
        void testExposesItsDescriptors() {
            final List<TransformationDescriptor<Sale, ?>> dimensions = saleDimensions();
            final ReduceDescriptor<Sale> reduce = sumAmounts();
            final RollUpDescriptor<Sale> rollUp = rollUpSale();

            final RollupOperator<Sale> rollup =
                    new RollupOperator<>(dimensions, reduce, rollUp, DataSetType.createDefault(Sale.class));

            assertEquals(dimensions, rollup.getDimensionDescriptors());
            assertEquals(2, rollup.getNumDimensions());
            assertSame(reduce, rollup.getReduceDescriptor());
            assertSame(rollUp, rollup.getRollUpDescriptor());
        }

        @Test
        void testConvenienceConstructorWithPlainFunctions() {
            final List<FunctionDescriptor.SerializableFunction<Sale, ?>> dimensions =
                    Arrays.asList(s -> s.region, s -> s.product);
            final RollupOperator<Sale> rollup = new RollupOperator<>(
                    dimensions,
                    (a, b) -> new Sale(a.region, a.product, a.amount + b.amount),
                    (sale, rolledUp) -> new Sale(null, null, sale.amount),
                    Sale.class);

            assertEquals(2, rollup.getNumDimensions());
            assertEquals(DataSetType.createDefault(Sale.class), rollup.getType());
            assertEquals(List.of(Set.of(0, 1), Set.of(0), Set.of()), rollup.getGroupingSets());
        }

        @Test
        void testKeyDescriptorYieldsTheFinestGroupingKey() {
            final GroupingKey key = saleRollup().getKeyDescriptor().getJavaImplementation()
                    .apply(new Sale("EU", "apple", 10));

            assertEquals(new GroupingKey(Set.of(REGION, PRODUCT), Arrays.asList("EU", "apple")), key);
        }

        @Test
        void testGroupingSetsForTwoDimensions() {
            assertEquals(
                    List.of(Set.of(0, 1), Set.of(0), Set.of()),
                    saleRollup().getGroupingSets());
        }

        @Test
        void testGroupingSetsForThreeDimensions() {
            final List<TransformationDescriptor<Sale, ?>> dimensions = Arrays.asList(
                    new TransformationDescriptor<>(s -> s.region, Sale.class, String.class),
                    new TransformationDescriptor<>(s -> s.product, Sale.class, String.class),
                    new TransformationDescriptor<>(s -> s.amount > 5, Sale.class, Boolean.class));
            final RollupOperator<Sale> rollup =
                    new RollupOperator<>(dimensions, sumAmounts(), rollUpSale(), DataSetType.createDefault(Sale.class));

            assertEquals(
                    List.of(Set.of(0, 1, 2), Set.of(0, 1), Set.of(0), Set.of()),
                    rollup.getGroupingSets());
        }

        @Test
        void testRollupWithoutDimensionsIsAGlobalAggregate() {
            final RollupOperator<Sale> rollup = new RollupOperator<>(
                    Collections.emptyList(), sumAmounts(), rollUpSale(), DataSetType.createDefault(Sale.class));

            assertEquals(0, rollup.getNumDimensions());
            assertEquals(List.of(Set.of()), rollup.getGroupingSets());
        }

        @Test
        void testRollupWithOneDimensionHasTheSameGroupingSetsAsACube() {
            final List<TransformationDescriptor<Sale, ?>> dimensions = saleDimensions().subList(0, 1);
            final RollupOperator<Sale> rollup = new RollupOperator<>(
                    dimensions, sumAmounts(), rollUpSale(), DataSetType.createDefault(Sale.class));
            final CubeOperator<Sale> cube = new CubeOperator<>(
                    dimensions, sumAmounts(), rollUpSale(), DataSetType.createDefault(Sale.class));

            assertEquals(cube.getGroupingSets(), rollup.getGroupingSets());
        }

        @Test
        void testRejectsNullArguments() {
            final DataSetType<Sale> type = DataSetType.createDefault(Sale.class);
            assertThrows(NullPointerException.class,
                    () -> new RollupOperator<>(null, sumAmounts(), rollUpSale(), type));
            assertThrows(NullPointerException.class,
                    () -> new RollupOperator<>(saleDimensions(), null, rollUpSale(), type));
            assertThrows(NullPointerException.class,
                    () -> new RollupOperator<>(saleDimensions(), sumAmounts(), null, type));
            assertThrows(NullPointerException.class,
                    () -> new RollupOperator<>(Arrays.asList(saleDimensions().get(0), null),
                            sumAmounts(), rollUpSale(), type));
        }

        @Test
        void testCopyConstructor() {
            final RollupOperator<Sale> original = saleRollup();

            final RollupOperator<Sale> copy = new RollupOperator<>(original);

            assertNotSame(original, copy);
            assertEquals(original.getDimensionDescriptors(), copy.getDimensionDescriptors());
            assertSame(original.getReduceDescriptor(), copy.getReduceDescriptor());
            assertSame(original.getRollUpDescriptor(), copy.getRollUpDescriptor());
            assertEquals(original.getType(), copy.getType());
            assertEquals(original.getGroupingSets(), copy.getGroupingSets());
        }

        @Test
        void testCreatesCardinalityEstimatorForItsSingleOutput() {
            final RollupOperator<Sale> rollup = saleRollup();

            assertTrue(rollup.createCardinalityEstimator(0, new Configuration()).isPresent());
            assertThrows(IllegalArgumentException.class,
                    () -> rollup.createCardinalityEstimator(1, new Configuration()));
        }

        @Test
        void testConnectingToMap() {
            final RollupOperator<Sale> rollup = saleRollup();
            final MapOperator<Sale, Integer> mapOperator = new MapOperator<>(s -> s.amount, Sale.class, Integer.class);

            rollup.connectTo(0, mapOperator, 0);

            assertSame(rollup, mapOperator.getInput(0).getOccupant().getOwner());
        }
    }

    /**
     * Tests for {@link RollupOperator#forRecords}.
     */
    @Nested
    class ForRecords {

        private final FunctionDescriptor.SerializableBinaryOperator<Record> sumField3 =
                (r1, r2) -> new Record(r1.getField(0), r1.getField(1), r1.getField(2), r1.getInt(3) + r2.getInt(3));

        @Test
        void testTypesAreRecords() {
            final RollupOperator<Record> rollup = RollupOperator.forRecords(new int[]{0, 2}, sumField3);

            assertEquals(DataSetType.createDefault(Record.class), rollup.getInputType());
            assertEquals(DataSetType.createDefault(Record.class), rollup.getOutputType());
        }

        @Test
        void testDimensionOrderFollowsGroupingFieldOrder() {
            // ROLLUP(field 2, field 0): the grouping sets are (field 2, field 0), (field 2), ().
            final RollupOperator<Record> rollup = RollupOperator.forRecords(new int[]{2, 0}, sumField3);
            final Record record = new Record("EU", "apple", 2024, 10);

            assertEquals(2024, rollup.getDimensionDescriptors().get(0).getJavaImplementation().apply(record));
            assertEquals("EU", rollup.getDimensionDescriptors().get(1).getJavaImplementation().apply(record));
            assertEquals(List.of(Set.of(0, 1), Set.of(0), Set.of()), rollup.getGroupingSets());
        }

        @Test
        void testRollUpNullsOutRolledUpGroupingFieldsOnly() {
            final RollupOperator<Record> rollup = RollupOperator.forRecords(new int[]{0, 2}, sumField3);
            final Record record = new Record("EU", "apple", 2024, 10);

            final Record rolledUp = rollup.getRollUpDescriptor().getJavaImplementation().apply(record, Set.of(1));

            assertEquals(new Record("EU", "apple", null, 10), rolledUp);
            assertNotSame(record, rolledUp);
        }

        @Test
        void testWithReduceDescriptor() {
            final ReduceDescriptor<Record> reduce = new ReduceDescriptor<>(sumField3, Record.class);

            final RollupOperator<Record> rollup = RollupOperator.forRecords(new int[]{0, 1}, reduce);

            assertSame(reduce, rollup.getReduceDescriptor());
        }

        @Test
        void testRejectsInvalidGroupingFields() {
            assertThrows(IllegalArgumentException.class, () -> RollupOperator.forRecords(new int[]{0, -1}, sumField3));
            assertThrows(IllegalArgumentException.class, () -> RollupOperator.forRecords(new int[]{1, 1}, sumField3));
            assertThrows(NullPointerException.class, () -> RollupOperator.forRecords(null, sumField3));
        }
    }
}
