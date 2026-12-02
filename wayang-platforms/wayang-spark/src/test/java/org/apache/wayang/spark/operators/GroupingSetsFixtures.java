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
import org.apache.wayang.core.function.ReduceDescriptor;
import org.apache.wayang.core.function.TransformationDescriptor;

import java.io.Serializable;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Function;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Shared test data for {@link SparkRollupOperatorTest} and {@link SparkCubeOperatorTest}.
 * <p>
 * Unlike the Java platform, Spark ships all elements and UDFs through serialization, so everything here is
 * {@link Serializable} and no UDF captures test-local state.
 */
final class GroupingSetsFixtures {

    private GroupingSetsFixtures() {
    }

    /**
     * A plain POJO to show that the operators work on arbitrary data types.
     */
    static class Sale implements Serializable {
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

    static TransformationDescriptor<Sale, ?> region() {
        return new TransformationDescriptor<>(s -> s.region, Sale.class, String.class);
    }

    static TransformationDescriptor<Sale, ?> product() {
        return new TransformationDescriptor<>(s -> s.product, Sale.class, String.class);
    }

    /**
     * Sums up the amounts without mutating its inputs.
     */
    static ReduceDescriptor<Sale> sumAmounts() {
        return new ReduceDescriptor<>((a, b) -> new Sale(a.region, a.product, a.amount + b.amount), Sale.class);
    }

    /**
     * Sums up the amounts by mutating the first argument in place. As every input element contributes to several
     * grouping sets, the operators must not get confused by this.
     */
    static ReduceDescriptor<Sale> mutatingSumAmounts() {
        return new ReduceDescriptor<>((a, b) -> {
            a.amount += b.amount;
            return a;
        }, Sale.class);
    }

    /**
     * Rolls up a {@link Sale} given the dimension positions of region and product (-1 if not a dimension).
     */
    static RollUpDescriptor<Sale> rollUpSale(int regionDimension, int productDimension) {
        return new RollUpDescriptor<>(
                (sale, rolledUp) -> new Sale(
                        rolledUp.contains(regionDimension) ? null : sale.region,
                        rolledUp.contains(productDimension) ? null : sale.product,
                        sale.amount),
                Sale.class);
    }

    static List<Sale> salesData() {
        return Arrays.asList(
                new Sale("EU", "apple", 10),
                new Sale("EU", "pear", 5),
                new Sale("US", "apple", 7),
                new Sale("US", "apple", 3)
        );
    }

    static List<Record> salesRecords() {
        return Arrays.asList(
                new Record("EU", "apple", 10),
                new Record("EU", "pear", 5),
                new Record("US", "apple", 7),
                new Record("US", "apple", 3)
        );
    }

    static ReduceDescriptor<Record> sumField2() {
        return new ReduceDescriptor<>(
                (r1, r2) -> new Record(r1.getField(0), r1.getField(1), r1.getInt(2) + r2.getInt(2)),
                Record.class);
    }

    static ReduceDescriptor<Record> mutatingSumField2() {
        return new ReduceDescriptor<>(
                (r1, r2) -> {
                    r1.setField(2, r1.getInt(2) + r2.getInt(2));
                    return r1;
                },
                Record.class);
    }

    /**
     * Compares two collections as multisets, i.e., ignoring order but respecting duplicates.
     */
    static <T> void assertSameMultiset(Collection<T> expected, Collection<T> actual) {
        final Map<T, Long> expectedCounts =
                expected.stream().collect(Collectors.groupingBy(Function.identity(), HashMap::new, Collectors.counting()));
        final Map<T, Long> actualCounts =
                actual.stream().collect(Collectors.groupingBy(Function.identity(), HashMap::new, Collectors.counting()));
        assertEquals(expectedCounts, actualCounts, () -> String.format("Expected %s but got %s", expected, actual));
    }
}
