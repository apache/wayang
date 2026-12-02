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
import org.apache.wayang.basic.data.Record;
import org.apache.wayang.basic.function.RollUpDescriptor;
import org.apache.wayang.basic.operators.CollectionSource;
import org.apache.wayang.basic.operators.CubeOperator;
import org.apache.wayang.basic.operators.GroupingSetsOperator;
import org.apache.wayang.basic.operators.LocalCallbackSink;
import org.apache.wayang.basic.operators.RollupOperator;
import org.apache.wayang.core.api.Configuration;
import org.apache.wayang.core.api.WayangContext;
import org.apache.wayang.core.function.ReduceDescriptor;
import org.apache.wayang.core.function.TransformationDescriptor;
import org.apache.wayang.core.plan.wayangplan.WayangPlan;
import org.apache.wayang.core.platform.Platform;
import org.apache.wayang.core.types.DataSetType;
import org.apache.wayang.java.Java;
import org.apache.wayang.spark.Spark;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Runs ROLLUP and CUBE on Spark with Kryo serialization enabled ({@code spark.serializer}).
 * <p>
 * Wayang silently reuses a running SparkContext, in which case the serializer setting has no effect. To prove that
 * Kryo is actually used, the UDFs record the serializer of the {@link SparkEnv} they run in, which is possible as
 * Spark runs locally within this JVM, and every test asserts that only Kryo was seen.
 * <p>
 * Note: a more direct proof would be data that is not {@link java.io.Serializable} and thus requires Kryo. However,
 * on JDK 25 Spark's handling of serialization failures crashes with a {@link NoClassDefFoundError} for
 * {@code sun.security.action.GetBooleanAction}, which hangs the job instead of failing it. Hence, a lack of Kryo must
 * not cause serialization failures in this test.
 */
class SparkKryoGroupingSetsIntegrationIT {

    private static final String KRYO_SERIALIZER = "org.apache.spark.serializer.KryoSerializer";

    /**
     * The serializers that the UDFs ran with; see {@link #noteSerializer()}.
     */
    private static final Set<String> OBSERVED_SERIALIZERS = ConcurrentHashMap.newKeySet();

    /**
     * Records the serializer of the {@link SparkEnv} the calling UDF runs in, if any.
     */
    private static void noteSerializer() {
        final SparkEnv sparkEnv = SparkEnv.get();
        if (sparkEnv != null) OBSERVED_SERIALIZERS.add(sparkEnv.serializer().getClass().getName());
    }

    @BeforeEach
    void clearObservedSerializers() {
        OBSERVED_SERIALIZERS.clear();
    }

    /**
     * A plain POJO, which Kryo serializes field by field, as opposed to {@link Record}s.
     */
    public static class Sale implements Serializable {
        public String region;
        public String product;
        public int amount;

        public Sale() {
        }

        public Sale(String region, String product, int amount) {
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

    private static List<Sale> sales() {
        return Arrays.asList(
                new Sale("EU", "apple", 10),
                new Sale("EU", "pear", 5),
                new Sale("US", "apple", 7),
                new Sale("US", "apple", 3),
                // A genuine null must not be confused with a rolled-up dimension.
                new Sale("EU", null, 1)
        );
    }

    private static List<TransformationDescriptor<Sale, ?>> saleDimensions() {
        return Arrays.asList(
                new TransformationDescriptor<>(s -> s.region, Sale.class, String.class),
                new TransformationDescriptor<>(s -> s.product, Sale.class, String.class));
    }

    private static ReduceDescriptor<Sale> sumAmounts() {
        return new ReduceDescriptor<>((a, b) -> {
            noteSerializer();
            return new Sale(a.region, a.product, a.amount + b.amount);
        }, Sale.class);
    }

    private static RollUpDescriptor<Sale> rollUpSale() {
        return new RollUpDescriptor<>(
                (sale, rolledUp) -> {
                    noteSerializer();
                    return new Sale(
                            rolledUp.contains(0) ? null : sale.region,
                            rolledUp.contains(1) ? null : sale.product,
                            sale.amount);
                },
                Sale.class);
    }

    private static GroupingSetsOperator<Sale> saleRollup() {
        return new RollupOperator<>(saleDimensions(), sumAmounts(), rollUpSale(), DataSetType.createDefault(Sale.class));
    }

    private static GroupingSetsOperator<Sale> saleCube() {
        return new CubeOperator<>(saleDimensions(), sumAmounts(), rollUpSale(), DataSetType.createDefault(Sale.class));
    }

    /**
     * Large sales records: {@code (region, product, year, amount)}, spread across partitions, with a few nulls.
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

    private static Record sumRecordAmounts(Record r1, Record r2) {
        noteSerializer();
        return new Record(r1.getField(0), r1.getField(1), r1.getField(2), r1.getInt(3) + r2.getInt(3));
    }

    /**
     * Creates a context with Java and Spark, where Spark uses the given serializer and runs on several cores, so
     * that the data is actually shuffled between partitions.
     */
    private static WayangContext sparkContext(String serializer) {
        final Configuration configuration = new Configuration();
        configuration.setProperty("spark.serializer", serializer);
        configuration.setProperty("spark.master", "local[4]");
        return new WayangContext(configuration).with(Java.basicPlugin()).with(Spark.basicPlugin());
    }

    /**
     * Runs {@code source -> operator -> sink}, with the {@code operator} pinned to the {@code platform}, if any.
     */
    private static <T> List<T> run(WayangContext context,
                                   List<T> input,
                                   GroupingSetsOperator<T> operator,
                                   Class<T> type,
                                   Platform platform) {
        final List<T> collector = new ArrayList<>();
        final CollectionSource<T> source = new CollectionSource<>(input, type);
        final LocalCallbackSink<T> sink = LocalCallbackSink.createCollectingSink(collector, type);
        if (platform != null) operator.addTargetPlatform(platform);
        source.connectTo(0, operator, 0);
        operator.connectTo(0, sink, 0);
        context.execute("grouping-sets-kryo", new WayangPlan(sink));
        return collector;
    }

    /**
     * Runs the plan on Spark with Kryo and asserts that the UDFs indeed ran with Kryo.
     */
    private static <T> List<T> runOnSparkWithKryo(List<T> input, GroupingSetsOperator<T> operator, Class<T> type) {
        OBSERVED_SERIALIZERS.clear();
        final List<T> result = run(sparkContext(KRYO_SERIALIZER), input, operator, type, Spark.platform());
        assertEquals(Set.of(KRYO_SERIALIZER), OBSERVED_SERIALIZERS,
                "The UDFs did not run with Kryo only, e.g., because a SparkContext was reused.");
        return result;
    }

    private static <T> void assertSameMultiset(Collection<T> expected, Collection<T> actual) {
        assertEquals(counts(expected), counts(actual),
                () -> String.format("Expected %s but got %s", expected, actual));
    }

    private static <T> Map<T, Long> counts(Collection<T> elements) {
        return elements.stream().collect(Collectors.groupingBy(Function.identity(), HashMap::new, Collectors.counting()));
    }



    @Test
    void testRollupWithKryo() {
        final List<Sale> result = runOnSparkWithKryo(sales(), saleRollup(), Sale.class);

        assertSameMultiset(Arrays.asList(
                // GROUP BY region, product
                new Sale("EU", "apple", 10),
                new Sale("EU", "pear", 5),
                new Sale("EU", null, 1),
                new Sale("US", "apple", 10),
                // GROUP BY region
                new Sale("EU", null, 16),
                new Sale("US", null, 10),
                // grand total
                new Sale(null, null, 26)
        ), result);
    }

    @Test
    void testCubeWithKryo() {
        final List<Sale> result = runOnSparkWithKryo(sales(), saleCube(), Sale.class);

        assertSameMultiset(Arrays.asList(
                // GROUP BY region, product
                new Sale("EU", "apple", 10),
                new Sale("EU", "pear", 5),
                new Sale("EU", null, 1),
                new Sale("US", "apple", 10),
                // GROUP BY region
                new Sale("EU", null, 16),
                new Sale("US", null, 10),
                // GROUP BY product
                new Sale(null, "apple", 20),
                new Sale(null, "pear", 5),
                new Sale(null, null, 1),
                // grand total
                new Sale(null, null, 26)
        ), result);
    }

    /**
     * The records path, as used by the SQL API, on a larger data set: Spark with Kryo must agree with Java.
     */
    @Test
    void testRecordRollupWithKryoAgreesWithJava() {
        assertAgreesWithJava(() -> RollupOperator.forRecords(new int[]{0, 1, 2},
                SparkKryoGroupingSetsIntegrationIT::sumRecordAmounts));
    }

    @Test
    void testRecordCubeWithKryoAgreesWithJava() {
        assertAgreesWithJava(() -> CubeOperator.forRecords(new int[]{0, 1, 2},
                SparkKryoGroupingSetsIntegrationIT::sumRecordAmounts));
    }

    private static void assertAgreesWithJava(Supplier<GroupingSetsOperator<Record>> operatorFactory) {
        final List<Record> expected = run(new WayangContext().with(Java.basicPlugin()),
                largeSales(), operatorFactory.get(), Record.class, null);
        final List<Record> actual = runOnSparkWithKryo(largeSales(), operatorFactory.get(), Record.class);

        assertTrue(expected.size() > 100, "The reference result is suspiciously small: " + expected.size());
        assertSameMultiset(expected, actual);
    }
}
