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

import org.apache.spark.SparkConf;
import org.apache.spark.serializer.KryoSerializer;
import org.apache.spark.serializer.SerializerInstance;
import org.apache.wayang.basic.data.GroupingKey;
import org.apache.wayang.basic.data.Record;
import org.junit.jupiter.api.Test;
import scala.reflect.ClassTag;
import scala.reflect.ClassTag$;

import java.util.Arrays;
import java.util.Collections;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Checks that {@link GroupingKey}s survive Spark's Kryo serialization, which users may enable via
 * {@code spark.serializer=org.apache.spark.serializer.KryoSerializer}, without registering any custom serializer.
 */
class GroupingKeyKryoTest {

    private static final SerializerInstance KRYO = new KryoSerializer(new SparkConf()).newInstance();

    @SuppressWarnings("unchecked")
    private static <T> T roundTrip(T value) {
        final ClassTag<T> classTag = (ClassTag<T>) ClassTag$.MODULE$.apply(value.getClass());
        return KRYO.deserialize(KRYO.serialize(value, classTag), classTag);
    }

    private static void assertSurvivesRoundTrip(GroupingKey key) {
        final GroupingKey copy = roundTrip(key);

        assertEquals(key, copy);
        assertEquals(key.hashCode(), copy.hashCode());
        assertEquals(key.getGroupingSet(), copy.getGroupingSet());
        assertEquals(key.getValues(), copy.getValues());
    }

    @Test
    void testKeyWithLargeGroupingSet() {
        assertSurvivesRoundTrip(new GroupingKey(Set.of(0, 1, 3), Arrays.asList("EU", "apple", null, 2024)));
    }

    @Test
    void testKeyWithSmallGroupingSet() {
        assertSurvivesRoundTrip(new GroupingKey(Set.of(1), Arrays.asList(null, "apple")));
    }

    @Test
    void testKeyWithGenuineNull() {
        assertSurvivesRoundTrip(new GroupingKey(Set.of(0, 1), Arrays.asList("EU", null)));
    }

    @Test
    void testGrandTotalKey() {
        assertSurvivesRoundTrip(new GroupingKey(Set.of(), Arrays.asList(null, null)));
        assertSurvivesRoundTrip(new GroupingKey(Set.of(), Collections.emptyList()));
    }

    /**
     * The Spark grouping-sets execution shuffles keys together with their elements.
     */
    @Test
    void testKeyedElement() {
        final scala.Tuple2<GroupingKey, Record> keyedElement = new scala.Tuple2<>(
                new GroupingKey(Set.of(0, 1, 2), Arrays.asList("EU", "apple", 2024)),
                new Record("EU", "apple", 2024, 10));

        assertEquals(keyedElement, roundTrip(keyedElement));
    }
}
