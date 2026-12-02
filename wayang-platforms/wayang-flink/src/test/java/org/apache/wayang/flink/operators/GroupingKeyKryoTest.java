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

import org.apache.flink.api.common.ExecutionConfig;
import org.apache.flink.api.java.typeutils.runtime.kryo.KryoSerializer;
import org.apache.flink.core.memory.DataInputDeserializer;
import org.apache.flink.core.memory.DataOutputSerializer;
import org.apache.wayang.basic.data.GroupingKey;
import org.apache.wayang.basic.data.Record;
import org.apache.wayang.basic.data.Tuple2;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.Arrays;
import java.util.Collections;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Checks that {@link GroupingKey}s survive Flink's Kryo serialization, which Flink uses for all generic types, without
 * registering any custom serializer.
 */
class GroupingKeyKryoTest {

    @SuppressWarnings("unchecked")
    private static <T> T roundTrip(T value, Class<?> type) throws IOException {
        final KryoSerializer<T> serializer = new KryoSerializer<>((Class<T>) type, new ExecutionConfig());
        final DataOutputSerializer out = new DataOutputSerializer(256);
        serializer.serialize(value, out);
        return serializer.deserialize(new DataInputDeserializer(out.getCopyOfBuffer()));
    }

    private static void assertSurvivesRoundTrip(GroupingKey key) throws IOException {
        final GroupingKey copy = roundTrip(key, GroupingKey.class);

        assertEquals(key, copy);
        assertEquals(key.hashCode(), copy.hashCode());
        assertEquals(key.getGroupingSet(), copy.getGroupingSet());
        assertEquals(key.getValues(), copy.getValues());
    }

    @Test
    void testKeyWithLargeGroupingSet() throws IOException {
        assertSurvivesRoundTrip(new GroupingKey(Set.of(0, 1, 3), Arrays.asList("EU", "apple", null, 2024)));
    }

    @Test
    void testKeyWithSmallGroupingSet() throws IOException {
        assertSurvivesRoundTrip(new GroupingKey(Set.of(1), Arrays.asList(null, "apple")));
    }

    @Test
    void testKeyWithGenuineNull() throws IOException {
        assertSurvivesRoundTrip(new GroupingKey(Set.of(0, 1), Arrays.asList("EU", null)));
    }

    @Test
    void testGrandTotalKey() throws IOException {
        assertSurvivesRoundTrip(new GroupingKey(Set.of(), Arrays.asList(null, null)));
        assertSurvivesRoundTrip(new GroupingKey(Set.of(), Collections.emptyList()));
    }

    /**
     * The Flink grouping-sets execution ships keys together with their elements.
     */
    @Test
    void testKeyedElement() throws IOException {
        final Tuple2<GroupingKey, Record> keyedElement = new Tuple2<>(
                new GroupingKey(Set.of(0, 1, 2), Arrays.asList("EU", "apple", 2024)),
                new Record("EU", "apple", 2024, 10));

        assertEquals(keyedElement, roundTrip(keyedElement, Tuple2.class));
    }
}
