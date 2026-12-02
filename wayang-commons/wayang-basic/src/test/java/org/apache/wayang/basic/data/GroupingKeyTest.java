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

package org.apache.wayang.basic.data;

import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests for {@link GroupingKey}, the key under which a CUBE groups elements: the grouping set (positions of the
 * dimensions that are grouped on) plus one value per dimension, where rolled-up dimensions hold {@code null}.
 */
class GroupingKeyTest {

    @Test
    void testAccessors() {
        final GroupingKey key = new GroupingKey(Set.of(0), Arrays.asList("EU", null));

        assertEquals(Set.of(0), key.getGroupingSet());
        assertEquals(Arrays.asList("EU", null), key.getValues());
        assertEquals(2, key.getNumDimensions());
    }

    @Test
    void testIsRolledUp() {
        final GroupingKey key = new GroupingKey(Set.of(0), Arrays.asList("EU", null));

        assertFalse(key.isRolledUp(0));
        assertTrue(key.isRolledUp(1));
    }

    @Test
    void testEqualKeys() {
        final GroupingKey key1 = new GroupingKey(Set.of(0, 1), Arrays.asList("EU", "apple"));
        final GroupingKey key2 = new GroupingKey(new HashSet<>(List.of(1, 0)), Arrays.asList("EU", "apple"));

        assertEquals(key1, key2);
        assertEquals(key1.hashCode(), key2.hashCode());
    }

    @Test
    void testDifferentValuesAreNotEqual() {
        assertNotEquals(
                new GroupingKey(Set.of(0, 1), Arrays.asList("EU", "apple")),
                new GroupingKey(Set.of(0, 1), Arrays.asList("EU", "pear")));
    }

    @Test
    void testGenuineNullIsNotEqualToRolledUpDimension() {
        // ("EU", null) grouped on region and product -- the product is genuinely null in the data ...
        final GroupingKey genuineNull = new GroupingKey(Set.of(0, 1), Arrays.asList("EU", null));
        // ... versus ("EU", null) grouped on region only -- the product has been rolled up.
        final GroupingKey rolledUp = new GroupingKey(Set.of(0), Arrays.asList("EU", null));

        assertNotEquals(genuineNull, rolledUp);
    }

    @Test
    void testSurvivesJavaSerialization() throws Exception {
        final GroupingKey key = new GroupingKey(Set.of(0, 1, 3), Arrays.asList("EU", "apple", null, 2024));

        final ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (ObjectOutputStream out = new ObjectOutputStream(bytes)) {
            out.writeObject(key);
        }
        final GroupingKey copy;
        try (ObjectInputStream in = new ObjectInputStream(new ByteArrayInputStream(bytes.toByteArray()))) {
            copy = (GroupingKey) in.readObject();
        }

        assertEquals(key, copy);
        assertEquals(key.hashCode(), copy.hashCode());
        assertEquals(key.getGroupingSet(), copy.getGroupingSet());
        assertEquals(key.getValues(), copy.getValues());
    }

    @Test
    void testIsImmutable() {
        final Set<Integer> groupingSet = new HashSet<>(Set.of(0));
        final List<Object> values = Arrays.asList("EU", null);
        final GroupingKey key = new GroupingKey(groupingSet, values);

        groupingSet.add(1);
        values.set(0, "US");

        assertEquals(Set.of(0), key.getGroupingSet());
        assertEquals(Arrays.asList("EU", null), key.getValues());
        assertThrows(UnsupportedOperationException.class, () -> key.getGroupingSet().add(1));
        assertThrows(UnsupportedOperationException.class, () -> key.getValues().set(0, "US"));
    }

    @Test
    void testRejectsGroupingSetOutOfRange() {
        assertThrows(IllegalArgumentException.class,
                () -> new GroupingKey(Set.of(2), Arrays.asList("EU", "apple")));
        assertThrows(IllegalArgumentException.class,
                () -> new GroupingKey(Set.of(-1), Arrays.asList("EU", "apple")));
    }

    @Test
    void testRejectsValuesForRolledUpDimensions() {
        assertThrows(IllegalArgumentException.class,
                () -> new GroupingKey(Set.of(0), Arrays.asList("EU", "apple")));
    }
}
