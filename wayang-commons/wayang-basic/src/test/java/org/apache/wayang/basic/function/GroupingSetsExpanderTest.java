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

package org.apache.wayang.basic.function;

import org.apache.wayang.basic.data.GroupingKey;
import org.apache.wayang.basic.data.Record;
import org.apache.wayang.basic.data.Tuple2;
import org.apache.wayang.basic.operators.CubeOperator;
import org.apache.wayang.basic.operators.RollupOperator;
import org.apache.wayang.core.function.TransformationDescriptor;
import org.apache.wayang.core.types.DataSetType;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;

/**
 * Test suite for {@link GroupingSetsExpander}.
 */
class GroupingSetsExpanderTest {

    private static final Record SALE = new Record("EU", "apple", 10);

    private static RollupOperator<Record> rollup() {
        return RollupOperator.forRecords(new int[]{0, 1}, (r1, r2) -> r1);
    }

    private static CubeOperator<Record> cube() {
        return CubeOperator.forRecords(new int[]{0, 1}, (r1, r2) -> r1);
    }

    private static List<GroupingKey> keys(List<Tuple2<GroupingKey, Record>> expansion) {
        return expansion.stream().map(Tuple2::getField0).collect(Collectors.toList());
    }

    private static List<Record> elements(List<Tuple2<GroupingKey, Record>> expansion) {
        return expansion.stream().map(Tuple2::getField1).collect(Collectors.toList());
    }

    @Test
    void testExpandsIntoOneKeyPerGroupingSetInOrder() {
        final List<Tuple2<GroupingKey, Record>> expansion = GroupingSetsExpander.of(cube()).expand(SALE);

        assertEquals(Arrays.asList(
                new GroupingKey(Set.of(0, 1), Arrays.asList("EU", "apple")),
                new GroupingKey(Set.of(1), Arrays.asList(null, "apple")),
                new GroupingKey(Set.of(0), Arrays.asList("EU", null)),
                new GroupingKey(Set.of(), Arrays.asList(null, null))
        ), keys(expansion));
    }

    @Test
    void testFollowsTheGroupingSetsOfTheOperator() {
        final List<Tuple2<GroupingKey, Record>> expansion = GroupingSetsExpander.of(rollup()).expand(SALE);

        assertEquals(rollup().getGroupingSets(),
                keys(expansion).stream().map(GroupingKey::getGroupingSet).collect(Collectors.toList()));
    }

    @Test
    void testRollsUpTheElementForEveryGroupingSet() {
        final List<Tuple2<GroupingKey, Record>> expansion = GroupingSetsExpander.of(rollup()).expand(SALE);

        assertEquals(Arrays.asList(
                new Record("EU", "apple", 10),
                new Record("EU", null, 10),
                new Record(null, null, 10)
        ), elements(expansion));
    }

    @Test
    void testPassesTheRolledUpDimensionsToTheRollUp() {
        final List<Set<Integer>> observedRollUps = new ArrayList<>();
        final CubeOperator<Record> cube = new CubeOperator<>(
                Arrays.asList(
                        new TransformationDescriptor<>(r -> r.getField(0), Record.class, Object.class),
                        new TransformationDescriptor<>(r -> r.getField(1), Record.class, Object.class)),
                cube().getReduceDescriptor(),
                new RollUpDescriptor<>((record, rolledUp) -> {
                    observedRollUps.add(rolledUp);
                    return record.copy();
                }, Record.class),
                DataSetType.createDefault(Record.class));

        GroupingSetsExpander.of(cube).expand(SALE);

        assertEquals(Arrays.asList(Set.of(), Set.of(0), Set.of(1), Set.of(0, 1)), observedRollUps);
    }

    @Test
    void testYieldsFreshElements() {
        final List<Tuple2<GroupingKey, Record>> expansion = GroupingSetsExpander.of(cube()).expand(SALE);

        for (Record element : elements(expansion)) {
            assertNotSame(SALE, element);
        }
        assertEquals(new Record("EU", "apple", 10), SALE);
    }

    @Test
    void testWithoutDimensionsYieldsOnlyTheGrandTotalKey() {
        final RollupOperator<Record> rollup = RollupOperator.forRecords(new int[0], (r1, r2) -> r1);

        final List<Tuple2<GroupingKey, Record>> expansion = GroupingSetsExpander.of(rollup).expand(SALE);

        assertEquals(Collections.singletonList(new GroupingKey(Set.of(), Collections.emptyList())), keys(expansion));
    }

    /**
     * Distributed platforms ship the expander to their workers.
     */
    @Test
    void testIsSerializable() throws Exception {
        final GroupingSetsExpander<Record> expander = GroupingSetsExpander.of(cube());

        final ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (ObjectOutputStream out = new ObjectOutputStream(bytes)) {
            out.writeObject(expander);
        }
        final GroupingSetsExpander<Record> copy;
        try (ObjectInputStream in = new ObjectInputStream(new ByteArrayInputStream(bytes.toByteArray()))) {
            @SuppressWarnings("unchecked")
            final GroupingSetsExpander<Record> read = (GroupingSetsExpander<Record>) in.readObject();
            copy = read;
        }

        assertEquals(expander.expand(SALE), copy.expand(SALE));
    }
}
