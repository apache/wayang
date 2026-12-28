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

package org.apache.wayang.iejoin.operators.java_helpers;

import org.apache.wayang.iejoin.data.Data;
import org.junit.jupiter.api.Test;
import scala.Tuple2;

import java.util.ArrayList;
import java.util.Comparator;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Test suite for {@link myMergeSort}.
 */
class MyMergeSortTest {

    @Test
    void testSortWhenHalvesAreAlreadyInOrder() {
        // Each half is unsorted, but every value in the first half is smaller than every value in the
        // second half. After sorting the halves, the merge step is skipped and the halves are copied.
        int[] values = {6, 5, 4, 3, 2, 1, 0, 13, 12, 11, 10, 9, 8, 7};
        ArrayList<Tuple2<Data<Integer, Integer>, Integer>> list = new ArrayList<>();
        int[] positions = new int[values.length];
        for (int i = 0; i < values.length; i++) {
            list.add(new Tuple2<>(null, values[i]));
            positions[i] = i;
        }
        Comparator<Tuple2<Data<Integer, Integer>, Integer>> byValue = Comparator.comparing(Tuple2::_2);

        new myMergeSort<Integer, Integer, Integer>().sort(list, positions, byValue);

        for (int i = 0; i < values.length; i++) {
            assertEquals(i, list.get(i)._2());
        }
        // positions[i] is the original position of the value now at position i.
        assertArrayEquals(new int[]{6, 5, 4, 3, 2, 1, 0, 13, 12, 11, 10, 9, 8, 7}, positions);
    }
}
