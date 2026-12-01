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

package org.apache.wayang.api.sql.calcite.converter.functions;

import org.apache.calcite.rel.core.AggregateCall;
import org.apache.calcite.sql.SqlKind;
import org.apache.wayang.basic.data.Record;
import org.apache.wayang.basic.function.RollUpDescriptor;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Set;

/**
 * Roll-up function for SQL grouping sets ({@code GROUP BY CUBE(...)}, {@code GROUP BY ROLLUP(...)}). It operates on records as produced by {@link AggregateAddCols},
 * i.e., the input fields followed by one column per aggregate call (and a trailing count column), and
 * <ul>
 * <li>sets the rolled-up grouping fields to {@code null}, and</li>
 * <li>writes the value of each {@code GROUPING(...)} call into its aggregate column: for
 * {@code GROUPING(c_1, ..., c_m)}, bit {@code m - k} is set iff {@code c_k} is rolled up.</li>
 * </ul>
 * Always returns a fresh record, as required by {@link RollUpDescriptor}.
 */
public class AggregateGroupingSetsRollUp implements RollUpDescriptor.SerializableRollUpFunction<Record> {

    /**
     * Input field index of each cube dimension.
     */
    private final int[] groupingFields;

    /**
     * Column (within the extended record) of each {@code GROUPING} call.
     */
    private final int[] groupingCallColumns;

    /**
     * For each {@code GROUPING} call, the dimension positions of its arguments.
     */
    private final int[][] groupingCallDimensions;

    /**
     * @param groupingFields input field indices of the cube dimensions; dimension {@code i} is
     *                       {@code groupingFields[i]}
     * @param aggregateCalls the aggregate calls of the aggregate
     * @param numInputFields number of fields of the aggregate's input, i.e., the offset of the aggregate columns
     */
    public AggregateGroupingSetsRollUp(final int[] groupingFields,
                               final List<AggregateCall> aggregateCalls,
                               final int numInputFields) {
        this.groupingFields = groupingFields.clone();

        final List<Integer> columns = new ArrayList<>();
        final List<int[]> dimensions = new ArrayList<>();
        for (int i = 0; i < aggregateCalls.size(); i++) {
            final AggregateCall call = aggregateCalls.get(i);
            if (call.getAggregation().getKind() != SqlKind.GROUPING) continue;
            columns.add(numInputFields + i);
            dimensions.add(call.getArgList().stream().mapToInt(this::dimensionOf).toArray());
        }
        this.groupingCallColumns = columns.stream().mapToInt(Integer::intValue).toArray();
        this.groupingCallDimensions = dimensions.toArray(new int[0][]);
    }

    private int dimensionOf(final int field) {
        for (int dimension = 0; dimension < this.groupingFields.length; dimension++) {
            if (this.groupingFields[dimension] == field) return dimension;
        }
        throw new IllegalArgumentException(String.format(
                "GROUPING argument %d is not a grouping field of %s.", field, Arrays.toString(this.groupingFields)));
    }

    @Override
    public Record apply(final Record record, final Set<Integer> rolledUpDimensions) {
        final Record result = record.copy();

        for (final int dimension : rolledUpDimensions) {
            result.setField(this.groupingFields[dimension], null);
        }

        for (int i = 0; i < this.groupingCallColumns.length; i++) {
            long grouping = 0;
            for (final int dimension : this.groupingCallDimensions[i]) {
                grouping = (grouping << 1) | (rolledUpDimensions.contains(dimension) ? 1 : 0);
            }
            result.setField(this.groupingCallColumns[i], grouping);
        }

        return result;
    }
}
