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

import org.apache.wayang.basic.data.Record;
import org.apache.wayang.basic.function.RollUpDescriptor;
import org.apache.wayang.core.function.FunctionDescriptor;
import org.apache.wayang.core.function.ReduceDescriptor;
import org.apache.wayang.core.function.TransformationDescriptor;
import org.apache.wayang.core.types.DataSetType;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/**
 * This operator computes a ROLLUP: it aggregates the elements of a data set once for every prefix of a list of
 * dimensions, i.e., for the {@code n + 1} grouping sets {@code (d_0, ..., d_(n-1)), (d_0, ..., d_(n-2)), ..., (d_0),
 * ()}. Hence, unlike for a {@link CubeOperator}, the order of the dimensions matters. See
 * {@link GroupingSetsOperator} for how grouping sets are computed.
 *
 * @param <Type> type of the input and output elements
 */
public class RollupOperator<Type> extends GroupingSetsOperator<Type> {

    /**
     * Creates a new instance.
     *
     * @param dimensionDescriptors extract the dimensions from the elements, from the coarsest to the finest
     * @param reduceDescriptor     aggregates two elements of the same group
     * @param rollUpDescriptor     clears rolled-up dimensions of an element; see its contract
     * @param type                 type of the input and output elements
     */
    public RollupOperator(final List<TransformationDescriptor<Type, ?>> dimensionDescriptors,
                          final ReduceDescriptor<Type> reduceDescriptor,
                          final RollUpDescriptor<Type> rollUpDescriptor,
                          final DataSetType<Type> type) {
        super(dimensionDescriptors, reduceDescriptor, rollUpDescriptor, type, RollupOperator::createGroupingSets);
    }

    /**
     * Creates a new instance from plain functions.
     *
     * @param dimensionFunctions extract the dimensions from the elements, from the coarsest to the finest
     * @param reduceFunction     aggregates two elements of the same group
     * @param rollUpFunction     clears rolled-up dimensions of an element; see {@link RollUpDescriptor}'s contract
     * @param typeClass          type of the input and output elements
     */
    public RollupOperator(final List<FunctionDescriptor.SerializableFunction<Type, ?>> dimensionFunctions,
                          final FunctionDescriptor.SerializableBinaryOperator<Type> reduceFunction,
                          final RollUpDescriptor.SerializableRollUpFunction<Type> rollUpFunction,
                          final Class<Type> typeClass) {
        this(
                toDimensionDescriptors(dimensionFunctions, typeClass),
                new ReduceDescriptor<>(Objects.requireNonNull(reduceFunction, "reduceFunction"), typeClass),
                new RollUpDescriptor<>(rollUpFunction, typeClass),
                DataSetType.createDefault(typeClass));
    }

    /**
     * Copies an instance (exclusive of broadcasts).
     *
     * @param that that should be copied
     */
    public RollupOperator(final RollupOperator<Type> that) {
        super(that);
    }

    /**
     * Creates a ROLLUP over {@link Record}s whose grouping fields are given by index. Rolled-up fields are set to
     * {@code null}.
     *
     * @param groupingFields   indices of the grouping fields, from the coarsest to the finest; dimension {@code i}
     *                         corresponds to {@code groupingFields[i]}
     * @param reduceDescriptor aggregates two records of the same group
     * @return the new instance
     */
    public static RollupOperator<Record> forRecords(final int[] groupingFields,
                                                    final ReduceDescriptor<Record> reduceDescriptor) {
        final int[] fields = validateGroupingFields(groupingFields);
        return new RollupOperator<>(recordDimensions(fields), reduceDescriptor, recordRollUp(fields),
                DataSetType.createDefault(Record.class));
    }

    /**
     * Creates a ROLLUP over {@link Record}s whose grouping fields are given by index. Rolled-up fields are set to
     * {@code null}.
     *
     * @param groupingFields indices of the grouping fields, from the coarsest to the finest; dimension {@code i}
     *                       corresponds to {@code groupingFields[i]}
     * @param reduceFunction aggregates two records of the same group
     * @return the new instance
     */
    public static RollupOperator<Record> forRecords(final int[] groupingFields,
                                                    final FunctionDescriptor.SerializableBinaryOperator<Record> reduceFunction) {
        return forRecords(groupingFields,
                new ReduceDescriptor<>(Objects.requireNonNull(reduceFunction, "reduceFunction"), Record.class));
    }

    /**
     * Enumerates the prefixes {@code {0, ..., k - 1}} of {@code {0, ..., numDimensions - 1}}, from the full set
     * ({@code k = numDimensions}) down to the empty set ({@code k = 0}).
     */
    private static List<Set<Integer>> createGroupingSets(final int numDimensions) {
        final List<Set<Integer>> groupingSets = new ArrayList<>(numDimensions + 1);
        for (int prefixLength = numDimensions; prefixLength >= 0; prefixLength--) {
            final Set<Integer> groupingSet = new HashSet<>();
            for (int dimension = 0; dimension < prefixLength; dimension++) {
                groupingSet.add(dimension);
            }
            groupingSets.add(Set.copyOf(groupingSet));
        }
        return groupingSets;
    }
}
