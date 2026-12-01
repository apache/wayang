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

import org.apache.commons.lang3.Validate;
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
 * This operator computes a CUBE: it aggregates the elements of a data set once for every subset of a list of
 * dimensions (i.e., for {@code 2^n} grouping sets for {@code n} dimensions). See {@link GroupingSetsOperator} for how
 * grouping sets are computed.
 *
 * @param <Type> type of the input and output elements
 */
public class CubeOperator<Type> extends GroupingSetsOperator<Type> {

    /**
     * Upper bound on the number of dimensions, as the number of grouping sets grows exponentially.
     */
    public static final int MAX_DIMENSIONS = 30;

    /**
     * Creates a new instance.
     *
     * @param dimensionDescriptors extract the dimensions from the elements
     * @param reduceDescriptor     aggregates two elements of the same group
     * @param rollUpDescriptor     clears rolled-up dimensions of an element; see its contract
     * @param type                 type of the input and output elements
     */
    public CubeOperator(final List<TransformationDescriptor<Type, ?>> dimensionDescriptors,
                        final ReduceDescriptor<Type> reduceDescriptor,
                        final RollUpDescriptor<Type> rollUpDescriptor,
                        final DataSetType<Type> type) {
        super(dimensionDescriptors, reduceDescriptor, rollUpDescriptor, type, CubeOperator::createGroupingSets);
    }

    /**
     * Creates a new instance from plain functions.
     *
     * @param dimensionFunctions extract the dimensions from the elements
     * @param reduceFunction     aggregates two elements of the same group
     * @param rollUpFunction     clears rolled-up dimensions of an element; see {@link RollUpDescriptor}'s contract
     * @param typeClass          type of the input and output elements
     */
    public CubeOperator(final List<FunctionDescriptor.SerializableFunction<Type, ?>> dimensionFunctions,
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
    public CubeOperator(final CubeOperator<Type> that) {
        super(that);
    }

    /**
     * Creates a CUBE over {@link Record}s whose grouping fields are given by index. Rolled-up fields are set to
     * {@code null}.
     *
     * @param groupingFields   indices of the grouping fields; dimension {@code i} corresponds to
     *                         {@code groupingFields[i]}
     * @param reduceDescriptor aggregates two records of the same group
     * @return the new instance
     */
    public static CubeOperator<Record> forRecords(final int[] groupingFields,
                                                  final ReduceDescriptor<Record> reduceDescriptor) {
        final int[] fields = validateGroupingFields(groupingFields);
        return new CubeOperator<>(recordDimensions(fields), reduceDescriptor, recordRollUp(fields),
                DataSetType.createDefault(Record.class));
    }

    /**
     * Creates a CUBE over {@link Record}s whose grouping fields are given by index. Rolled-up fields are set to
     * {@code null}.
     *
     * @param groupingFields indices of the grouping fields; dimension {@code i} corresponds to
     *                       {@code groupingFields[i]}
     * @param reduceFunction aggregates two records of the same group
     * @return the new instance
     */
    public static CubeOperator<Record> forRecords(final int[] groupingFields,
                                                  final FunctionDescriptor.SerializableBinaryOperator<Record> reduceFunction) {
        return forRecords(groupingFields,
                new ReduceDescriptor<>(Objects.requireNonNull(reduceFunction, "reduceFunction"), Record.class));
    }

    /**
     * Enumerates all subsets of {@code {0, ..., numDimensions - 1}}, from the full set down to the empty set.
     */
    private static List<Set<Integer>> createGroupingSets(final int numDimensions) {
        Validate.isTrue(numDimensions <= MAX_DIMENSIONS,
                "A cube supports at most %d dimensions, but %d were given.", MAX_DIMENSIONS, numDimensions);
        final int numGroupingSets = 1 << numDimensions;
        final List<Set<Integer>> groupingSets = new ArrayList<>(numGroupingSets);
        for (int mask = numGroupingSets - 1; mask >= 0; mask--) {
            final Set<Integer> groupingSet = new HashSet<>();
            for (int dimension = 0; dimension < numDimensions; dimension++) {
                if ((mask & (1 << dimension)) != 0) {
                    groupingSet.add(dimension);
                }
            }
            groupingSets.add(Set.copyOf(groupingSet));
        }
        return groupingSets;
    }
}
