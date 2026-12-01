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
import org.apache.wayang.basic.data.GroupingKey;
import org.apache.wayang.basic.data.Record;
import org.apache.wayang.basic.function.RollUpDescriptor;
import org.apache.wayang.core.api.Configuration;
import org.apache.wayang.core.function.FunctionDescriptor;
import org.apache.wayang.core.function.ReduceDescriptor;
import org.apache.wayang.core.function.TransformationDescriptor;
import org.apache.wayang.core.optimizer.cardinality.CardinalityEstimator;
import org.apache.wayang.core.optimizer.cardinality.DefaultCardinalityEstimator;
import org.apache.wayang.core.types.DataSetType;
import org.apache.wayang.core.types.DataUnitType;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/**
 * This operator computes a CUBE: it aggregates the elements of a data set once for every subset of a list of
 * dimensions (i.e., for {@code 2^n} grouping sets for {@code n} dimensions).
 * <p>
 * Dimensions are addressed by their position in {@link #getDimensionDescriptors()}. For each grouping set, the
 * dimensions that are not part of it are cleared via the {@link RollUpDescriptor}, and the resulting elements are
 * reduced per {@link GroupingKey} with the {@link ReduceDescriptor}. The output therefore contains one element per
 * grouping set and group.
 * <p>
 * The inherited {@link #getKeyDescriptor()} describes the finest grouping set, i.e., all dimensions.
 *
 * @param <Type> type of the input and output elements
 */
public class CubeOperator<Type> extends ReduceByOperator<Type, GroupingKey> {

    /**
     * Upper bound on the number of dimensions, as the number of grouping sets grows exponentially.
     */
    public static final int MAX_DIMENSIONS = 30;

    protected final List<TransformationDescriptor<Type, ?>> dimensionDescriptors;

    protected final RollUpDescriptor<Type> rollUpDescriptor;

    private final List<Set<Integer>> groupingSets;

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
        super(
                createKeyDescriptor(List.copyOf(Objects.requireNonNull(dimensionDescriptors, "dimensionDescriptors")),
                        Objects.requireNonNull(type, "type")),
                Objects.requireNonNull(reduceDescriptor, "reduceDescriptor"),
                type);
        this.dimensionDescriptors = List.copyOf(dimensionDescriptors);
        this.rollUpDescriptor = Objects.requireNonNull(rollUpDescriptor, "rollUpDescriptor");
        this.groupingSets = createGroupingSets(this.dimensionDescriptors.size());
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
                toDimensionDescriptors(Objects.requireNonNull(dimensionFunctions, "dimensionFunctions"), typeClass),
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
        this.dimensionDescriptors = that.getDimensionDescriptors();
        this.rollUpDescriptor = that.getRollUpDescriptor();
        this.groupingSets = that.getGroupingSets();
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

        final List<TransformationDescriptor<Record, ?>> dimensions = new ArrayList<>(fields.length);
        for (final int field : fields) {
            dimensions.add(new TransformationDescriptor<>(record -> record.getField(field), Record.class, Object.class));
        }

        final RollUpDescriptor<Record> rollUp = new RollUpDescriptor<>(
                (record, rolledUpDimensions) -> {
                    final Record copy = record.copy();
                    for (final int dimension : rolledUpDimensions) {
                        copy.setField(fields[dimension], null);
                    }
                    return copy;
                },
                Record.class);

        return new CubeOperator<>(dimensions, reduceDescriptor, rollUp, DataSetType.createDefault(Record.class));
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
     * @return the dimension extractors (unmodifiable); dimension {@code i} is at position {@code i}
     */
    public List<TransformationDescriptor<Type, ?>> getDimensionDescriptors() {
        return this.dimensionDescriptors;
    }

    public int getNumDimensions() {
        return this.dimensionDescriptors.size();
    }

    public RollUpDescriptor<Type> getRollUpDescriptor() {
        return this.rollUpDescriptor;
    }

    /**
     * Provides all grouping sets of this cube, starting with the finest one (all dimensions) and ending with the
     * grand total (no dimensions).
     *
     * @return the grouping sets as sets of dimension positions (unmodifiable)
     */
    public List<Set<Integer>> getGroupingSets() {
        return this.groupingSets;
    }

    @Override
    public Optional<CardinalityEstimator> createCardinalityEstimator(
            final int outputIndex,
            final Configuration configuration) {
        Validate.inclusiveBetween(0, this.getNumOutputs() - 1, outputIndex);
        final int numGroupingSets = this.groupingSets.size();
        // Like ReduceByOperator, assume that a grouping set retains ~10% of the input elements as groups.
        // TODO: Come up with a decent way to estimate the "distinctness" of the dimensions.
        return Optional.of(new DefaultCardinalityEstimator(
                0.5d,
                1,
                this.isSupportingBroadcastInputs(),
                inputCards -> (long) (inputCards[0] * 0.1 * numGroupingSets)));
    }

    private static <Type> TransformationDescriptor<Type, GroupingKey> createKeyDescriptor(
            final List<TransformationDescriptor<Type, ?>> dimensionDescriptors,
            final DataSetType<Type> type) {
        Validate.isTrue(dimensionDescriptors.size() <= MAX_DIMENSIONS,
                "A cube supports at most %d dimensions, but %d were given.",
                MAX_DIMENSIONS, dimensionDescriptors.size());
        return new TransformationDescriptor<>(
                new FinestGroupingKeyExtractor<>(dimensionDescriptors),
                type.getDataUnitType().toBasicDataUnitType(),
                DataUnitType.createBasic(GroupingKey.class));
    }

    /**
     * Enumerates all subsets of {@code {0, ..., numDimensions - 1}}, from the full set down to the empty set.
     */
    private static List<Set<Integer>> createGroupingSets(final int numDimensions) {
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
        return Collections.unmodifiableList(groupingSets);
    }

    @SuppressWarnings("unchecked")
    private static <Type> List<TransformationDescriptor<Type, ?>> toDimensionDescriptors(
            final List<FunctionDescriptor.SerializableFunction<Type, ?>> dimensionFunctions,
            final Class<Type> typeClass) {
        final List<TransformationDescriptor<Type, ?>> dimensionDescriptors = new ArrayList<>(dimensionFunctions.size());
        for (final FunctionDescriptor.SerializableFunction<Type, ?> function : dimensionFunctions) {
            dimensionDescriptors.add(new TransformationDescriptor<>(
                    (FunctionDescriptor.SerializableFunction<Type, Object>) Objects.requireNonNull(function),
                    typeClass,
                    Object.class));
        }
        return dimensionDescriptors;
    }

    private static int[] validateGroupingFields(final int[] groupingFields) {
        final int[] fields = Objects.requireNonNull(groupingFields, "groupingFields").clone();
        final Set<Integer> seen = new HashSet<>();
        for (final int field : fields) {
            Validate.isTrue(field >= 0, "Grouping fields must not be negative, but got %s.", Arrays.toString(fields));
            Validate.isTrue(seen.add(field), "Grouping fields must be distinct, but got %s.", Arrays.toString(fields));
        }
        return fields;
    }

    /**
     * Extracts the {@link GroupingKey} of the finest grouping set, i.e., over all dimensions.
     */
    private static class FinestGroupingKeyExtractor<Type> implements FunctionDescriptor.SerializableFunction<Type, GroupingKey> {

        private final List<TransformationDescriptor<Type, ?>> dimensionDescriptors;

        private final Set<Integer> allDimensions;

        FinestGroupingKeyExtractor(final List<TransformationDescriptor<Type, ?>> dimensionDescriptors) {
            this.dimensionDescriptors = dimensionDescriptors;
            final Set<Integer> allDimensions = new HashSet<>();
            for (int dimension = 0; dimension < dimensionDescriptors.size(); dimension++) {
                allDimensions.add(dimension);
            }
            this.allDimensions = Set.copyOf(allDimensions);
        }

        @Override
        public GroupingKey apply(final Type element) {
            final List<Object> values = new ArrayList<>(this.dimensionDescriptors.size());
            for (final TransformationDescriptor<Type, ?> dimensionDescriptor : this.dimensionDescriptors) {
                values.add(dimensionDescriptor.getJavaImplementation().apply(element));
            }
            return new GroupingKey(this.allDimensions, values);
        }
    }
}
