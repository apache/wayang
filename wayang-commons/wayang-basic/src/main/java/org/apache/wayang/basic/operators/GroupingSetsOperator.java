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
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.IntFunction;

/**
 * Base class for operators that aggregate the elements of a data set once per <i>grouping set</i>, i.e., once per
 * subset of a list of dimensions, such as {@link CubeOperator} and {@link RollupOperator}. Subclasses only decide
 * which grouping sets to compute.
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
public abstract class GroupingSetsOperator<Type> extends ReduceByOperator<Type, GroupingKey> {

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
     * @param groupingSetsFactory  creates the grouping sets for a given number of dimensions
     */
    protected GroupingSetsOperator(final List<TransformationDescriptor<Type, ?>> dimensionDescriptors,
                                   final ReduceDescriptor<Type> reduceDescriptor,
                                   final RollUpDescriptor<Type> rollUpDescriptor,
                                   final DataSetType<Type> type,
                                   final IntFunction<List<Set<Integer>>> groupingSetsFactory) {
        super(
                createKeyDescriptor(List.copyOf(Objects.requireNonNull(dimensionDescriptors, "dimensionDescriptors")),
                        Objects.requireNonNull(type, "type")),
                Objects.requireNonNull(reduceDescriptor, "reduceDescriptor"),
                type);
        this.dimensionDescriptors = List.copyOf(dimensionDescriptors);
        this.rollUpDescriptor = Objects.requireNonNull(rollUpDescriptor, "rollUpDescriptor");
        this.groupingSets = validateGroupingSets(
                groupingSetsFactory.apply(this.dimensionDescriptors.size()), this.dimensionDescriptors.size());
    }

    /**
     * Copies an instance (exclusive of broadcasts).
     *
     * @param that that should be copied
     */
    protected GroupingSetsOperator(final GroupingSetsOperator<Type> that) {
        super(that);
        this.dimensionDescriptors = that.getDimensionDescriptors();
        this.rollUpDescriptor = that.getRollUpDescriptor();
        this.groupingSets = that.getGroupingSets();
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
     * Provides the grouping sets of this operator, starting with the finest one (all dimensions) and ending with the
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
        return new TransformationDescriptor<>(
                new FinestGroupingKeyExtractor<>(dimensionDescriptors),
                type.getDataUnitType().toBasicDataUnitType(),
                DataUnitType.createBasic(GroupingKey.class));
    }

    private static List<Set<Integer>> validateGroupingSets(final List<Set<Integer>> groupingSets,
                                                           final int numDimensions) {
        Validate.notEmpty(groupingSets, "There must be at least one grouping set.");
        for (final Set<Integer> groupingSet : groupingSets) {
            for (final int dimension : groupingSet) {
                Validate.isTrue(dimension >= 0 && dimension < numDimensions,
                        "Grouping set %s refers to a dimension outside of [0, %d).", groupingSet, numDimensions);
            }
        }
        return List.copyOf(groupingSets);
    }

    /**
     * Converts plain dimension functions into {@link TransformationDescriptor}s.
     */
    @SuppressWarnings("unchecked")
    protected static <Type> List<TransformationDescriptor<Type, ?>> toDimensionDescriptors(
            final List<FunctionDescriptor.SerializableFunction<Type, ?>> dimensionFunctions,
            final Class<Type> typeClass) {
        Objects.requireNonNull(dimensionFunctions, "dimensionFunctions");
        final List<TransformationDescriptor<Type, ?>> dimensionDescriptors = new ArrayList<>(dimensionFunctions.size());
        for (final FunctionDescriptor.SerializableFunction<Type, ?> function : dimensionFunctions) {
            dimensionDescriptors.add(new TransformationDescriptor<>(
                    (FunctionDescriptor.SerializableFunction<Type, Object>) Objects.requireNonNull(function),
                    typeClass,
                    Object.class));
        }
        return dimensionDescriptors;
    }

    /**
     * Validates and copies {@link Record} grouping field indices: they must be non-negative and distinct.
     */
    protected static int[] validateGroupingFields(final int[] groupingFields) {
        final int[] fields = Objects.requireNonNull(groupingFields, "groupingFields").clone();
        final Set<Integer> seen = new HashSet<>();
        for (final int field : fields) {
            Validate.isTrue(field >= 0, "Grouping fields must not be negative, but got %s.", Arrays.toString(fields));
            Validate.isTrue(seen.add(field), "Grouping fields must be distinct, but got %s.", Arrays.toString(fields));
        }
        return fields;
    }

    /**
     * Creates one dimension per {@link Record} grouping field; dimension {@code i} is {@code fields[i]}.
     */
    protected static List<TransformationDescriptor<Record, ?>> recordDimensions(final int[] fields) {
        final List<TransformationDescriptor<Record, ?>> dimensions = new ArrayList<>(fields.length);
        for (final int field : fields) {
            dimensions.add(new TransformationDescriptor<>(record -> record.getField(field), Record.class, Object.class));
        }
        return dimensions;
    }

    /**
     * Creates a roll-up for {@link Record}s that copies a record and sets its rolled-up grouping fields to
     * {@code null}; dimension {@code i} is {@code fields[i]}.
     */
    protected static RollUpDescriptor<Record> recordRollUp(final int[] fields) {
        return new RollUpDescriptor<>(
                (record, rolledUpDimensions) -> {
                    final Record copy = record.copy();
                    for (final int dimension : rolledUpDimensions) {
                        copy.setField(fields[dimension], null);
                    }
                    return copy;
                },
                Record.class);
    }

    /**
     * Extracts the {@link GroupingKey} of the finest grouping set, i.e., over all dimensions.
     */
    private static class FinestGroupingKeyExtractor<Type>
            implements FunctionDescriptor.SerializableFunction<Type, GroupingKey> {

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
