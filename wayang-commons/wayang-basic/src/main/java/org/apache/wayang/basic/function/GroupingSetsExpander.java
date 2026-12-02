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
import org.apache.wayang.basic.data.Tuple2;
import org.apache.wayang.basic.operators.GroupingSetsOperator;
import org.apache.wayang.core.function.TransformationDescriptor;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.function.BiFunction;
import java.util.function.Function;

/**
 * Expands an element of a {@link GroupingSetsOperator} into one (grouping key, rolled-up copy) pair per grouping set.
 * Platforms implement a grouping-sets operator by expanding every input element and reducing the copies per
 * {@link GroupingKey}. As the copies are fresh elements, the reduce function may safely mutate its arguments without
 * affecting the input or other grouping sets.
 * <p>
 * Instances are {@link Serializable}, so that distributed platforms can ship them to their workers.
 *
 * @param <Type> type of the elements
 */
public final class GroupingSetsExpander<Type> implements Serializable {

    private final List<Function<Type, ?>> dimensionExtractors;

    private final List<Set<Integer>> groupingSets;

    private final List<Set<Integer>> rolledUpDimensions;

    private final BiFunction<Type, Set<Integer>, Type> rollUpFunction;

    private GroupingSetsExpander(final List<Function<Type, ?>> dimensionExtractors,
                                 final List<Set<Integer>> groupingSets,
                                 final List<Set<Integer>> rolledUpDimensions,
                                 final BiFunction<Type, Set<Integer>, Type> rollUpFunction) {
        this.dimensionExtractors = dimensionExtractors;
        this.groupingSets = groupingSets;
        this.rolledUpDimensions = rolledUpDimensions;
        this.rollUpFunction = rollUpFunction;
    }

    /**
     * Creates an expander for the grouping sets, dimensions and roll-up of the {@code operator}.
     *
     * @param operator the operator whose elements should be expanded
     * @param <Type>   type of the elements
     * @return the new instance
     */
    public static <Type> GroupingSetsExpander<Type> of(final GroupingSetsOperator<Type> operator) {
        final List<Function<Type, ?>> dimensionExtractors = new ArrayList<>(operator.getNumDimensions());
        for (final TransformationDescriptor<Type, ?> dimensionDescriptor : operator.getDimensionDescriptors()) {
            dimensionExtractors.add(dimensionDescriptor.getJavaImplementation());
        }
        return new GroupingSetsExpander<>(
                dimensionExtractors,
                operator.getGroupingSets(),
                complements(operator.getGroupingSets(), operator.getNumDimensions()),
                operator.getRollUpDescriptor().getJavaImplementation());
    }

    /**
     * Expands an element.
     *
     * @param element the element to expand
     * @return one (grouping key, rolled-up copy) pair per grouping set, in the order of the grouping sets
     */
    public List<Tuple2<GroupingKey, Type>> expand(final Type element) {
        final List<Object> dimensionValues = new ArrayList<>(this.dimensionExtractors.size());
        for (final Function<Type, ?> dimensionExtractor : this.dimensionExtractors) {
            dimensionValues.add(dimensionExtractor.apply(element));
        }

        final List<Tuple2<GroupingKey, Type>> expansion = new ArrayList<>(this.groupingSets.size());
        for (int i = 0; i < this.groupingSets.size(); i++) {
            final List<Object> keyValues = new ArrayList<>(dimensionValues);
            for (final int rolledUpDimension : this.rolledUpDimensions.get(i)) {
                keyValues.set(rolledUpDimension, null);
            }
            expansion.add(new Tuple2<>(
                    new GroupingKey(this.groupingSets.get(i), keyValues),
                    this.rollUpFunction.apply(element, this.rolledUpDimensions.get(i))));
        }
        return expansion;
    }

    /**
     * Computes, for each grouping set, the set of dimensions that it rolls up.
     */
    private static List<Set<Integer>> complements(final List<Set<Integer>> groupingSets, final int numDimensions) {
        final List<Set<Integer>> complements = new ArrayList<>(groupingSets.size());
        for (final Set<Integer> groupingSet : groupingSets) {
            final Set<Integer> complement = new HashSet<>();
            for (int dimension = 0; dimension < numDimensions; dimension++) {
                if (!groupingSet.contains(dimension)) complement.add(dimension);
            }
            complements.add(Set.copyOf(complement));
        }
        return List.copyOf(complements);
    }
}
