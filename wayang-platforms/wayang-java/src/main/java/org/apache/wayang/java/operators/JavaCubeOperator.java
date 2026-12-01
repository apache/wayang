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

package org.apache.wayang.java.operators;

import org.apache.wayang.basic.data.GroupingKey;
import org.apache.wayang.basic.data.Tuple2;
import org.apache.wayang.basic.function.RollUpDescriptor;
import org.apache.wayang.basic.operators.CubeOperator;
import org.apache.wayang.core.api.Configuration;
import org.apache.wayang.core.function.ReduceDescriptor;
import org.apache.wayang.core.function.TransformationDescriptor;
import org.apache.wayang.core.optimizer.OptimizationContext;
import org.apache.wayang.core.optimizer.costs.LoadProfileEstimator;
import org.apache.wayang.core.optimizer.costs.LoadProfileEstimators;
import org.apache.wayang.core.plan.wayangplan.ExecutionOperator;
import org.apache.wayang.core.platform.ChannelDescriptor;
import org.apache.wayang.core.platform.ChannelInstance;
import org.apache.wayang.core.platform.lineage.ExecutionLineageNode;
import org.apache.wayang.core.types.DataSetType;
import org.apache.wayang.core.util.Tuple;
import org.apache.wayang.java.channels.CollectionChannel;
import org.apache.wayang.java.channels.JavaChannelInstance;
import org.apache.wayang.java.channels.StreamChannel;
import org.apache.wayang.java.execution.JavaExecutor;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.BiFunction;
import java.util.function.BinaryOperator;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Java implementation of the {@link CubeOperator}.
 * <p>
 * Every input element is expanded into one rolled-up copy per grouping set, keyed by its {@link GroupingKey}. The
 * copies are then reduced per key. As the roll-up yields fresh elements, the reduce function may safely mutate its
 * arguments without affecting the input or other grouping sets.
 */
public class JavaCubeOperator<Type>
        extends CubeOperator<Type>
        implements JavaExecutionOperator {

    /**
     * Creates a new instance.
     *
     * @param dimensionDescriptors extract the dimensions from the elements
     * @param reduceDescriptor     aggregates two elements of the same group
     * @param rollUpDescriptor     clears rolled-up dimensions of an element
     * @param type                 type of the input and output elements
     */
    public JavaCubeOperator(List<TransformationDescriptor<Type, ?>> dimensionDescriptors,
                            ReduceDescriptor<Type> reduceDescriptor,
                            RollUpDescriptor<Type> rollUpDescriptor,
                            DataSetType<Type> type) {
        super(dimensionDescriptors, reduceDescriptor, rollUpDescriptor, type);
    }

    /**
     * Copies an instance (exclusive of broadcasts).
     *
     * @param that that should be copied
     */
    public JavaCubeOperator(CubeOperator<Type> that) {
        super(that);
    }

    @Override
    public Tuple<Collection<ExecutionLineageNode>, Collection<ChannelInstance>> evaluate(
            ChannelInstance[] inputs,
            ChannelInstance[] outputs,
            JavaExecutor javaExecutor,
            OptimizationContext.OperatorContext operatorContext) {
        assert inputs.length == this.getNumInputs();
        assert outputs.length == this.getNumOutputs();

        final List<Function<Type, ?>> dimensionExtractors = new ArrayList<>(this.getNumDimensions());
        for (TransformationDescriptor<Type, ?> dimensionDescriptor : this.getDimensionDescriptors()) {
            dimensionExtractors.add(javaExecutor.getCompiler().compile(dimensionDescriptor));
        }
        final BinaryOperator<Type> reduceFunction = javaExecutor.getCompiler().compile(this.reduceDescriptor);
        final BiFunction<Type, Set<Integer>, Type> rollUpFunction = this.rollUpDescriptor.getJavaImplementation();
        JavaExecutor.openFunction(this, reduceFunction, inputs, operatorContext);

        final List<Set<Integer>> groupingSets = this.getGroupingSets();
        final List<Set<Integer>> rolledUpDimensions = complements(groupingSets, this.getNumDimensions());

        final Map<GroupingKey, Type> reductionResult = ((JavaChannelInstance) inputs[0]).<Type>provideStream()
                .flatMap(element -> expand(element, dimensionExtractors, groupingSets, rolledUpDimensions, rollUpFunction))
                .collect(Collectors.toMap(entry -> entry.field0, entry -> entry.field1, reduceFunction));
        ((CollectionChannel.Instance) outputs[0]).accept(reductionResult.values());

        return ExecutionOperator.modelEagerExecution(inputs, outputs, operatorContext);
    }

    /**
     * Expands an element into one (grouping key, rolled-up copy) pair per grouping set.
     */
    private static <Type> Stream<Tuple2<GroupingKey, Type>> expand(
            Type element,
            List<Function<Type, ?>> dimensionExtractors,
            List<Set<Integer>> groupingSets,
            List<Set<Integer>> rolledUpDimensions,
            BiFunction<Type, Set<Integer>, Type> rollUpFunction) {
        final List<Object> dimensionValues = new ArrayList<>(dimensionExtractors.size());
        for (Function<Type, ?> dimensionExtractor : dimensionExtractors) {
            dimensionValues.add(dimensionExtractor.apply(element));
        }

        final List<Tuple2<GroupingKey, Type>> expansion = new ArrayList<>(groupingSets.size());
        for (int i = 0; i < groupingSets.size(); i++) {
            final Set<Integer> groupingSet = groupingSets.get(i);
            final List<Object> keyValues = new ArrayList<>(dimensionValues);
            for (int rolledUpDimension : rolledUpDimensions.get(i)) {
                keyValues.set(rolledUpDimension, null);
            }
            expansion.add(new Tuple2<>(
                    new GroupingKey(groupingSet, keyValues),
                    rollUpFunction.apply(element, rolledUpDimensions.get(i))));
        }
        return expansion.stream();
    }

    /**
     * Computes, for each grouping set, the set of dimensions that it rolls up.
     */
    private static List<Set<Integer>> complements(List<Set<Integer>> groupingSets, int numDimensions) {
        final List<Set<Integer>> complements = new ArrayList<>(groupingSets.size());
        for (Set<Integer> groupingSet : groupingSets) {
            final Set<Integer> complement = new HashSet<>();
            for (int dimension = 0; dimension < numDimensions; dimension++) {
                if (!groupingSet.contains(dimension)) complement.add(dimension);
            }
            complements.add(Set.copyOf(complement));
        }
        return complements;
    }

    @Override
    public String getLoadProfileEstimatorConfigurationKey() {
        return "wayang.java.cube.load";
    }

    @Override
    public Optional<LoadProfileEstimator> createLoadProfileEstimator(Configuration configuration) {
        final Optional<LoadProfileEstimator> optEstimator =
                JavaExecutionOperator.super.createLoadProfileEstimator(configuration);
        for (TransformationDescriptor<Type, ?> dimensionDescriptor : this.getDimensionDescriptors()) {
            LoadProfileEstimators.nestUdfEstimator(optEstimator, dimensionDescriptor, configuration);
        }
        LoadProfileEstimators.nestUdfEstimator(optEstimator, this.reduceDescriptor, configuration);
        LoadProfileEstimators.nestUdfEstimator(optEstimator, this.rollUpDescriptor, configuration);
        return optEstimator;
    }

    @Override
    protected ExecutionOperator createCopy() {
        return new JavaCubeOperator<>(
                this.getDimensionDescriptors(), this.getReduceDescriptor(), this.getRollUpDescriptor(), this.getType());
    }

    @Override
    public List<ChannelDescriptor> getSupportedInputChannels(int index) {
        assert index <= this.getNumInputs() || (index == 0 && this.getNumInputs() == 0);
        if (this.getInput(index).isBroadcast()) return Collections.singletonList(CollectionChannel.DESCRIPTOR);
        return Arrays.asList(CollectionChannel.DESCRIPTOR, StreamChannel.DESCRIPTOR);
    }

    @Override
    public List<ChannelDescriptor> getSupportedOutputChannels(int index) {
        assert index <= this.getNumOutputs() || (index == 0 && this.getNumOutputs() == 0);
        return Collections.singletonList(CollectionChannel.DESCRIPTOR);
    }
}
