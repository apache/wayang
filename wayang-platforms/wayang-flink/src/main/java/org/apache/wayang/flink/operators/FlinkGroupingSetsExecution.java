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

package org.apache.wayang.flink.operators;

import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.common.functions.GroupCombineFunction;
import org.apache.flink.api.common.functions.GroupReduceFunction;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.typeinfo.BasicTypeInfo;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.java.DataSet;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.api.java.typeutils.GenericTypeInfo;
import org.apache.flink.api.java.typeutils.ResultTypeQueryable;
import org.apache.flink.util.Collector;
import org.apache.wayang.basic.data.GroupingKey;
import org.apache.wayang.basic.data.Tuple2;
import org.apache.wayang.basic.function.GroupingSetsExpander;
import org.apache.wayang.basic.operators.GroupingSetsOperator;
import org.apache.wayang.core.api.Configuration;
import org.apache.wayang.core.function.TransformationDescriptor;
import org.apache.wayang.core.optimizer.OptimizationContext;
import org.apache.wayang.core.optimizer.costs.LoadProfileEstimator;
import org.apache.wayang.core.optimizer.costs.LoadProfileEstimators;
import org.apache.wayang.core.plan.wayangplan.ExecutionOperator;
import org.apache.wayang.core.platform.ChannelDescriptor;
import org.apache.wayang.core.platform.ChannelInstance;
import org.apache.wayang.core.platform.lineage.ExecutionLineageNode;
import org.apache.wayang.core.util.Tuple;
import org.apache.wayang.flink.channels.DataSetChannel;
import org.apache.wayang.flink.execution.FlinkExecutor;

import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.BinaryOperator;

/**
 * Flink execution logic shared by all {@link GroupingSetsOperator}s ({@link FlinkCubeOperator},
 * {@link FlinkRollupOperator}), which differ only in their grouping sets.
 * <p>
 * Every input element is expanded by a {@link GroupingSetsExpander} into one rolled-up copy per grouping set, keyed by
 * its {@link GroupingKey}. The copies are then reduced per key.
 * <p>
 * Flink only accepts {@link Comparable} generic types as grouping keys, which {@link GroupingKey} cannot be, as its
 * dimension values are arbitrary. Hence, the copies are grouped by the {@link GroupingKey#hashCode() hash code} of
 * their key, and each such group is then reduced in a hash map by the actual {@link GroupingKey}, so that hash
 * collisions are resolved via {@link GroupingKey#equals(Object)}. The group function doubles as a combiner, so that
 * Flink pre-aggregates the copies before shuffling them.
 */
final class FlinkGroupingSetsExecution {

    private FlinkGroupingSetsExecution() {
    }

    @SuppressWarnings("unchecked")
    static <Type, Op extends GroupingSetsOperator<Type> & FlinkExecutionOperator>
    Tuple<Collection<ExecutionLineageNode>, Collection<ChannelInstance>> evaluate(
            Op operator,
            ChannelInstance[] inputs,
            ChannelInstance[] outputs,
            FlinkExecutor flinkExecutor,
            OptimizationContext.OperatorContext operatorContext) {
        assert inputs.length == operator.getNumInputs();
        assert outputs.length == operator.getNumOutputs();

        final DataSetChannel.Instance input = (DataSetChannel.Instance) inputs[0];
        final DataSetChannel.Instance output = (DataSetChannel.Instance) outputs[0];

        final TypeInformation<Tuple2<GroupingKey, Type>> keyedType =
                new GenericTypeInfo<>((Class<Tuple2<GroupingKey, Type>>) (Class<?>) Tuple2.class);
        final TypeInformation<Type> elementType =
                TypeInformation.of(operator.getType().getDataUnitType().getTypeClass());
        final int parallelism = flinkExecutor.fee.getParallelism();

        final DataSet<Type> dataSetOutput = input.<Type>provideDataSet()
                .flatMap(new Expander<>(GroupingSetsExpander.of(operator)))
                .returns(keyedType)
                .groupBy(new KeyHash<>())
                .reduceGroup(new HashReducer<>(operator.getReduceDescriptor().getJavaImplementation()))
                .returns(keyedType)
                .map(new DropKey<>())
                .returns(elementType)
                .setParallelism(parallelism);

        output.accept(dataSetOutput, flinkExecutor);

        return ExecutionOperator.modelLazyExecution(inputs, outputs, operatorContext);
    }

    /**
     * Nests the estimators of all UDFs of the {@code operator} into its main estimator.
     */
    static <Type> Optional<LoadProfileEstimator> nestUdfEstimators(Optional<LoadProfileEstimator> optEstimator,
                                                                    GroupingSetsOperator<Type> operator,
                                                                    Configuration configuration) {
        for (TransformationDescriptor<Type, ?> dimensionDescriptor : operator.getDimensionDescriptors()) {
            LoadProfileEstimators.nestUdfEstimator(optEstimator, dimensionDescriptor, configuration);
        }
        LoadProfileEstimators.nestUdfEstimator(optEstimator, operator.getReduceDescriptor(), configuration);
        LoadProfileEstimators.nestUdfEstimator(optEstimator, operator.getRollUpDescriptor(), configuration);
        return optEstimator;
    }

    static List<ChannelDescriptor> getSupportedInputChannels() {
        return Arrays.asList(DataSetChannel.DESCRIPTOR, DataSetChannel.DESCRIPTOR_MANY);
    }

    static List<ChannelDescriptor> getSupportedOutputChannels() {
        return Collections.singletonList(DataSetChannel.DESCRIPTOR);
    }

    /**
     * Adapts a {@link GroupingSetsExpander} to Flink.
     */
    private static final class Expander<Type> implements FlatMapFunction<Type, Tuple2<GroupingKey, Type>> {

        private final GroupingSetsExpander<Type> expander;

        Expander(GroupingSetsExpander<Type> expander) {
            this.expander = expander;
        }

        @Override
        public void flatMap(Type element, Collector<Tuple2<GroupingKey, Type>> out) {
            for (Tuple2<GroupingKey, Type> keyedElement : this.expander.expand(element)) {
                out.collect(keyedElement);
            }
        }
    }

    /**
     * Selects the hash code of the {@link GroupingKey}, which, unlike the key itself, Flink accepts as a key.
     */
    private static final class KeyHash<Type>
            implements KeySelector<Tuple2<GroupingKey, Type>, Integer>, ResultTypeQueryable<Integer> {

        @Override
        public Integer getKey(Tuple2<GroupingKey, Type> keyedElement) {
            return keyedElement.field0.hashCode();
        }

        @Override
        public TypeInformation<Integer> getProducedType() {
            return BasicTypeInfo.INT_TYPE_INFO;
        }
    }

    /**
     * Reduces a group of keyed elements that share the hash code of their keys per actual {@link GroupingKey}.
     * Serves as a combiner as well, as its input and output types coincide.
     */
    private static final class HashReducer<Type>
            implements GroupReduceFunction<Tuple2<GroupingKey, Type>, Tuple2<GroupingKey, Type>>,
            GroupCombineFunction<Tuple2<GroupingKey, Type>, Tuple2<GroupingKey, Type>> {

        private final BinaryOperator<Type> reduceFunction;

        HashReducer(BinaryOperator<Type> reduceFunction) {
            this.reduceFunction = reduceFunction;
        }

        @Override
        public void reduce(Iterable<Tuple2<GroupingKey, Type>> keyedElements,
                           Collector<Tuple2<GroupingKey, Type>> out) {
            final Map<GroupingKey, Type> reductions = new LinkedHashMap<>();
            for (Tuple2<GroupingKey, Type> keyedElement : keyedElements) {
                reductions.merge(keyedElement.field0, keyedElement.field1, this.reduceFunction);
            }
            for (Map.Entry<GroupingKey, Type> reduction : reductions.entrySet()) {
                out.collect(new Tuple2<>(reduction.getKey(), reduction.getValue()));
            }
        }

        @Override
        public void combine(Iterable<Tuple2<GroupingKey, Type>> keyedElements,
                            Collector<Tuple2<GroupingKey, Type>> out) {
            this.reduce(keyedElements, out);
        }
    }

    /**
     * Strips the {@link GroupingKey} off a reduced element.
     */
    private static final class DropKey<Type> implements MapFunction<Tuple2<GroupingKey, Type>, Type> {

        @Override
        public Type map(Tuple2<GroupingKey, Type> keyedElement) {
            return keyedElement.field1;
        }
    }
}
