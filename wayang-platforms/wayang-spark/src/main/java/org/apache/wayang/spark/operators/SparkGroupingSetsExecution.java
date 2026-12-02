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

package org.apache.wayang.spark.operators;

import org.apache.spark.api.java.JavaPairRDD;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.function.Function2;
import org.apache.spark.api.java.function.PairFlatMapFunction;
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
import org.apache.wayang.spark.channels.BroadcastChannel;
import org.apache.wayang.spark.channels.RddChannel;
import org.apache.wayang.spark.execution.SparkExecutor;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;

/**
 * Spark execution logic shared by all {@link GroupingSetsOperator}s ({@link SparkCubeOperator},
 * {@link SparkRollupOperator}), which differ only in their grouping sets.
 * <p>
 * Every input element is expanded by a {@link GroupingSetsExpander} into one rolled-up copy per grouping set, keyed by
 * its {@link GroupingKey}. The copies are then reduced per key with {@link JavaPairRDD#reduceByKey}, which pre-aggregates
 * them before the shuffle.
 */
final class SparkGroupingSetsExecution {

    private SparkGroupingSetsExecution() {
    }

    static <Type, Op extends GroupingSetsOperator<Type> & SparkExecutionOperator>
    Tuple<Collection<ExecutionLineageNode>, Collection<ChannelInstance>> evaluate(
            Op operator,
            ChannelInstance[] inputs,
            ChannelInstance[] outputs,
            SparkExecutor sparkExecutor,
            OptimizationContext.OperatorContext operatorContext) {
        assert inputs.length == operator.getNumInputs();
        assert outputs.length == operator.getNumOutputs();

        final RddChannel.Instance input = (RddChannel.Instance) inputs[0];
        final RddChannel.Instance output = (RddChannel.Instance) outputs[0];

        final Function2<Type, Type, Type> reduceFunction = sparkExecutor.getCompiler()
                .compile(operator.getReduceDescriptor(), operator, operatorContext, inputs);

        final JavaPairRDD<GroupingKey, Type> expandedRdd = input.<Type>provideRdd()
                .flatMapToPair(new Expander<>(GroupingSetsExpander.of(operator)));
        operator.name(expandedRdd);
        final JavaPairRDD<GroupingKey, Type> reducedRdd =
                expandedRdd.reduceByKey(reduceFunction, sparkExecutor.getNumDefaultPartitions());
        operator.name(reducedRdd);
        final JavaRDD<Type> outputRdd = reducedRdd.values();
        operator.name(outputRdd);

        output.accept(outputRdd, sparkExecutor);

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

    /**
     * Like {@link SparkReduceByOperator}, the main input is an RDD and further inputs are broadcasts for the UDFs.
     */
    static List<ChannelDescriptor> getSupportedInputChannels(int index) {
        if (index == 0) {
            return Arrays.asList(RddChannel.UNCACHED_DESCRIPTOR, RddChannel.CACHED_DESCRIPTOR);
        }
        return Collections.singletonList(BroadcastChannel.DESCRIPTOR);
    }

    static List<ChannelDescriptor> getSupportedOutputChannels() {
        return Collections.singletonList(RddChannel.UNCACHED_DESCRIPTOR);
    }

    /**
     * Adapts a {@link GroupingSetsExpander} to Spark.
     */
    private static final class Expander<Type> implements PairFlatMapFunction<Type, GroupingKey, Type> {

        private final GroupingSetsExpander<Type> expander;

        Expander(GroupingSetsExpander<Type> expander) {
            this.expander = expander;
        }

        @Override
        public Iterator<scala.Tuple2<GroupingKey, Type>> call(Type element) {
            final List<Tuple2<GroupingKey, Type>> expansion = this.expander.expand(element);
            final List<scala.Tuple2<GroupingKey, Type>> pairs = new ArrayList<>(expansion.size());
            for (Tuple2<GroupingKey, Type> keyedElement : expansion) {
                pairs.add(new scala.Tuple2<>(keyedElement.field0, keyedElement.field1));
            }
            return pairs.iterator();
        }
    }
}
