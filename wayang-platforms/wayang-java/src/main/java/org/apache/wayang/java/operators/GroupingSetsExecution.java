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
import org.apache.wayang.java.channels.CollectionChannel;
import org.apache.wayang.java.channels.JavaChannelInstance;
import org.apache.wayang.java.channels.StreamChannel;
import org.apache.wayang.java.execution.JavaExecutor;

import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.BinaryOperator;
import java.util.stream.Collectors;

/**
 * Java execution logic shared by all {@link GroupingSetsOperator}s ({@link JavaCubeOperator},
 * {@link JavaRollupOperator}), which differ only in their grouping sets.
 * <p>
 * Every input element is expanded by a {@link GroupingSetsExpander} into one rolled-up copy per grouping set, keyed by
 * its {@link GroupingKey}. The copies are then reduced per key.
 */
final class GroupingSetsExecution {

    private GroupingSetsExecution() {
    }

    static <Type, Op extends GroupingSetsOperator<Type> & JavaExecutionOperator>
    Tuple<Collection<ExecutionLineageNode>, Collection<ChannelInstance>> evaluate(
            Op operator,
            ChannelInstance[] inputs,
            ChannelInstance[] outputs,
            JavaExecutor javaExecutor,
            OptimizationContext.OperatorContext operatorContext) {
        assert inputs.length == operator.getNumInputs();
        assert outputs.length == operator.getNumOutputs();

        final GroupingSetsExpander<Type> expander = GroupingSetsExpander.of(operator);
        final BinaryOperator<Type> reduceFunction = javaExecutor.getCompiler().compile(operator.getReduceDescriptor());
        JavaExecutor.openFunction(operator, reduceFunction, inputs, operatorContext);

        final Map<GroupingKey, Type> reductionResult = ((JavaChannelInstance) inputs[0]).<Type>provideStream()
                .flatMap(element -> expander.expand(element).stream())
                .collect(Collectors.toMap(entry -> entry.field0, entry -> entry.field1, reduceFunction));
        ((CollectionChannel.Instance) outputs[0]).accept(reductionResult.values());

        return ExecutionOperator.modelEagerExecution(inputs, outputs, operatorContext);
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

    static List<ChannelDescriptor> getSupportedInputChannels(GroupingSetsOperator<?> operator, int index) {
        assert index <= operator.getNumInputs() || (index == 0 && operator.getNumInputs() == 0);
        if (operator.getInput(index).isBroadcast()) return Collections.singletonList(CollectionChannel.DESCRIPTOR);
        return Arrays.asList(CollectionChannel.DESCRIPTOR, StreamChannel.DESCRIPTOR);
    }

    static List<ChannelDescriptor> getSupportedOutputChannels(GroupingSetsOperator<?> operator, int index) {
        assert index <= operator.getNumOutputs() || (index == 0 && operator.getNumOutputs() == 0);
        return Collections.singletonList(CollectionChannel.DESCRIPTOR);
    }
}
