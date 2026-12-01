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

import org.apache.wayang.basic.function.RollUpDescriptor;
import org.apache.wayang.basic.operators.RollupOperator;
import org.apache.wayang.core.api.Configuration;
import org.apache.wayang.core.function.ReduceDescriptor;
import org.apache.wayang.core.function.TransformationDescriptor;
import org.apache.wayang.core.optimizer.OptimizationContext;
import org.apache.wayang.core.optimizer.costs.LoadProfileEstimator;
import org.apache.wayang.core.plan.wayangplan.ExecutionOperator;
import org.apache.wayang.core.platform.ChannelDescriptor;
import org.apache.wayang.core.platform.ChannelInstance;
import org.apache.wayang.core.platform.lineage.ExecutionLineageNode;
import org.apache.wayang.core.types.DataSetType;
import org.apache.wayang.core.util.Tuple;
import org.apache.wayang.java.execution.JavaExecutor;

import java.util.Collection;
import java.util.List;
import java.util.Optional;

/**
 * Java implementation of the {@link RollupOperator}; see {@link GroupingSetsExecution} for how it is executed.
 */
public class JavaRollupOperator<Type>
        extends RollupOperator<Type>
        implements JavaExecutionOperator {

    /**
     * Creates a new instance.
     *
     * @param dimensionDescriptors extract the dimensions from the elements, from the coarsest to the finest
     * @param reduceDescriptor     aggregates two elements of the same group
     * @param rollUpDescriptor     clears rolled-up dimensions of an element
     * @param type                 type of the input and output elements
     */
    public JavaRollupOperator(List<TransformationDescriptor<Type, ?>> dimensionDescriptors,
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
    public JavaRollupOperator(RollupOperator<Type> that) {
        super(that);
    }

    @Override
    public Tuple<Collection<ExecutionLineageNode>, Collection<ChannelInstance>> evaluate(
            ChannelInstance[] inputs,
            ChannelInstance[] outputs,
            JavaExecutor javaExecutor,
            OptimizationContext.OperatorContext operatorContext) {
        return GroupingSetsExecution.evaluate(this, inputs, outputs, javaExecutor, operatorContext);
    }

    @Override
    public String getLoadProfileEstimatorConfigurationKey() {
        return "wayang.java.rollup.load";
    }

    @Override
    public Optional<LoadProfileEstimator> createLoadProfileEstimator(Configuration configuration) {
        return GroupingSetsExecution.nestUdfEstimators(
                JavaExecutionOperator.super.createLoadProfileEstimator(configuration), this, configuration);
    }

    @Override
    protected ExecutionOperator createCopy() {
        return new JavaRollupOperator<>(
                this.getDimensionDescriptors(), this.getReduceDescriptor(), this.getRollUpDescriptor(), this.getType());
    }

    @Override
    public List<ChannelDescriptor> getSupportedInputChannels(int index) {
        return GroupingSetsExecution.getSupportedInputChannels(this, index);
    }

    @Override
    public List<ChannelDescriptor> getSupportedOutputChannels(int index) {
        return GroupingSetsExecution.getSupportedOutputChannels(this, index);
    }
}
