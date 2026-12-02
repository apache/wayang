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

package org.apache.wayang.flink.mapping;

import org.apache.wayang.basic.function.RollUpDescriptor;
import org.apache.wayang.basic.operators.RollupOperator;
import org.apache.wayang.core.function.ReduceDescriptor;
import org.apache.wayang.core.mapping.Mapping;
import org.apache.wayang.core.mapping.OperatorPattern;
import org.apache.wayang.core.mapping.PlanTransformation;
import org.apache.wayang.core.mapping.ReplacementSubplanFactory;
import org.apache.wayang.core.mapping.SubplanPattern;
import org.apache.wayang.core.types.DataSetType;
import org.apache.wayang.flink.operators.FlinkRollupOperator;
import org.apache.wayang.flink.platform.FlinkPlatform;

import java.util.Collection;
import java.util.Collections;

/**
 * Mapping from {@link RollupOperator} to {@link FlinkRollupOperator}.
 * <p>
 * Note that {@link RollupOperator} is a subclass of {@link org.apache.wayang.basic.operators.ReduceByOperator}, but
 * since {@link ReduceByMapping} does not match subclasses, a rollup is never mistaken for a plain reduce-by.
 */
@SuppressWarnings("unchecked")
public class RollupMapping implements Mapping {

    @Override
    public Collection<PlanTransformation> getTransformations() {
        return Collections.singleton(new PlanTransformation(
                this.createSubplanPattern(),
                this.createReplacementSubplanFactory(),
                FlinkPlatform.getInstance()
        ));
    }

    private SubplanPattern createSubplanPattern() {
        // The RollupOperator rejects null descriptors, so the example operator uses no-op ones. Only its class and
        // slots are relevant for matching.
        final RollupOperator<Void> exampleOperator = new RollupOperator<>(
                Collections.emptyList(),
                new ReduceDescriptor<>((a, b) -> a, Void.class),
                new RollUpDescriptor<>((element, rolledUpDimensions) -> element, Void.class),
                DataSetType.none());
        final OperatorPattern operatorPattern = new OperatorPattern("rollup", exampleOperator, false);
        return SubplanPattern.createSingleton(operatorPattern);
    }

    private ReplacementSubplanFactory createReplacementSubplanFactory() {
        return new ReplacementSubplanFactory.OfSingleOperators<RollupOperator>(
                (matchedOperator, epoch) -> new FlinkRollupOperator<>(matchedOperator).at(epoch)
        );
    }
}
