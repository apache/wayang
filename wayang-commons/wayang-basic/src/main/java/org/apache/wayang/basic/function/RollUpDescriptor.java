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

import org.apache.wayang.core.function.FunctionDescriptor;
import org.apache.wayang.core.optimizer.costs.LoadEstimator;
import org.apache.wayang.core.optimizer.costs.LoadProfileEstimator;
import org.apache.wayang.core.optimizer.costs.NestableLoadProfileEstimator;
import org.apache.wayang.core.types.BasicDataUnitType;
import org.apache.wayang.core.types.DataUnitType;

import java.io.Serializable;
import java.util.Objects;
import java.util.Set;
import java.util.function.BiFunction;

/**
 * Describes how a CUBE rolls up dimensions of an element: given an element and the positions of the dimensions to
 * roll up, it produces an element in which those dimensions are cleared (e.g., set to {@code null}).
 * <p>
 * <b>Contract:</b> the function must return a <i>new</i> element and must not modify its input. It is also invoked
 * with an empty set of dimensions, in which case it must return an equal copy of the element. This allows the cube
 * to feed every input element into several grouping sets even if the reduce function mutates its arguments.
 *
 * @param <Type> type of the elements
 */
public class RollUpDescriptor<Type> extends FunctionDescriptor {

    /**
     * A serializable roll-up function: {@code (element, rolledUpDimensions) -> fresh element}.
     */
    @FunctionalInterface
    public interface SerializableRollUpFunction<Type> extends BiFunction<Type, Set<Integer>, Type>, Serializable {
    }

    private final SerializableRollUpFunction<Type> javaImplementation;

    private final BasicDataUnitType<Type> type;

    public RollUpDescriptor(final SerializableRollUpFunction<Type> javaImplementation, final Class<Type> typeClass) {
        this(javaImplementation, DataUnitType.createBasic(typeClass));
    }

    public RollUpDescriptor(final SerializableRollUpFunction<Type> javaImplementation,
                            final BasicDataUnitType<Type> type) {
        this(javaImplementation, type, new NestableLoadProfileEstimator(
                LoadEstimator.createFallback(1, 1),
                LoadEstimator.createFallback(1, 1)
        ));
    }

    public RollUpDescriptor(final SerializableRollUpFunction<Type> javaImplementation,
                            final BasicDataUnitType<Type> type,
                            final LoadProfileEstimator loadProfileEstimator) {
        super(loadProfileEstimator);
        this.javaImplementation = Objects.requireNonNull(javaImplementation, "javaImplementation");
        this.type = Objects.requireNonNull(type, "type");
    }

    public SerializableRollUpFunction<Type> getJavaImplementation() {
        return this.javaImplementation;
    }

    /**
     * @return the type of both the input and the output elements
     */
    public BasicDataUnitType<Type> getType() {
        return this.type;
    }

    @Override
    public String toString() {
        return String.format("%s[%s]", this.getClass().getSimpleName(), this.javaImplementation);
    }
}
