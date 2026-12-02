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

package org.apache.wayang.spark.mapping;

import org.apache.wayang.basic.data.Record;
import org.apache.wayang.basic.operators.CollectionSource;
import org.apache.wayang.basic.operators.CubeOperator;
import org.apache.wayang.basic.operators.GroupingSetsOperator;
import org.apache.wayang.basic.operators.LocalCallbackSink;
import org.apache.wayang.basic.operators.RollupOperator;
import org.apache.wayang.core.mapping.Mapping;
import org.apache.wayang.core.mapping.PlanTransformation;
import org.apache.wayang.core.plan.wayangplan.Operator;
import org.apache.wayang.core.plan.wayangplan.WayangPlan;
import org.apache.wayang.spark.operators.SparkCubeOperator;
import org.apache.wayang.spark.operators.SparkRollupOperator;
import org.apache.wayang.spark.platform.SparkPlatform;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Test suite for {@link RollupMapping} and {@link CubeMapping}.
 */
class GroupingSetsMappingTest {

    private static RollupOperator<Record> recordRollup() {
        return RollupOperator.forRecords(new int[]{0, 1}, (r1, r2) -> r1);
    }

    private static CubeOperator<Record> recordCube() {
        return CubeOperator.forRecords(new int[]{0, 1}, (r1, r2) -> r1);
    }

    /**
     * Builds the plan {@code source -> operator -> sink}.
     */
    private static WayangPlan planAround(GroupingSetsOperator<Record> operator) {
        final CollectionSource<Record> source = new CollectionSource<>(Collections.emptyList(), Record.class);
        final LocalCallbackSink<Record> sink = LocalCallbackSink.createCollectingSink(new ArrayList<>(), Record.class);
        source.connectTo(0, operator, 0);
        operator.connectTo(0, sink, 0);
        return new WayangPlan(sink);
    }

    /**
     * Applies the {@code mapping} and provides the operator that feeds the plan's sink afterwards.
     */
    private static Operator applyAndGetSinkInput(Mapping mapping, WayangPlan plan) {
        for (PlanTransformation transformation : mapping.getTransformations()) {
            transformation.thatReplaces().transform(plan, Operator.FIRST_EPOCH + 1);
        }
        final Operator sink = plan.getSinks().iterator().next();
        return sink.getEffectiveOccupant(0).getOwner();
    }

    @Test
    void testRollupMappingReplacesRollupOperator() {
        final RollupOperator<Record> rollup = recordRollup();
        final WayangPlan plan = planAround(rollup);

        final Operator replacement = applyAndGetSinkInput(new RollupMapping(), plan);

        assertInstanceOf(SparkRollupOperator.class, replacement);
        final SparkRollupOperator<?> sparkRollup = (SparkRollupOperator<?>) replacement;
        assertSame(rollup.getReduceDescriptor(), sparkRollup.getReduceDescriptor());
        assertSame(rollup.getRollUpDescriptor(), sparkRollup.getRollUpDescriptor());
        assertEquals(rollup.getGroupingSets(), sparkRollup.getGroupingSets());
    }

    @Test
    void testCubeMappingReplacesCubeOperator() {
        final CubeOperator<Record> cube = recordCube();
        final WayangPlan plan = planAround(cube);

        final Operator replacement = applyAndGetSinkInput(new CubeMapping(), plan);

        assertInstanceOf(SparkCubeOperator.class, replacement);
        final SparkCubeOperator<?> sparkCube = (SparkCubeOperator<?>) replacement;
        assertSame(cube.getReduceDescriptor(), sparkCube.getReduceDescriptor());
        assertSame(cube.getRollUpDescriptor(), sparkCube.getRollUpDescriptor());
        assertEquals(cube.getGroupingSets(), sparkCube.getGroupingSets());
    }

    @Test
    void testRollupMappingDoesNotMatchCube() {
        final CubeOperator<Record> cube = recordCube();

        assertSame(cube, applyAndGetSinkInput(new RollupMapping(), planAround(cube)));
    }

    @Test
    void testCubeMappingDoesNotMatchRollup() {
        final RollupOperator<Record> rollup = recordRollup();

        assertSame(rollup, applyAndGetSinkInput(new CubeMapping(), planAround(rollup)));
    }

    /**
     * Both operators are {@link org.apache.wayang.basic.operators.ReduceByOperator}s. A plain reduce-by would only
     * compute the finest grouping set and silently drop all subtotals, so it must never be chosen for them.
     */
    @Test
    void testReduceByMappingDoesNotMatchGroupingSetsOperators() {
        final RollupOperator<Record> rollup = recordRollup();
        final CubeOperator<Record> cube = recordCube();

        assertSame(rollup, applyAndGetSinkInput(new ReduceByMapping(), planAround(rollup)));
        assertSame(cube, applyAndGetSinkInput(new ReduceByMapping(), planAround(cube)));
    }

    @Test
    void testMappingsTargetSpark() {
        for (Mapping mapping : new Mapping[]{new RollupMapping(), new CubeMapping()}) {
            for (PlanTransformation transformation : mapping.getTransformations()) {
                assertEquals(Collections.singletonList(SparkPlatform.getInstance()),
                        new ArrayList<>(transformation.getTargetPlatforms()));
            }
        }
    }

    @Test
    void testMappingsAreRegistered() {
        assertTrue(Mappings.BASIC_MAPPINGS.stream().anyMatch(RollupMapping.class::isInstance),
                "RollupMapping is not registered in Mappings.BASIC_MAPPINGS");
        assertTrue(Mappings.BASIC_MAPPINGS.stream().anyMatch(CubeMapping.class::isInstance),
                "CubeMapping is not registered in Mappings.BASIC_MAPPINGS");
    }
}
