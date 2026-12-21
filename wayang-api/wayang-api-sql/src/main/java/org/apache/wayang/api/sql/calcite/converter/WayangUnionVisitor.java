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
 *
 */

package org.apache.wayang.api.sql.calcite.converter;

import java.util.List;

import org.apache.calcite.rel.RelNode;

import org.apache.wayang.api.sql.calcite.rel.WayangUnion;
import org.apache.wayang.basic.data.Record;
import org.apache.wayang.basic.operators.DistinctOperator;
import org.apache.wayang.basic.operators.UnionAllOperator;
import org.apache.wayang.core.plan.wayangplan.Operator;

/**
 * Builds the Wayang plan for a {@link WayangUnion}.
 *
 * <p>The inputs are folded pairwise into {@link UnionAllOperator}s, because that operator is binary while SQL
 * allows any number of branches. A plain {@code UNION} additionally needs the duplicates removed, which is what
 * {@link DistinctOperator} does; {@code UNION ALL} keeps them and skips that step.
 */
public class WayangUnionVisitor extends WayangRelNodeVisitor<WayangUnion> {

    WayangUnionVisitor(final WayangRelConverter wayangRelConverter) {
        super(wayangRelConverter);
    }

    @Override
    Operator visit(final WayangUnion wayangRelNode) {
        final List<RelNode> inputs = wayangRelNode.getInputs();

        Operator current = wayangRelConverter.convert(inputs.get(0));
        for (int i = 1; i < inputs.size(); i++) {
            final Operator next = wayangRelConverter.convert(inputs.get(i));

            final UnionAllOperator<Record> unionAll = new UnionAllOperator<>(Record.class);
            current.connectTo(0, unionAll, 0);
            next.connectTo(0, unionAll, 1);

            current = unionAll;
        }

        if (!wayangRelNode.all) {
            final DistinctOperator<Record> distinct = new DistinctOperator<>(Record.class);
            current.connectTo(0, distinct, 0);
            current = distinct;
        }

        return current;
    }
}
