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

import org.apache.wayang.api.sql.calcite.rel.WayangIntersect;
import org.apache.wayang.basic.data.Record;
import org.apache.wayang.basic.operators.IntersectOperator;
import org.apache.wayang.core.plan.wayangplan.Operator;

/**
 * Builds the Wayang plan for a {@link WayangIntersect}.
 *
 * <p>SQL {@code INTERSECT} keeps every row that occurs on both sides and drops duplicates, which is exactly what
 * {@link IntersectOperator} does. The branches are folded pairwise because that operator is binary. The
 * {@code ALL} variant would have to keep duplicates per side, so it is rejected rather than answered wrongly.
 */
public class WayangIntersectVisitor extends WayangRelNodeVisitor<WayangIntersect> {

    WayangIntersectVisitor(final WayangRelConverter wayangRelConverter) {
        super(wayangRelConverter);
    }

    @Override
    Operator visit(final WayangIntersect wayangRelNode) {
        if (wayangRelNode.all) {
            throw new UnsupportedOperationException(
                    "INTERSECT ALL is not supported by the SQL API yet, only INTERSECT");
        }

        final List<RelNode> inputs = wayangRelNode.getInputs();

        Operator current = wayangRelConverter.convert(inputs.get(0));
        for (int i = 1; i < inputs.size(); i++) {
            final Operator next = wayangRelConverter.convert(inputs.get(i));

            final IntersectOperator<Record> intersect = new IntersectOperator<>(Record.class);
            current.connectTo(0, intersect, 0);
            next.connectTo(0, intersect, 1);

            current = intersect;
        }

        return current;
    }
}
