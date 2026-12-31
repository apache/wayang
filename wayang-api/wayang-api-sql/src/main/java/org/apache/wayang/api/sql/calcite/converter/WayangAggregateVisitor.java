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

package org.apache.wayang.api.sql.calcite.converter;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.stream.Collectors;

import org.apache.calcite.rel.core.Aggregate;
import org.apache.calcite.rel.core.AggregateCall;
import org.apache.calcite.rel.type.RelDataTypeField;
import org.apache.wayang.api.sql.calcite.converter.functions.AggregateAddCols;
import org.apache.wayang.api.sql.calcite.converter.functions.AggregateGroupingSetsRollUp;
import org.apache.wayang.api.sql.calcite.converter.functions.AggregateFunction;
import org.apache.wayang.api.sql.calcite.converter.functions.AggregateKeyExtractor;
import org.apache.wayang.api.sql.calcite.converter.functions.AggregateGetResult;
import org.apache.wayang.api.sql.calcite.rel.WayangAggregate;

import org.apache.wayang.basic.data.Record;
import org.apache.wayang.basic.function.RollUpDescriptor;
import org.apache.wayang.basic.operators.CubeOperator;
import org.apache.wayang.basic.operators.GlobalReduceOperator;
import org.apache.wayang.basic.operators.GroupingSetsOperator;
import org.apache.wayang.basic.operators.MapOperator;
import org.apache.wayang.basic.operators.ReduceByOperator;
import org.apache.wayang.basic.operators.RollupOperator;
import org.apache.wayang.core.function.ReduceDescriptor;
import org.apache.wayang.core.function.TransformationDescriptor;
import org.apache.wayang.core.plan.wayangplan.Operator;
import org.apache.wayang.core.types.DataSetType;
import org.apache.wayang.core.types.DataUnitType;

public class WayangAggregateVisitor extends WayangRelNodeVisitor<WayangAggregate> {

    WayangAggregateVisitor(final WayangRelConverter wayangRelConverter) {
        super(wayangRelConverter);
    }

    @Override
    Operator visit(final WayangAggregate wayangRelNode) {
        final Operator childOp = wayangRelConverter.convert(wayangRelNode.getInput(0));

        final List<AggregateCall> aggregateCalls = wayangRelNode.getAggCallList();
        for (final AggregateCall aggregateCall : aggregateCalls) {
            if (aggregateCall.hasFilter()) {
                throw new UnsupportedOperationException(
                        "FILTER (WHERE ...) on aggregates is not supported yet: " + aggregateCall);
            }
        }
        final HashSet<Integer> groupingFields = new HashSet<>(wayangRelNode.getGroupSet().asSet());

        final MapOperator<Record, Record> mapOperator = new MapOperator<>(
                new AggregateAddCols(aggregateCalls),
                Record.class,
                Record.class);
        childOp.connectTo(0, mapOperator, 0);

        
        final Operator aggregateOperator;
        final Aggregate.Group groupType = wayangRelNode.getGroupType();

        if (groupType == Aggregate.Group.CUBE) {
            aggregateOperator = this.createGroupingSetsOperator(
                    wayangRelNode, aggregateCalls, wayangRelNode.getGroupSet().toArray(), CubeOperator::new);
        } else if (groupType == Aggregate.Group.ROLLUP) {
            // The order of the ROLLUP columns matters and is encoded in the grouping sets, not in the group set.
            final int[] rollupFields = Aggregate.Group.getRollup(wayangRelNode.getGroupSets()).stream()
                    .mapToInt(Integer::intValue).toArray();
            aggregateOperator = this.createGroupingSetsOperator(
                    wayangRelNode, aggregateCalls, rollupFields, RollupOperator::new);
        } else if (groupType != Aggregate.Group.SIMPLE) {
            throw new UnsupportedOperationException(String.format(
                    "Grouping sets of type %s are not supported yet, only CUBE and ROLLUP are: %s",
                    groupType, wayangRelNode.getGroupSets()));
        } else if (wayangRelNode.getGroupCount() > 0) {
            aggregateOperator = new ReduceByOperator<>(
                    new TransformationDescriptor<>(
                            new AggregateKeyExtractor(groupingFields), Record.class,
                            Object.class),
                    new ReduceDescriptor<>(new AggregateFunction(aggregateCalls),
                            DataUnitType.createGrouped(Record.class),
                            DataUnitType.createBasicUnchecked(Record.class)));
        } else {
            final List<String> reductionFunctions = wayangRelNode.getNamedAggCalls().stream()
                    .map(agg -> agg.left.getAggregation().getName()).toList();

            final List<String> fields = wayangRelNode.getInput().getRowType().getFieldList().stream()
                    .map(RelDataTypeField::getName).toList();

            final List<String> aliases = wayangRelNode.getRowType().getFieldList().stream()
                    .map(RelDataTypeField::getName).toList();

            final String[] reductionStatements = new String[reductionFunctions.size()];

            for (int i = 0; i < reductionStatements.length; i++) {
                // use the aggregate's own arguments: several aggregates can share a column, and COUNT(*) has none
                final List<Integer> argList = aggregateCalls.get(i).getArgList();
                final String arguments = argList.isEmpty() ? "*"
                        : argList.stream().map(fields::get).collect(Collectors.joining(", "));
                reductionStatements[i] = reductionFunctions.get(i) + "(" + arguments + ") AS " + aliases.get(i);
            }

            aggregateOperator = new GlobalReduceOperator<>(
                    new ReduceDescriptor<>(new AggregateFunction(aggregateCalls),
                            DataUnitType.createGrouped(Record.class),
                            DataUnitType.createBasicUnchecked(Record.class))
                            .withSqlImplementation(
                                    Arrays.stream(reductionStatements).collect(Collectors.joining(","))));
        }

        mapOperator.connectTo(0, aggregateOperator, 0);

        final MapOperator<Record, Record> mapOperator2 = new MapOperator<>(
                new AggregateGetResult(aggregateCalls, groupingFields),
                Record.class,
                Record.class);
        aggregateOperator.connectTo(0, mapOperator2, 0);

        return mapOperator2;
    }

    /**
     * Constructor of a {@link GroupingSetsOperator} over {@link Record}s, e.g., {@code CubeOperator::new}.
     */
    @FunctionalInterface
    private interface GroupingSetsOperatorFactory {
        GroupingSetsOperator<Record> create(List<TransformationDescriptor<Record, ?>> dimensionDescriptors,
                                            ReduceDescriptor<Record> reduceDescriptor,
                                            RollUpDescriptor<Record> rollUpDescriptor,
                                            DataSetType<Record> type);
    }

    /**
     * Creates a {@link GroupingSetsOperator} for {@code GROUP BY CUBE(...)} or {@code GROUP BY ROLLUP(...)}. It
     * works on the records produced by {@link AggregateAddCols}, so it reuses the {@link AggregateFunction} of plain
     * aggregates; the {@link AggregateGroupingSetsRollUp} clears rolled-up grouping fields and fills in
     * {@code GROUPING(...)} columns.
     *
     * @param groupingFields input field indices of the dimensions, in dimension order
     * @param factory        creates the concrete operator
     */
    private Operator createGroupingSetsOperator(final WayangAggregate wayangRelNode,
                                                final List<AggregateCall> aggregateCalls,
                                                final int[] groupingFields,
                                                final GroupingSetsOperatorFactory factory) {
        final int numInputFields = wayangRelNode.getInput().getRowType().getFieldCount();

        final List<TransformationDescriptor<Record, ?>> dimensions = new ArrayList<>(groupingFields.length);
        for (final int field : groupingFields) {
            dimensions.add(new TransformationDescriptor<>(record -> record.getField(field), Record.class, Object.class));
        }

        return factory.create(
                dimensions,
                new ReduceDescriptor<>(new AggregateFunction(aggregateCalls),
                        DataUnitType.createGrouped(Record.class),
                        DataUnitType.createBasicUnchecked(Record.class)),
                new RollUpDescriptor<>(new AggregateGroupingSetsRollUp(groupingFields, aggregateCalls, numInputFields),
                        Record.class),
                DataSetType.createDefault(Record.class));
    }
}