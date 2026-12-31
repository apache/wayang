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

package org.apache.wayang.api.sql.calcite.converter.functions;

import java.util.List;
import java.util.Objects;

import org.apache.calcite.rex.RexNode;
import org.apache.calcite.runtime.SqlFunctions;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.wayang.core.function.FunctionDescriptor;
import org.apache.wayang.core.function.FunctionDescriptor.SerializableFunction;
import org.apache.wayang.basic.data.Record;

public class ProjectMapFuncImpl implements
        FunctionDescriptor.SerializableFunction<Record, Record> {

    private final List<Node> projectionSyntaxTrees;

    public ProjectMapFuncImpl(final List<RexNode> projects) {
        final ProjectCallTreeFactory treeFactory = new ProjectCallTreeFactory();
        this.projectionSyntaxTrees = projects.stream().map(treeFactory::fromRexNode).toList();
    }

    class ProjectCallTreeFactory implements CallTreeFactory {
        private static final SqlFunctions.LikeFunction LIKE_FUNCTION = new SqlFunctions.LikeFunction();

        public SerializableFunction<List<Object>, Object> deriveOperation(final SqlKind kind, final SqlTypeName returnType) {
            return input ->
                switch (kind) {
                    case PLUS   -> asDouble(input.get(0)) + asDouble(input.get(1));
                    case MINUS  -> asDouble(input.get(0)) - asDouble(input.get(1));
                    case TIMES  -> asDouble(input.get(0)) * asDouble(input.get(1));
                    case DIVIDE -> asDouble(input.get(0)) / asDouble(input.get(1));
                    case NOT -> input.get(0) == null ? null : !(boolean) input.get(0);
                    case IS_NULL -> input.get(0) == null;
                    case IS_NOT_NULL -> input.get(0) != null;
                    case LIKE -> like(
                            (String) input.get(0),
                            (String) input.get(1),
                            input.size() == 3 ? (String) input.get(2) : null);
                    case EQUALS -> isEqualTo(input.get(0), input.get(1));
                    case NOT_EQUALS -> {
                        final Boolean eq = isEqualTo(input.get(0), input.get(1));
                        yield eq == null ? null : !eq;
                    }
                    case GREATER_THAN -> {
                        final Integer cmp = compare(input.get(0), input.get(1));
                        yield cmp == null ? null : cmp > 0;
                    }
                    case LESS_THAN -> {
                        final Integer cmp = compare(input.get(0), input.get(1));
                        yield cmp == null ? null : cmp < 0;
                    }
                    case GREATER_THAN_OR_EQUAL -> {
                        final Integer cmp = compare(input.get(0), input.get(1));
                        yield cmp == null ? null : cmp >= 0;
                    }
                    case LESS_THAN_OR_EQUAL -> {
                        final Integer cmp = compare(input.get(0), input.get(1));
                        yield cmp == null ? null : cmp <= 0;
                    }
                    case AND -> input.stream().allMatch(Boolean.TRUE::equals);
                    case OR -> input.stream().anyMatch(Boolean.TRUE::equals);
                    case CASE -> {
                        for (int i = 0; i < input.size() - 1; i += 2) {
                            if (Boolean.TRUE.equals(input.get(i))) {
                                yield input.get(i + 1);
                            }
                        }
                        yield input.get(input.size() - 1);
                    }
                    default -> throw new UnsupportedOperationException(
                                "Operation not supported in projection function RexCall: " + kind);
            };
        }

        double asDouble(final Object o){
            assert o instanceof Number : "Cannot perform arithmetic on non-numbers: " + o.getClass();
            return ((Number) o).doubleValue();
        }

        private static boolean like(final String s1, final String s2, final String escape) {
            if (s1 == null || s2 == null) {
                return false;
            }
            return escape == null ? LIKE_FUNCTION.like(s1, s2) : LIKE_FUNCTION.like(s1, s2, escape);
        }

        private static Boolean isEqualTo(final Object o1, final Object o2) {
            final Comparable c1 = FilterPredicateImpl.ensureComparable.apply(o1);
            final Comparable c2 = FilterPredicateImpl.ensureComparable.apply(o2);
            return c1 == null || c2 == null ? null : Objects.equals(c1, c2);
        }

        @SuppressWarnings({ "rawtypes", "unchecked" })
        private static Integer compare(final Object o1, final Object o2) {
            final Comparable c1 = FilterPredicateImpl.ensureComparable.apply(o1);
            final Comparable c2 = FilterPredicateImpl.ensureComparable.apply(o2);
            return c1 == null || c2 == null ? null : c1.compareTo(c2);
        }
    }

    @Override
    public Record apply(final Record rec) {
        return new Record(projectionSyntaxTrees.stream().map(call -> call.evaluate(rec)).toArray());
    }
}
