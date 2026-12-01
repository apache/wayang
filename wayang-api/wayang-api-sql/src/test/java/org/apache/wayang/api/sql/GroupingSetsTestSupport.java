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

package org.apache.wayang.api.sql;

import org.apache.wayang.api.sql.context.SqlContext;
import org.apache.wayang.basic.data.Record;
import org.apache.wayang.basic.data.Tuple2;
import org.apache.wayang.core.plan.wayangplan.Operator;
import org.apache.wayang.core.plan.wayangplan.PlanTraversal;
import org.apache.wayang.core.plan.wayangplan.WayangPlan;
import org.apache.wayang.java.Java;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Helpers for the SQL grouping-sets tests ({@code CUBE}, {@code ROLLUP}), which run against
 * {@code exampleCube.csv}:
 * <pre>
 * REGION | PRODUCT | AMOUNT
 * EU     | apple   | 10
 * EU     | pear    |  5
 * US     | apple   |  7
 * US     | apple   |  3
 * </pre>
 */
final class GroupingSetsTestSupport {

    static final String TABLE = "/data/exampleCube.csv";

    private GroupingSetsTestSupport() {
    }

    static WayangPlan buildPlan(final String sql) throws Exception {
        final SqlContext sqlContext = SqlToWayangRelTest.createSqlContext(TABLE);
        return SqlToWayangRelTest.buildCollectorAndWayangPlan(sqlContext, sql).field1;
    }

    static List<List<Object>> executeOnJava(final String sql) throws Exception {
        final SqlContext sqlContext = SqlToWayangRelTest.createSqlContext(TABLE);
        final Tuple2<Collection<Record>, WayangPlan> t = SqlToWayangRelTest.buildCollectorAndWayangPlan(sqlContext, sql);
        final WayangPlan plan = t.field1;

        PlanTraversal.upstream().traverse(plan.getSinks()).getTraversedNodes()
                .forEach(node -> node.addTargetPlatform(Java.platform()));
        sqlContext.execute(plan);

        return t.field0.stream().map(GroupingSetsTestSupport::normalize).collect(Collectors.toList());
    }

    static Collection<Operator> operatorsOf(final WayangPlan plan) {
        return PlanTraversal.upstream().traverse(plan.getSinks()).getTraversedNodes();
    }

    /**
     * Converts a {@link Record} into a list in which integral numbers are {@link Long}s and floating-point numbers
     * are {@link Double}s, so that assertions do not depend on the exact numeric types produced by the SQL layer.
     */
    static List<Object> normalize(final Record record) {
        final List<Object> values = new ArrayList<>(record.size());
        for (int i = 0; i < record.size(); i++) {
            values.add(normalizeValue(record.getField(i)));
        }
        return values;
    }

    static Object normalizeValue(final Object value) {
        if (value instanceof Integer || value instanceof Long || value instanceof Short || value instanceof Byte) {
            return ((Number) value).longValue();
        }
        if (value instanceof Float || value instanceof Double) {
            return ((Number) value).doubleValue();
        }
        return value;
    }

    static List<Object> row(final Object... values) {
        return Arrays.stream(values).map(GroupingSetsTestSupport::normalizeValue).collect(Collectors.toList());
    }

    /**
     * Compares two collections as multisets, i.e., ignoring order but respecting duplicates.
     */
    static void assertSameMultiset(final Collection<List<Object>> expected, final Collection<List<Object>> actual) {
        final Map<List<Object>, Long> expectedCounts = expected.stream()
                .collect(Collectors.groupingBy(Function.identity(), HashMap::new, Collectors.counting()));
        final Map<List<Object>, Long> actualCounts = actual.stream()
                .collect(Collectors.groupingBy(Function.identity(), HashMap::new, Collectors.counting()));
        assertEquals(expectedCounts, actualCounts, () -> String.format("Expected %s but got %s", expected, actual));
    }
}
