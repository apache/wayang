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

import org.apache.wayang.basic.operators.CubeOperator;
import org.apache.wayang.basic.operators.ReduceByOperator;
import org.apache.wayang.basic.operators.RollupOperator;
import org.apache.wayang.core.plan.wayangplan.Operator;
import org.apache.wayang.core.plan.wayangplan.WayangPlan;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collection;
import java.util.List;

import static org.apache.wayang.api.sql.GroupingSetsTestSupport.assertSameMultiset;
import static org.apache.wayang.api.sql.GroupingSetsTestSupport.buildPlan;
import static org.apache.wayang.api.sql.GroupingSetsTestSupport.executeOnJava;
import static org.apache.wayang.api.sql.GroupingSetsTestSupport.operatorsOf;
import static org.apache.wayang.api.sql.GroupingSetsTestSupport.row;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Tests the translation of SQL {@code GROUP BY ROLLUP(...)} into a {@link RollupOperator} and its execution.
 * Test data: {@code exampleCube.csv}, see {@link GroupingSetsTestSupport}.
 */
class SqlGroupByRollupTest {

    // ---------------------------------------------------------------------------------------------------------------
    // Plan structure
    // ---------------------------------------------------------------------------------------------------------------

    @Test
    void rollupIsTranslatedToRollupOperator() throws Exception {
        final WayangPlan plan = buildPlan(
                "SELECT REGION, PRODUCT, SUM(AMOUNT) FROM fs.exampleCube GROUP BY ROLLUP(REGION, PRODUCT)");

        final Collection<Operator> operators = operatorsOf(plan);
        final List<Operator> rollups = operators.stream().filter(op -> op instanceof RollupOperator).toList();
        assertEquals(1, rollups.size(), () -> "Expected exactly one RollupOperator in " + operators);
        assertFalse(operators.stream().anyMatch(op -> op instanceof CubeOperator),
                () -> "Expected no CubeOperator in " + operators);
        assertFalse(operators.stream().anyMatch(op -> op.getClass() == ReduceByOperator.class),
                () -> "Expected no plain ReduceByOperator in " + operators);

        final RollupOperator<?> rollup = (RollupOperator<?>) rollups.get(0);
        assertEquals(2, rollup.getNumDimensions());
        assertEquals(3, rollup.getGroupingSets().size());
    }

    @Test
    void partialRollupIsRejected() {
        // GROUP BY REGION, ROLLUP(PRODUCT) has the grouping sets {(REGION, PRODUCT), (REGION)}, which is neither a
        // full ROLLUP nor a CUBE.
        assertThrows(UnsupportedOperationException.class, () -> buildPlan(
                "SELECT REGION, PRODUCT, SUM(AMOUNT) FROM fs.exampleCube GROUP BY REGION, ROLLUP(PRODUCT)"));
    }

    // ---------------------------------------------------------------------------------------------------------------
    // Execution
    // ---------------------------------------------------------------------------------------------------------------

    @Test
    void rollupSumOverTwoColumns() throws Exception {
        final List<List<Object>> result = executeOnJava(
                "SELECT REGION, PRODUCT, SUM(AMOUNT) FROM fs.exampleCube GROUP BY ROLLUP(REGION, PRODUCT)");

        assertSameMultiset(Arrays.asList(
                // GROUP BY REGION, PRODUCT
                row("EU", "apple", 10),
                row("EU", "pear", 5),
                row("US", "apple", 10),
                // GROUP BY REGION
                row("EU", null, 15),
                row("US", null, 10),
                // grand total
                row(null, null, 25)
        ), result);
    }

    @Test
    void rollupColumnOrderDeterminesSubtotals() throws Exception {
        // Same SELECT list, but ROLLUP(PRODUCT, REGION): subtotals per product rather than per region.
        final List<List<Object>> result = executeOnJava(
                "SELECT REGION, PRODUCT, SUM(AMOUNT) FROM fs.exampleCube GROUP BY ROLLUP(PRODUCT, REGION)");

        assertSameMultiset(Arrays.asList(
                // GROUP BY PRODUCT, REGION
                row("EU", "apple", 10),
                row("EU", "pear", 5),
                row("US", "apple", 10),
                // GROUP BY PRODUCT
                row(null, "apple", 20),
                row(null, "pear", 5),
                // grand total
                row(null, null, 25)
        ), result);
    }

    @Test
    void rollupOverSingleColumn() throws Exception {
        final List<List<Object>> result = executeOnJava(
                "SELECT REGION, SUM(AMOUNT) FROM fs.exampleCube GROUP BY ROLLUP(REGION)");

        assertSameMultiset(Arrays.asList(
                row("EU", 15),
                row("US", 10),
                row(null, 25)
        ), result);
    }

    @Test
    void rollupWithMultipleAggregates() throws Exception {
        final List<List<Object>> result = executeOnJava(
                "SELECT REGION, PRODUCT, SUM(AMOUNT), COUNT(*), MIN(AMOUNT), MAX(AMOUNT), AVG(AMOUNT) "
                        + "FROM fs.exampleCube GROUP BY ROLLUP(REGION, PRODUCT)");

        assertSameMultiset(Arrays.asList(
                row("EU", "apple", 10, 1, 10, 10, 10.0),
                row("EU", "pear", 5, 1, 5, 5, 5.0),
                row("US", "apple", 10, 2, 3, 7, 5.0),
                row("EU", null, 15, 2, 5, 10, 7.5),
                row("US", null, 10, 2, 3, 7, 5.0),
                row(null, null, 25, 4, 3, 10, 6.25)
        ), result);
    }

    @Test
    void rollupWithAggregateSelectedBeforeGroupingColumns() throws Exception {
        final List<List<Object>> result = executeOnJava(
                "SELECT SUM(AMOUNT), PRODUCT, REGION FROM fs.exampleCube GROUP BY ROLLUP(REGION, PRODUCT)");

        assertSameMultiset(Arrays.asList(
                row(10, "apple", "EU"),
                row(5, "pear", "EU"),
                row(10, "apple", "US"),
                row(15, null, "EU"),
                row(10, null, "US"),
                row(25, null, null)
        ), result);
    }

    @Test
    void rollupWithFilter() throws Exception {
        final List<List<Object>> result = executeOnJava(
                "SELECT REGION, PRODUCT, SUM(AMOUNT) FROM fs.exampleCube WHERE AMOUNT > 4 "
                        + "GROUP BY ROLLUP(REGION, PRODUCT)");

        assertSameMultiset(Arrays.asList(
                row("EU", "apple", 10),
                row("EU", "pear", 5),
                row("US", "apple", 7),
                row("EU", null, 15),
                row("US", null, 7),
                row(null, null, 22)
        ), result);
    }

    @Test
    void groupingSetsEquivalentToRollupAreSupported() throws Exception {
        // Calcite classifies these grouping sets as a ROLLUP, so they must yield the same result.
        final List<List<Object>> result = executeOnJava(
                "SELECT REGION, PRODUCT, SUM(AMOUNT) FROM fs.exampleCube "
                        + "GROUP BY GROUPING SETS ((REGION, PRODUCT), (REGION), ())");

        assertSameMultiset(executeOnJava(
                "SELECT REGION, PRODUCT, SUM(AMOUNT) FROM fs.exampleCube GROUP BY ROLLUP(REGION, PRODUCT)"), result);
    }

    @Test
    void groupingFunctionTellsRolledUpColumnsApart() throws Exception {
        final List<List<Object>> result = executeOnJava(
                "SELECT REGION, PRODUCT, GROUPING(REGION), GROUPING(PRODUCT), SUM(AMOUNT) "
                        + "FROM fs.exampleCube GROUP BY ROLLUP(REGION, PRODUCT)");

        assertSameMultiset(Arrays.asList(
                row("EU", "apple", 0, 0, 10),
                row("EU", "pear", 0, 0, 5),
                row("US", "apple", 0, 0, 10),
                row("EU", null, 0, 1, 15),
                row("US", null, 0, 1, 10),
                row(null, null, 1, 1, 25)
        ), result);
    }

    @Test
    void groupingFunctionWithMultipleColumnsYieldsABitVector() throws Exception {
        // GROUPING(REGION, PRODUCT) = 2 * GROUPING(REGION) + GROUPING(PRODUCT).
        final List<List<Object>> result = executeOnJava(
                "SELECT REGION, PRODUCT, GROUPING(REGION, PRODUCT), SUM(AMOUNT) "
                        + "FROM fs.exampleCube GROUP BY ROLLUP(REGION, PRODUCT)");

        assertSameMultiset(Arrays.asList(
                row("EU", "apple", 0, 10),
                row("EU", "pear", 0, 5),
                row("US", "apple", 0, 10),
                row("EU", null, 1, 15),
                row("US", null, 1, 10),
                row(null, null, 3, 25)
        ), result);
    }
}
