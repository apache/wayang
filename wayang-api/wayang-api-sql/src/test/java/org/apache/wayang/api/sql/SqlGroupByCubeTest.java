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
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests the translation of SQL {@code GROUP BY CUBE(...)} into a {@link CubeOperator} and its execution.
 * <p>
 * Test data ({@code exampleCube.csv}, see {@link GroupingSetsTestSupport}):
 * <pre>
 * REGION | PRODUCT | AMOUNT
 * EU     | apple   | 10
 * EU     | pear    |  5
 * US     | apple   |  7
 * US     | apple   |  3
 * </pre>
 */
class SqlGroupByCubeTest {

    // ---------------------------------------------------------------------------------------------------------------
    // Plan structure
    // ---------------------------------------------------------------------------------------------------------------

    @Test
    void cubeIsTranslatedToCubeOperator() throws Exception {
        final WayangPlan plan = buildPlan(
                "SELECT REGION, PRODUCT, SUM(AMOUNT) FROM fs.exampleCube GROUP BY CUBE(REGION, PRODUCT)");

        final Collection<Operator> operators = operatorsOf(plan);
        assertEquals(1, operators.stream().filter(op -> op instanceof CubeOperator).count(),
                () -> "Expected exactly one CubeOperator in " + operators);
        assertFalse(operators.stream().anyMatch(op -> op.getClass() == ReduceByOperator.class),
                () -> "Expected no plain ReduceByOperator in " + operators);
    }

    @Test
    void cubeOperatorHasOneDimensionPerCubeColumn() throws Exception {
        final WayangPlan plan = buildPlan(
                "SELECT REGION, PRODUCT, SUM(AMOUNT) FROM fs.exampleCube GROUP BY CUBE(REGION, PRODUCT)");

        final CubeOperator<?> cube = (CubeOperator<?>) operatorsOf(plan).stream()
                .filter(op -> op instanceof CubeOperator)
                .findFirst()
                .orElseThrow();
        assertEquals(2, cube.getNumDimensions());
        assertEquals(4, cube.getGroupingSets().size());
    }

    @Test
    void plainGroupByIsStillTranslatedToReduceBy() throws Exception {
        final WayangPlan plan = buildPlan(
                "SELECT REGION, PRODUCT, SUM(AMOUNT) FROM fs.exampleCube GROUP BY REGION, PRODUCT");

        final Collection<Operator> operators = operatorsOf(plan);
        assertTrue(operators.stream().anyMatch(op -> op.getClass() == ReduceByOperator.class),
                () -> "Expected a ReduceByOperator in " + operators);
        assertFalse(operators.stream().anyMatch(op -> op instanceof CubeOperator),
                () -> "Expected no CubeOperator in " + operators);
    }


    @Test
    void arbitraryGroupingSetsAreRejected() {
        assertThrows(UnsupportedOperationException.class, () -> buildPlan(
                "SELECT REGION, PRODUCT, SUM(AMOUNT) FROM fs.exampleCube GROUP BY GROUPING SETS ((REGION), (PRODUCT))"));
    }

    // ---------------------------------------------------------------------------------------------------------------
    // Execution
    // ---------------------------------------------------------------------------------------------------------------

    @Test
    void cubeSumOverTwoColumns() throws Exception {
        final List<List<Object>> result = executeOnJava(
                "SELECT REGION, PRODUCT, SUM(AMOUNT) FROM fs.exampleCube GROUP BY CUBE(REGION, PRODUCT)");

        assertSameMultiset(Arrays.asList(
                // GROUP BY REGION, PRODUCT
                row("EU", "apple", 10),
                row("EU", "pear", 5),
                row("US", "apple", 10),
                // GROUP BY REGION
                row("EU", null, 15),
                row("US", null, 10),
                // GROUP BY PRODUCT
                row(null, "apple", 20),
                row(null, "pear", 5),
                // grand total
                row(null, null, 25)
        ), result);
    }

    @Test
    void cubeCountOverTwoColumns() throws Exception {
        final List<List<Object>> result = executeOnJava(
                "SELECT REGION, PRODUCT, COUNT(*) FROM fs.exampleCube GROUP BY CUBE(REGION, PRODUCT)");

        assertSameMultiset(Arrays.asList(
                row("EU", "apple", 1),
                row("EU", "pear", 1),
                row("US", "apple", 2),
                row("EU", null, 2),
                row("US", null, 2),
                row(null, "apple", 3),
                row(null, "pear", 1),
                row(null, null, 4)
        ), result);
    }

    @Test
    void cubeOverSingleColumn() throws Exception {
        final List<List<Object>> result = executeOnJava(
                "SELECT REGION, SUM(AMOUNT) FROM fs.exampleCube GROUP BY CUBE(REGION)");

        assertSameMultiset(Arrays.asList(
                row("EU", 15),
                row("US", 10),
                row(null, 25)
        ), result);
    }

    @Test
    void cubeWithMultipleAggregates() throws Exception {
        final List<List<Object>> result = executeOnJava(
                "SELECT REGION, SUM(AMOUNT), COUNT(*), MIN(AMOUNT), MAX(AMOUNT), AVG(AMOUNT) "
                        + "FROM fs.exampleCube GROUP BY CUBE(REGION)");

        assertSameMultiset(Arrays.asList(
                row("EU", 15, 2, 5, 10, 7.5),
                row("US", 10, 2, 3, 7, 5.0),
                row(null, 25, 4, 3, 10, 6.25)
        ), result);
    }

    @Test
    void cubeWithAggregateSelectedBeforeGroupingColumns() throws Exception {
        final List<List<Object>> result = executeOnJava(
                "SELECT SUM(AMOUNT), PRODUCT, REGION FROM fs.exampleCube GROUP BY CUBE(REGION, PRODUCT)");

        assertSameMultiset(Arrays.asList(
                row(10, "apple", "EU"),
                row(5, "pear", "EU"),
                row(10, "apple", "US"),
                row(15, null, "EU"),
                row(10, null, "US"),
                row(20, "apple", null),
                row(5, "pear", null),
                row(25, null, null)
        ), result);
    }

    @Test
    void cubeWithFilter() throws Exception {
        final List<List<Object>> result = executeOnJava(
                "SELECT REGION, PRODUCT, SUM(AMOUNT) FROM fs.exampleCube WHERE AMOUNT > 4 "
                        + "GROUP BY CUBE(REGION, PRODUCT)");

        assertSameMultiset(Arrays.asList(
                row("EU", "apple", 10),
                row("EU", "pear", 5),
                row("US", "apple", 7),
                row("EU", null, 15),
                row("US", null, 7),
                row(null, "apple", 17),
                row(null, "pear", 5),
                row(null, null, 22)
        ), result);
    }

    @Test
    void groupingSetsEquivalentToCubeAreSupported() throws Exception {
        // Calcite classifies these grouping sets as a CUBE, so they must yield the same result.
        final List<List<Object>> result = executeOnJava(
                "SELECT REGION, PRODUCT, SUM(AMOUNT) FROM fs.exampleCube "
                        + "GROUP BY GROUPING SETS ((REGION, PRODUCT), (REGION), (PRODUCT), ())");

        assertSameMultiset(executeOnJava(
                "SELECT REGION, PRODUCT, SUM(AMOUNT) FROM fs.exampleCube GROUP BY CUBE(REGION, PRODUCT)"), result);
    }

    @Test
    void groupingFunctionTellsRolledUpColumnsApart() throws Exception {
        // GROUPING(col) is 1 if col is rolled up in a row, 0 otherwise; this distinguishes rolled-up NULLs from
        // NULLs in the data.
        final List<List<Object>> result = executeOnJava(
                "SELECT REGION, PRODUCT, GROUPING(REGION), GROUPING(PRODUCT), SUM(AMOUNT) "
                        + "FROM fs.exampleCube GROUP BY CUBE(REGION, PRODUCT)");

        assertSameMultiset(Arrays.asList(
                row("EU", "apple", 0, 0, 10),
                row("EU", "pear", 0, 0, 5),
                row("US", "apple", 0, 0, 10),
                row("EU", null, 0, 1, 15),
                row("US", null, 0, 1, 10),
                row(null, "apple", 1, 0, 20),
                row(null, "pear", 1, 0, 5),
                row(null, null, 1, 1, 25)
        ), result);
    }
}
