/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to you under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.wayang.api.sql;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Properties;
import java.util.stream.Collectors;

import org.apache.calcite.jdbc.JavaTypeFactoryImpl;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.rules.CoreRules;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.tools.RuleSet;
import org.apache.calcite.tools.RuleSets;

import org.apache.wayang.api.sql.calcite.convention.WayangConvention;
import org.apache.wayang.api.sql.calcite.optimizer.Optimizer;
import org.apache.wayang.api.sql.calcite.rules.WayangRules;
import org.apache.wayang.api.sql.calcite.schema.SchemaUtils;
import org.apache.wayang.api.sql.context.SqlContext;
import org.apache.wayang.basic.data.Record;
import org.apache.wayang.core.plan.wayangplan.Operator;
import org.apache.wayang.core.plan.wayangplan.PlanTraversal;
import org.apache.wayang.core.plan.wayangplan.WayangPlan;
import org.apache.wayang.java.Java;

import org.junit.jupiter.api.Test;

/**
 * Tests for the SQL set operations ({@code UNION}, {@code UNION ALL} and {@code INTERSECT}) in the SQL API.
 *
 * <p>The two test tables used here hold:
 * <ul>
 *     <li>{@code exampleSmallA}: {@code item1} twice</li>
 *     <li>{@code exampleSmallB}: {@code item1} twice and {@code x} once</li>
 * </ul>
 */
class SqlSetOperationsTest {

    @Test
    void unionAllKeepsDuplicates() throws Exception {
        final Collection<Record> result = this.execute(
                "SELECT COLA FROM fs.exampleSmallA UNION ALL SELECT COLA FROM fs.exampleSmallB");

        assertEquals(List.of("item1", "item1", "item1", "item1", "x"), this.sortedFirstColumn(result),
                "UNION ALL should concatenate both branches, keeping duplicates");
    }

    @Test
    void unionRemovesDuplicates() throws Exception {
        final Collection<Record> result = this.execute(
                "SELECT COLA FROM fs.exampleSmallA UNION SELECT COLA FROM fs.exampleSmallB");

        assertEquals(List.of("item1", "x"), this.sortedFirstColumn(result),
                "UNION should keep each distinct value exactly once");
    }

    @Test
    void intersectKeepsOnlySharedValues() throws Exception {
        final Collection<Record> result = this.execute(
                "SELECT COLA FROM fs.exampleSmallB INTERSECT SELECT COLA FROM fs.exampleSmallA");

        assertEquals(List.of("item1"), this.sortedFirstColumn(result),
                "INTERSECT should keep only the values present on both sides, without duplicates");
    }

    @Test
    void intersectWithDisjointBranchesReturnsNoRows() throws Exception {
        final Collection<Record> result = this.execute(
                "SELECT COLC FROM fs.exampleSmallB INTERSECT SELECT COLA FROM fs.exampleSmallA");

        assertEquals(List.of(), this.sortedFirstColumn(result),
                "INTERSECT of branches without a common value should return no rows");
    }

    @Test
    void unionAllWithThreeBranches() throws Exception {
        final Collection<Record> result = this.execute(
                "SELECT COLA FROM fs.exampleSmallA UNION ALL SELECT COLA FROM fs.exampleSmallB "
                        + "UNION ALL SELECT COLA FROM fs.exampleSmallA");

        assertEquals(List.of("item1", "item1", "item1", "item1", "item1", "item1", "x"),
                this.sortedFirstColumn(result),
                "UNION ALL should fold all three branches together");
    }

    @Test
    void unionOfProjectionAndFilter() throws Exception {
        final Collection<Record> result = this.execute(
                "SELECT COLA FROM fs.exampleSmallB WHERE COLA = 'x' UNION SELECT COLA FROM fs.exampleSmallA");

        assertEquals(List.of("item1", "x"), this.sortedFirstColumn(result),
                "UNION should work on top of filtered and projected branches");
    }

    /**
     * Runs {@code sql} on the Java platform and returns the collected records.
     */
    private Collection<Record> execute(final String sql) throws Exception {
        final SqlContext sqlContext = SqlToWayangRelTest.createSqlContext("/data/exampleSmallA.csv");

        final Properties configProperties = Optimizer.ConfigProperties.getDefaults();
        final RelDataTypeFactory relDataTypeFactory = new JavaTypeFactoryImpl();
        final Optimizer optimizer = Optimizer.create(SchemaUtils.getSchema(sqlContext.getConfiguration()),
                configProperties, relDataTypeFactory);

        final SqlNode sqlNode = optimizer.parseSql(sql);
        final SqlNode validatedSqlNode = optimizer.validate(sqlNode);
        final RelNode relNode = optimizer.convert(validatedSqlNode);

        final RuleSet rules = RuleSets.ofList(
                CoreRules.FILTER_INTO_JOIN,
                WayangRules.WAYANG_TABLESCAN_RULE,
                WayangRules.WAYANG_TABLESCAN_ENUMERABLE_RULE,
                WayangRules.WAYANG_PROJECT_RULE,
                WayangRules.WAYANG_FILTER_RULE,
                WayangRules.WAYANG_JOIN_RULE,
                WayangRules.WAYANG_AGGREGATE_RULE,
                WayangRules.WAYANG_SORT_RULE,
                WayangRules.WAYANG_UNION_RULE,
                WayangRules.WAYANG_INTERSECT_RULE);

        final RelNode wayangRel = optimizer.optimize(relNode,
                relNode.getTraitSet().plus(WayangConvention.INSTANCE), rules);

        final Collection<Record> collector = new ArrayList<>();
        final WayangPlan wayangPlan = Optimizer.convertWithConfig(wayangRel, sqlContext.getConfiguration(),
                collector);

        PlanTraversal.upstream().traverse(wayangPlan.getSinks()).getTraversedNodes()
                .forEach((final Operator node) -> node.addTargetPlatform(Java.platform()));

        sqlContext.execute(wayangPlan);

        return collector;
    }

    /**
     * The first column of every record, sorted, so that the assertions do not depend on the order the plan happens
     * to emit the rows in.
     */
    private List<String> sortedFirstColumn(final Collection<Record> records) {
        return records.stream().map(record -> String.valueOf(record.getField(0))).sorted()
                .collect(Collectors.toList());
    }
}
