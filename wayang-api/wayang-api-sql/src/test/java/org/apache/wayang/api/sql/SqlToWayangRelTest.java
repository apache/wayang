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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import static org.mockito.Mockito.mock;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.math.BigDecimal;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.stream.Collectors;

import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.jdbc.JavaTypeFactoryImpl;
import org.apache.calcite.plan.Contexts;
import org.apache.calcite.plan.ConventionTraitDef;
import org.apache.calcite.plan.RelOptCluster;
import org.apache.calcite.plan.RelOptCostImpl;
import org.apache.calcite.plan.RelOptSchema;
import org.apache.calcite.plan.RelOptTable;
import org.apache.calcite.plan.volcano.VolcanoPlanner;
import org.apache.calcite.prepare.CalciteCatalogReader;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.TableScan;
import org.apache.calcite.rel.logical.LogicalTableScan;
import org.apache.calcite.rel.rel2sql.RelToSqlConverter;
import org.apache.calcite.rel.rules.CoreRules;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.rel.type.RelDataTypeFactory.Builder;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.schema.SchemaPlus;
import org.apache.calcite.schema.impl.AbstractTable;
import org.apache.calcite.sql.SqlDialect;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.SqlOperator;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.parser.SqlParseException;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.tools.FrameworkConfig;
import org.apache.calcite.tools.Frameworks;
import org.apache.calcite.tools.RelBuilder;
import org.apache.calcite.tools.RuleSet;
import org.apache.calcite.tools.RuleSets;

import org.apache.wayang.api.sql.calcite.convention.WayangConvention;
import org.apache.wayang.api.sql.calcite.converter.functions.FilterPredicateImpl;
import org.apache.wayang.api.sql.calcite.converter.functions.ProjectMapFuncImpl;
import org.apache.wayang.api.sql.calcite.optimizer.Optimizer;
import org.apache.wayang.api.sql.calcite.rules.WayangRules;
import org.apache.wayang.api.sql.calcite.schema.SchemaUtils;
import org.apache.wayang.api.sql.calcite.utils.ModelParser;
import org.apache.wayang.api.sql.context.SqlContext;
import org.apache.wayang.basic.data.Record;
import org.apache.wayang.basic.data.Tuple2;
import org.apache.wayang.basic.operators.GlobalReduceOperator;
import org.apache.wayang.core.api.Configuration;
import org.apache.wayang.core.function.FunctionDescriptor.SerializablePredicate;
import org.apache.wayang.core.mapping.PlanTransformation;
import org.apache.wayang.core.plan.wayangplan.Operator;
import org.apache.wayang.core.plan.wayangplan.PlanTraversal;
import org.apache.wayang.core.platform.Platform;
import org.apache.wayang.core.plan.wayangplan.WayangPlan;
import org.apache.wayang.core.platform.Platform;
import org.apache.wayang.core.util.Tuple;
import org.apache.wayang.java.Java;
import org.apache.wayang.jdbc.execution.JdbcExecutor;
import org.apache.wayang.jdbc.operators.JdbcGlobalReduceOperator;
import org.apache.wayang.jdbc.operators.JdbcProjectionOperator;
import org.apache.wayang.jdbc.operators.JdbcTableSource;
import org.apache.wayang.postgres.mapping.ProjectionMapping;
import org.apache.wayang.spark.Spark;

import org.json.simple.parser.ParseException;
import org.junit.jupiter.api.Test;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

class SqlToWayangRelTest {
    @Test
    public void serializeFilter() throws Exception {
        // create filterPredicateImpl for serialisation
        final RelDataTypeFactory typeFactory = new JavaTypeFactoryImpl();
        final RexBuilder rb = new RexBuilder(typeFactory);
        final RexNode leftOperand = rb.makeInputRef(typeFactory.createSqlType(SqlTypeName.VARCHAR), 0);
        final RexNode rightOperand = rb.makeLiteral("test");
        final RexNode cond = rb.makeCall(SqlStdOperatorTable.EQUALS, leftOperand, rightOperand);
        final SerializablePredicate<?> fpImpl = new FilterPredicateImpl(cond);

        final ByteArrayOutputStream byteArrayOutputStream = new ByteArrayOutputStream();
        final ObjectOutputStream objectOutputStream = new ObjectOutputStream(byteArrayOutputStream);
        objectOutputStream.writeObject(fpImpl);
        objectOutputStream.close();

        final ByteArrayInputStream byteArrayInputStream = new ByteArrayInputStream(byteArrayOutputStream.toByteArray());
        final ObjectInputStream objectInputStream = new ObjectInputStream(byteArrayInputStream);
        final Object deserializedObject = objectInputStream.readObject();
        objectInputStream.close();

        assertTrue(((FilterPredicateImpl) deserializedObject).test(new Record("test")));
    }

    @Test
    void filterPredicateWithNullOperands() {
        final RelDataTypeFactory typeFactory = new JavaTypeFactoryImpl();
        final RexBuilder rb = new RexBuilder(typeFactory);
        final RelDataType nullableInt = typeFactory.createTypeWithNullability(
                typeFactory.createSqlType(SqlTypeName.INTEGER), true);
        final RelDataType nullableString = typeFactory.createTypeWithNullability(
                typeFactory.createSqlType(SqlTypeName.VARCHAR), true);
        final RexNode five = rb.makeExactLiteral(BigDecimal.valueOf(5));
        final RexNode firstAboveFive = rb.makeCall(SqlStdOperatorTable.GREATER_THAN,
                rb.makeInputRef(nullableInt, 0), five);
        final RexNode secondAboveFive = rb.makeCall(SqlStdOperatorTable.GREATER_THAN,
                rb.makeInputRef(nullableInt, 1), five);

        // NOT NULL is NULL, so the row is dropped
        final FilterPredicateImpl notAboveFive = new FilterPredicateImpl(
                rb.makeCall(SqlStdOperatorTable.NOT, firstAboveFive));
        assertTrue(notAboveFive.test(new Record(3, 0)));
        assertFalse(notAboveFive.test(new Record(null, 0)));

        // NOT (NULL AND FALSE) is NOT FALSE, NOT (NULL AND TRUE) is NOT NULL
        final FilterPredicateImpl notBoth = new FilterPredicateImpl(rb.makeCall(SqlStdOperatorTable.NOT,
                rb.makeCall(SqlStdOperatorTable.AND, firstAboveFive, secondAboveFive)));
        assertTrue(notBoth.test(new Record(null, 1)));
        assertFalse(notBoth.test(new Record(null, 7)));

        // NOT (NULL OR TRUE) is NOT TRUE, NOT (NULL OR FALSE) is NOT NULL
        final FilterPredicateImpl notEither = new FilterPredicateImpl(rb.makeCall(SqlStdOperatorTable.NOT,
                rb.makeCall(SqlStdOperatorTable.OR, firstAboveFive, secondAboveFive)));
        assertFalse(notEither.test(new Record(null, 7)));
        assertFalse(notEither.test(new Record(null, 1)));
        assertTrue(notEither.test(new Record(1, 1)));

        // a NULL string is neither LIKE nor NOT LIKE a pattern
        final RexNode like = rb.makeCall(SqlStdOperatorTable.LIKE, rb.makeInputRef(nullableString, 0),
                rb.makeLiteral("a%"));
        assertFalse(new FilterPredicateImpl(like).test(new Record(null, 0)));
        assertFalse(new FilterPredicateImpl(rb.makeCall(SqlStdOperatorTable.NOT, like)).test(new Record(null, 0)));
        assertTrue(new FilterPredicateImpl(rb.makeCall(SqlStdOperatorTable.NOT, like)).test(new Record("b", 0)));
    }

    @Test
    void sqlApiReduceTest() throws Exception {
        final JavaTypeFactoryImpl typeFactory = new JavaTypeFactoryImpl();

        final VolcanoPlanner planner = new VolcanoPlanner(RelOptCostImpl.FACTORY, Contexts.empty());
        planner.addRelTraitDef(ConventionTraitDef.INSTANCE);

        final SchemaPlus rootSchema = Frameworks.createRootSchema(true);
        final RelDataType rowType = new Builder(typeFactory).add("ID", typeFactory.createJavaType(Integer.class))
                .add("NAME", typeFactory.createJavaType(String.class)).build();

        rootSchema.add("T1", new AbstractTable() {
            @Override
            public RelDataType getRowType(final RelDataTypeFactory typeFactory) {
                return rowType;
            }
        });

        final FrameworkConfig config = Frameworks.newConfigBuilder().defaultSchema(rootSchema)
                .costFactory(RelOptCostImpl.FACTORY).build();

        final RelBuilder relBuilder = RelBuilder.create(config);

        final RelNode relTree = relBuilder.scan("T1").aggregate(relBuilder.groupKey(), relBuilder.count()).build();

        final SqlDialect dialect = SqlDialect.DatabaseProduct.CALCITE.getDialect();
        final RelToSqlConverter converter = new RelToSqlConverter(dialect);
        final SqlNode sqlNode = converter.visitRoot(relTree).asStatement();

        final Properties configProperties = Optimizer.ConfigProperties.getDefaults();
        final RelDataTypeFactory relDataTypeFactory = new JavaTypeFactoryImpl();

        final Optimizer optimizer = Optimizer.create(CalciteSchema.from(rootSchema), configProperties,
                relDataTypeFactory);

        final SqlNode validatedSqlNode = optimizer.validate(sqlNode);
        final RelNode relNode = optimizer.convert(validatedSqlNode);

        final RuleSet rules = RuleSets.ofList(CoreRules.FILTER_INTO_JOIN, WayangRules.WAYANG_TABLESCAN_RULE,
                WayangRules.WAYANG_TABLESCAN_ENUMERABLE_RULE, WayangRules.WAYANG_PROJECT_RULE,
                WayangRules.WAYANG_FILTER_RULE, WayangRules.WAYANG_JOIN_RULE, WayangRules.WAYANG_AGGREGATE_RULE,
                WayangRules.WAYANG_SORT_RULE);

        final RelNode wayangRel = optimizer.optimize(relNode, relNode.getTraitSet().plus(WayangConvention.INSTANCE),
                rules);

        final WayangPlan plan = Optimizer.convert(wayangRel, new ArrayList<Record>());

        final ProjectionMapping projectionMapping = new ProjectionMapping();
        final PlanTransformation projectionTransformation = projectionMapping.getTransformations().iterator().next()
                .thatReplaces();

        final org.apache.wayang.postgres.mapping.GlobalReduceMapping globalReduceMapping = new org.apache.wayang.postgres.mapping.GlobalReduceMapping();
        final PlanTransformation globalReduceTransformation = globalReduceMapping.getTransformations().iterator().next()
                .thatReplaces();

        plan.applyTransformations(List.of(projectionTransformation, globalReduceTransformation));

        final Collection<Operator> operators = PlanTraversal.upstream().traverse(plan.getSinks()).getTraversedNodes();

        final JdbcTableSource table = operators.stream().filter(op -> op instanceof JdbcTableSource)
                .map(JdbcTableSource.class::cast).findFirst().orElseThrow();
        final JdbcGlobalReduceOperator globalReduce = operators.stream()
                .filter(op -> op instanceof JdbcGlobalReduceOperator).map(JdbcGlobalReduceOperator.class::cast)
                .findFirst().orElseThrow();

        final HashMap<Operator, List<Operator>> edges = new HashMap<>();

        edges.put(globalReduce, List.of(table));
        edges.put(table, List.of());

        final JdbcExecutor jdbcExecutor = mock();
        final StringBuilder query = JdbcExecutor.createSqlString(jdbcExecutor, table, Arrays.asList(), null,
                globalReduce, null, null, Arrays.asList());

        assertTrue(query.toString().contains("COUNT"), "expected query to contain 'count', got: " + query);
    }

    @Test
    void javaFilterWithCastUsingNumbers() throws Exception {
        final SqlContext sqlContext = this.createSqlContext("/data/exampleInt.csv");
        final Tuple2<Collection<Record>, WayangPlan> t = this.buildCollectorAndWayangPlan(sqlContext,
                "SELECT * FROM fs.exampleInt WHERE CAST(NAMEB AS DOUBLE) = 1.0");
        final Collection<Record> result = t.field0;
        final WayangPlan wayangPlan = t.field1;

        // except reduce by
        PlanTraversal.upstream().traverse(wayangPlan.getSinks()).getTraversedNodes()
                .forEach(node -> node.addTargetPlatform(Java.platform()));

        sqlContext.execute(wayangPlan);

        assertTrue(!result.isEmpty());
        assertTrue(result.stream().allMatch(field -> field.getField(1).equals(1)));
    }

    @Test
    void javaFilterWithCast() throws Exception {
        final SqlContext sqlContext = this.createSqlContext("/data/largeLeftTableIndex.csv");
        final Tuple2<Collection<Record>, WayangPlan> t = this.buildCollectorAndWayangPlan(sqlContext,
                "SELECT * FROM fs.largeLeftTableIndex WHERE CAST(NAMEB AS VARCHAR) = 'test1'");
        final Collection<Record> result = t.field0;
        final WayangPlan wayangPlan = t.field1;

        // except reduce by
        PlanTraversal.upstream().traverse(wayangPlan.getSinks()).getTraversedNodes()
                .forEach(node -> node.addTargetPlatform(Java.platform()));

        sqlContext.execute(wayangPlan);

        assertTrue(!result.isEmpty());
        assertTrue(result.stream().allMatch(field -> field.getField(1).equals("test1")));
    }

    @Test
    void sqlApiSourceTest() throws Exception {
        final JavaTypeFactoryImpl typeFactory = new JavaTypeFactoryImpl();
        final RexBuilder rexBuilder = new RexBuilder(typeFactory);

        final VolcanoPlanner planner = new VolcanoPlanner(RelOptCostImpl.FACTORY, Contexts.empty());
        planner.addRelTraitDef(ConventionTraitDef.INSTANCE);
        final RelOptCluster cluster = RelOptCluster.create(planner, rexBuilder);

        final SchemaPlus rootSchema = Frameworks.createRootSchema(true);
        final RelDataType rowType = new Builder(typeFactory).add("ID", typeFactory.createJavaType(Integer.class))
                .add("NAME", typeFactory.createJavaType(String.class)).build();

        rootSchema.add("T1", new AbstractTable() {
            @Override
            public RelDataType getRowType(final RelDataTypeFactory typeFactory) {
                return rowType;
            }
        });

        final RelOptSchema relOptSchema = new CalciteCatalogReader(CalciteSchema.from(rootSchema),
                CalciteSchema.from(rootSchema).path(null), typeFactory, mock());

        final RelOptTable t1 = relOptSchema.getTableForMember(Arrays.asList("T1"));

        final TableScan scan1 = LogicalTableScan.create(cluster, t1, Arrays.asList());

        final SqlDialect dialect = SqlDialect.DatabaseProduct.CALCITE.getDialect();
        final RelToSqlConverter converter = new RelToSqlConverter(dialect);
        final SqlNode sqlNode = converter.visitRoot(scan1).asStatement();

        final Properties configProperties = Optimizer.ConfigProperties.getDefaults();
        final RelDataTypeFactory relDataTypeFactory = new JavaTypeFactoryImpl();

        final Optimizer optimizer = Optimizer.create(CalciteSchema.from(rootSchema), configProperties,
                relDataTypeFactory);

        final SqlNode validatedSqlNode = optimizer.validate(sqlNode);
        final RelNode relNode = optimizer.convert(validatedSqlNode);

        final RuleSet rules = RuleSets.ofList(CoreRules.FILTER_INTO_JOIN, WayangRules.WAYANG_TABLESCAN_RULE,
                WayangRules.WAYANG_TABLESCAN_ENUMERABLE_RULE, WayangRules.WAYANG_PROJECT_RULE,
                WayangRules.WAYANG_FILTER_RULE, WayangRules.WAYANG_JOIN_RULE, WayangRules.WAYANG_AGGREGATE_RULE,
                WayangRules.WAYANG_SORT_RULE);

        final RelNode wayangRel = optimizer.optimize(relNode, relNode.getTraitSet().plus(WayangConvention.INSTANCE),
                rules);

        final WayangPlan plan = Optimizer.convert(wayangRel, new ArrayList<Record>());

        final ProjectionMapping projectionMapping = new ProjectionMapping();
        final PlanTransformation projectionTransformation = projectionMapping.getTransformations().iterator().next()
                .thatReplaces();

        plan.applyTransformations(Arrays.asList(projectionTransformation));

        final Collection<Operator> operators = PlanTraversal.upstream().traverse(plan.getSinks()).getTraversedNodes();

        final JdbcTableSource table = operators.stream().filter(op -> op instanceof JdbcTableSource)
                .map(JdbcTableSource.class::cast).findFirst()
                .orElseThrow(() -> new RuntimeException("Table not found"));
        final JdbcProjectionOperator projection = operators.stream().filter(op -> op instanceof JdbcProjectionOperator)
                .map(JdbcProjectionOperator.class::cast).findFirst()
                .orElseThrow(() -> new RuntimeException("Projection not found"));

        final JdbcExecutor jdbcExecutor = mock();
        final StringBuilder query = JdbcExecutor.createSqlString(jdbcExecutor, table, Arrays.asList(), projection, null,
                null, null, Arrays.asList());

        assertEquals("SELECT ID, NAME FROM T1", query.toString());
    }

    @Test
    void javaJoinTest() throws Exception {
        final SqlContext sqlContext = this.createSqlContext("/data/largeLeftTableIndex.csv");
        final Tuple2<Collection<Record>, WayangPlan> t = this.buildCollectorAndWayangPlan(sqlContext,
                "SELECT * FROM fs.largeLeftTableIndex JOIN fs.exampleRefToRef ON largeLeftTableIndex.NAMEA = exampleRefToRef.NAMEA");
        final Collection<Record> result = t.field0;
        final WayangPlan wayangPlan = t.field1;

        // except reduce by
        PlanTraversal.upstream().traverse(wayangPlan.getSinks()).getTraversedNodes()
                .forEach(node -> node.addTargetPlatform(Java.platform()));

        sqlContext.execute(wayangPlan);

        assertTrue(
                result.stream().anyMatch(rec -> rec.equals(new Record("test1", "test1", "test2", "test1", "test1"))));
    }

    @Test
    void javaMultiConditionJoin() throws Exception {
        final SqlContext sqlContext = this.createSqlContext("/data/largeLeftTableIndex.csv");
        final Tuple2<Collection<Record>, WayangPlan> t = this.buildCollectorAndWayangPlan(sqlContext,
                "SELECT * FROM fs.largeLeftTableIndex JOIN fs.exampleRefToRef ON largeLeftTableIndex.NAMEB = exampleRefToRef.NAMEB AND largeLeftTableIndex.NAMEC = exampleRefToRef.NAMEB");
        final Collection<Record> result = t.field0;
        final WayangPlan wayangPlan = t.field1;

        // except reduce by
        PlanTraversal.upstream().traverse(wayangPlan.getSinks()).getTraversedNodes()
                .forEach(node -> node.addTargetPlatform(Java.platform()));

        sqlContext.execute(wayangPlan);

        final boolean checkEq = result.stream()
                .allMatch(rec -> rec.equals(new Record("", "test2", "test2", "", "test2")));

        assertTrue(checkEq);
    }

    @Test
    void aggregateCountInJavaWithIntegers() throws Exception {
        final SqlContext sqlContext = this.createSqlContext("/data/exampleInt.csv");
        final Tuple2<Collection<Record>, WayangPlan> t = this.buildCollectorAndWayangPlan(sqlContext,
                "SELECT exampleInt.NAMEC, COUNT(*) FROM fs.exampleInt GROUP BY NAMEC");
        final Collection<Record> result = t.field0;
        final WayangPlan wayangPlan = t.field1;

        // except reduce by
        PlanTraversal.upstream().traverse(wayangPlan.getSinks()).getTraversedNodes()
                .forEach(node -> node.addTargetPlatform(Java.platform()));

        sqlContext.execute(wayangPlan);

        final Record rec = result.stream().findFirst().orElseThrow(() -> new RuntimeException("No record found"));
        assertEquals(2, rec.size());
        assertEquals(3, rec.getInt(1));
    }

    @Test
    void javaGlobalAggregatesOnSameColumn() throws Exception {
        // Regression test for #921: several aggregates without GROUP BY threw ArrayIndexOutOfBoundsException
        // when there were more aggregates than input columns. NAMEB is 1, 1, 2.
        assertEquals(List.of(new Record(4, 2)),
                this.executeGlobalAggregate("SELECT SUM(NAMEB), MAX(NAMEB) FROM fs.exampleInt", Java.platform()));
        assertEquals(List.of(new Record(3, 4)),
                this.executeGlobalAggregate("SELECT COUNT(*), SUM(NAMEB) FROM fs.exampleInt", Java.platform()));
    }

    @Test
    void sparkGlobalAggregatesOnSameColumn() throws Exception {
        // Regression test for #921, on Spark
        assertEquals(List.of(new Record(4, 2)),
                this.executeGlobalAggregate("SELECT SUM(NAMEB), MAX(NAMEB) FROM fs.exampleInt", Spark.platform()));
        assertEquals(List.of(new Record(3, 4)),
                this.executeGlobalAggregate("SELECT COUNT(*), SUM(NAMEB) FROM fs.exampleInt", Spark.platform()));
    }

    @Test
    void globalAggregateSqlImplementationUsesAggregateArguments() throws Exception {
        // Regression test for #921: the SQL implementation used for JDBC platforms took the i-th input
        // column for the i-th aggregate instead of the aggregate's own argument
        final SqlContext sqlContext = this.createSqlContext("/data/exampleInt.csv");
        final WayangPlan wayangPlan = this.buildCollectorAndWayangPlan(sqlContext,
                "SELECT MAX(NAMEC), SUM(NAMEB), COUNT(*) FROM fs.exampleInt").field1;

        final GlobalReduceOperator<?> globalReduce = PlanTraversal.upstream().traverse(wayangPlan.getSinks())
                .getTraversedNodes().stream()
                .filter(GlobalReduceOperator.class::isInstance)
                .map(GlobalReduceOperator.class::cast)
                .findFirst().orElseThrow();
        final String sql = globalReduce.getReduceDescriptor().getSqlImplementation();

        assertTrue(sql.startsWith("MAX(NAMEC) AS "), "got: " + sql);
        assertTrue(sql.contains(",SUM(NAMEB) AS "), "got: " + sql);
        assertTrue(sql.contains(",COUNT(*) AS "), "got: " + sql);
    }

    private List<Record> executeGlobalAggregate(final String sql, final Platform platform) throws Exception {
        final SqlContext sqlContext = this.createSqlContext("/data/exampleInt.csv");
        final Tuple2<Collection<Record>, WayangPlan> t = this.buildCollectorAndWayangPlan(sqlContext, sql);
        PlanTraversal.upstream().traverse(t.field1.getSinks()).getTraversedNodes()
                .forEach(node -> node.addTargetPlatform(platform));
        sqlContext.execute(t.field1);
        return new ArrayList<>(t.field0);
    }

    @Test
    void aggregateCountInJava() throws Exception {
        final SqlContext sqlContext = this.createSqlContext("/data/largeLeftTableIndex.csv");
        final Tuple2<Collection<Record>, WayangPlan> t = this.buildCollectorAndWayangPlan(sqlContext,
                "SELECT largeLeftTableIndex.NAMEC, COUNT(*) FROM fs.largeLeftTableIndex GROUP BY NAMEC");
        final Collection<Record> result = t.field0;
        final WayangPlan wayangPlan = t.field1;

        // except reduce by
        PlanTraversal.upstream().traverse(wayangPlan.getSinks()).getTraversedNodes()
                .forEach(node -> node.addTargetPlatform(Java.platform()));

        sqlContext.execute(wayangPlan);

        final Record rec = result.stream().findFirst().orElseThrow(() -> new RuntimeException("No record found"));
        assertEquals(2, rec.size());
        assertEquals(3, rec.getInt(1));
    }

    @Test
    void filterIsNull() throws Exception {
        final SqlContext sqlContext = this.createSqlContext("/data/largeLeftTableIndex.csv");

        final Tuple2<Collection<Record>, WayangPlan> t = this.buildCollectorAndWayangPlan(sqlContext,
                "SELECT * FROM fs.largeLeftTableIndex WHERE (largeLeftTableIndex.NAMEA IS NULL)" //
        );
        final Collection<Record> result = t.field0;
        final WayangPlan wayangPlan = t.field1;
        sqlContext.execute(wayangPlan);
        assertTrue(result.isEmpty());
    }

    @Test
    void javaAverage() throws Exception {
        final SqlContext sqlContext = this.createSqlContext("/data/exampleSort.csv");

        final Tuple2<Collection<Record>, WayangPlan> t = this.buildCollectorAndWayangPlan(sqlContext,
                "SELECT AVG(col1) FROM fs.exampleSort" //
        );
        final Collection<Record> result = t.field0;
        final WayangPlan wayangPlan = t.field1;

        sqlContext.execute(wayangPlan);

        assertEquals(1, result.size());
        assertEquals(0.875f,
                result.stream().findFirst().orElseThrow(() -> new RuntimeException("No record found")).getDouble(0));
    }

    @Test
    void javaAggregatesSkipNulls() throws Exception {
        // col1 is 1, null, 3, null, 5, null: aggregates over col1 only see 1, 3 and 5
        assertEquals(List.of(new Record(6)), this.executeOnNullGroups("SELECT COUNT(*) FROM fs.exampleNullGroups"));
        assertEquals(List.of(new Record(3)), this.executeOnNullGroups("SELECT COUNT(col1) FROM fs.exampleNullGroups"));
        assertEquals(List.of(new Record(9)), this.executeOnNullGroups("SELECT SUM(col1) FROM fs.exampleNullGroups"));
        assertEquals(List.of(new Record(3.0)), this.executeOnNullGroups("SELECT AVG(col1) FROM fs.exampleNullGroups"));
        assertEquals(List.of(new Record(1)), this.executeOnNullGroups("SELECT MIN(col1) FROM fs.exampleNullGroups"));
        assertEquals(List.of(new Record(5)), this.executeOnNullGroups("SELECT MAX(col1) FROM fs.exampleNullGroups"));
    }

    private List<Record> executeOnNullGroups(final String sql) throws Exception {
        final SqlContext sqlContext = this.createSqlContext("/data/exampleNullGroups.csv");

        final Tuple2<Collection<Record>, WayangPlan> t = this.buildCollectorAndWayangPlan(sqlContext, sql);
        sqlContext.execute(t.field1);

        return new ArrayList<>(t.field0);
    }

    @Test
    void javaGroupedAggregatesSkipNulls() throws Exception {
        final SqlContext sqlContext = this.createSqlContext("/data/exampleNullGroups.csv");

        final Tuple2<Collection<Record>, WayangPlan> t = this.buildCollectorAndWayangPlan(sqlContext,
                "SELECT col2, COUNT(col1), SUM(col1), AVG(col1) FROM fs.exampleNullGroups GROUP BY col2");
        final Collection<Record> result = t.field0;
        final WayangPlan wayangPlan = t.field1;

        sqlContext.execute(wayangPlan);

        // group c only has a null, so its SUM and AVG are null as well
        final List<Record> expected = List.of(
                new Record("a", 1, 1, 1.0),
                new Record("b", 2, 8, 4.0),
                new Record("c", 0, null, null));
        assertEquals(expected.size(), result.size());
        assertTrue(result.containsAll(expected), "expected " + expected + ", got: " + result);
    }

    // exampleNull.csv has the rows (1, 10, a), (null, 20, b), (3, null, c) and (null, null, d)
    private static final Record NULL_ROW_A = new Record(1, 10, "a");
    private static final Record NULL_ROW_B = new Record(null, 20, "b");
    private static final Record NULL_ROW_C = new Record(3, null, "c");
    private static final Record NULL_ROW_D = new Record(null, null, "d");

    @Test
    void javaScanReadsEmptyFieldsAsNull() throws Exception {
        assertSameRecords(List.of(NULL_ROW_A, NULL_ROW_B, NULL_ROW_C, NULL_ROW_D),
                this.executeOnNulls("SELECT * FROM fs.exampleNull", Java.platform()));
    }

    @Test
    void javaFilterComparisonsSkipNulls() throws Exception {
        // a comparison with NULL is unknown, so the row is dropped
        assertSameRecords(List.of(NULL_ROW_C),
                this.executeOnNulls("SELECT * FROM fs.exampleNull WHERE col1 > 1", Java.platform()));
        assertSameRecords(List.of(NULL_ROW_C),
                this.executeOnNulls("SELECT * FROM fs.exampleNull WHERE col1 <> 1", Java.platform()));
        assertSameRecords(List.of(NULL_ROW_C),
                this.executeOnNulls("SELECT * FROM fs.exampleNull WHERE col1 + 1 > 2", Java.platform()));
        assertSameRecords(List.of(NULL_ROW_A),
                this.executeOnNulls("SELECT * FROM fs.exampleNull WHERE col1 BETWEEN 0 AND 2", Java.platform()));
        assertSameRecords(List.of(NULL_ROW_C),
                this.executeOnNulls("SELECT * FROM fs.exampleNull WHERE col1 NOT IN (1, 5)", Java.platform()));
        assertSameRecords(List.of(NULL_ROW_B, NULL_ROW_D),
                this.executeOnNulls("SELECT * FROM fs.exampleNull WHERE col1 IS NULL", Java.platform()));
    }

    @Test
    void javaFilterThreeValuedLogic() throws Exception {
        // NULL OR TRUE is TRUE, NULL OR FALSE is NULL
        assertSameRecords(List.of(NULL_ROW_B, NULL_ROW_C),
                this.executeOnNulls("SELECT * FROM fs.exampleNull WHERE col1 > 1 OR col2 > 15", Java.platform()));
        // NULL AND TRUE is NULL
        assertSameRecords(List.of(NULL_ROW_A),
                this.executeOnNulls("SELECT * FROM fs.exampleNull WHERE col1 < 5 AND col2 < 15", Java.platform()));
        // NOT NULL is NULL
        assertSameRecords(List.of(NULL_ROW_A), this.executeOnNulls(
                "SELECT * FROM fs.exampleNull WHERE NOT (col1 > 1 AND col2 > 15)", Java.platform()));
        assertSameRecords(List.of(NULL_ROW_A, NULL_ROW_B, NULL_ROW_D), this.executeOnNulls(
                "SELECT * FROM fs.exampleNull WHERE col1 = 1 OR col1 IS NULL", Java.platform()));
    }

    @Test
    void javaFilterSearchWithNulls() throws Exception {
        // FILTER_INTO_JOIN simplifies these conditions into SEARCH($0, Sarg[...])
        final String join = "SELECT a.col3, b.col3 FROM fs.exampleNull AS a JOIN fs.exampleNull AS b"
                + " ON a.col3 = b.col3 WHERE ";
        assertSameRecords(List.of(new Record("a", "a")),
                this.executeOnNulls(join + "a.col1 BETWEEN 0 AND 2", Java.platform()));
        // Sarg[1, 3; NULL AS TRUE]
        assertSameRecords(
                List.of(new Record("a", "a"), new Record("b", "b"), new Record("c", "c"), new Record("d", "d")),
                this.executeOnNulls(join + "a.col1 IN (1, 3) OR a.col1 IS NULL", Java.platform()));
    }

    @Test
    void javaProjectionWithNulls() throws Exception {
        assertSameRecords(
                List.of(new Record(11.0, 2.0), new Record(null, null), new Record(null, 6.0), new Record(null, null)),
                this.executeOnNulls("SELECT col1 + col2, col1 * 2 FROM fs.exampleNull", Java.platform()));
    }

    @Test
    void javaJoinSkipsNullKeys() throws Exception {
        // NULL never equals NULL, so rows b and d do not join with each other
        assertSameRecords(List.of(new Record("a", "a"), new Record("c", "c")), this.executeOnNulls(
                "SELECT a.col3, b.col3 FROM fs.exampleNull AS a JOIN fs.exampleNull AS b ON a.col1 = b.col1",
                Java.platform()));
        assertSameRecords(List.of(new Record("a", "a")), this.executeOnNulls(
                "SELECT a.col3, b.col3 FROM fs.exampleNull AS a JOIN fs.exampleNull AS b"
                        + " ON a.col1 = b.col1 AND a.col2 = b.col2",
                Java.platform()));
    }

    private List<Record> executeOnNulls(final String sql, final Platform platform) throws Exception {
        final SqlContext sqlContext = this.createSqlContext("/data/exampleNull.csv");

        final Tuple2<Collection<Record>, WayangPlan> t = this.buildCollectorAndWayangPlan(sqlContext, sql);
        PlanTraversal.upstream().traverse(t.field1.getSinks()).getTraversedNodes()
                .forEach(node -> node.addTargetPlatform(platform));
        sqlContext.execute(t.field1);

        return new ArrayList<>(t.field0);
    }

    private static void assertSameRecords(final List<Record> expected, final List<Record> actual) {
        final Map<Record, Long> expectedTally = expected.stream()
                .collect(Collectors.groupingBy(rec -> rec, Collectors.counting()));
        final Map<Record, Long> actualTally = actual.stream()
                .collect(Collectors.groupingBy(rec -> rec, Collectors.counting()));
        assertEquals(expectedTally, actualTally, "expected " + expected + ", got: " + actual);
    }

    @Test
    void filterNotEqualsValue() throws Exception {
        final SqlContext sqlContext = this.createSqlContext("/data/largeLeftTableIndex.csv");

        final Tuple2<Collection<Record>, WayangPlan> t = this.buildCollectorAndWayangPlan(sqlContext,
                "SELECT * FROM fs.largeLeftTableIndex WHERE (largeLeftTableIndex.NAMEA <> 'test1')" //
        );

        final Collection<Record> result = t.field0;
        final WayangPlan wayangPlan = t.field1;

        sqlContext.execute(wayangPlan);

        assertTrue(result.stream().noneMatch(rec -> rec.getField(0).equals("test1")));
    }

    @Test
    void filterIsNotNull() throws Exception {
        final SqlContext sqlContext = createSqlContext("/data/largeLeftTableIndex.csv");

        final Tuple2<Collection<Record>, WayangPlan> t = this.buildCollectorAndWayangPlan(sqlContext,
                "SELECT * FROM fs.largeLeftTableIndex WHERE (largeLeftTableIndex.NAMEA IS NOT NULL)" //
        );

        final Collection<Record> result = t.field0;
        final WayangPlan wayangPlan = t.field1;
        sqlContext.execute(wayangPlan);

        assertTrue(result.stream().noneMatch(rec -> rec.getField(0) == null));
    }

    @Test
    void javaReduceBy() throws Exception {
        final SqlContext sqlContext = createSqlContext("/data/largeLeftTableIndex.csv");

        final Tuple2<Collection<Record>, WayangPlan> t = this.buildCollectorAndWayangPlan(sqlContext,
                "select exampleSmallA.COLA, count(*) from fs.exampleSmallA group by exampleSmallA.COLA");

        final Collection<Record> result = t.field0;
        final WayangPlan wayangPlan = t.field1;

        PlanTraversal.upstream().traverse(wayangPlan.getSinks()).getTraversedNodes()
                .forEach(node -> node.addTargetPlatform(Java.platform()));

        sqlContext.execute(wayangPlan);

        assertTrue(result.stream().anyMatch(rec -> rec.equals(new Record("item1", 2))));
    }

    @Test
    void javaCrossJoin() throws Exception {
        final SqlContext sqlContext = createSqlContext("/data/largeLeftTableIndex.csv");

        final Tuple2<Collection<Record>, WayangPlan> t = this.buildCollectorAndWayangPlan(sqlContext,
                "select * from fs.exampleSmallA cross join fs.exampleSmallB");

        final Collection<Record> result = t.field0;
        final WayangPlan wayangPlan = t.field1;

        sqlContext.execute(wayangPlan);

        final List<Record> shouldBe = Arrays.asList(new Record("item1", "item2", "item1", "item2", "item3"),
                new Record("item1", "item2", "item1", "item2", "item3"),
                new Record("item1", "item2", "item1", "item2", "item3"),
                new Record("item1", "item2", "item1", "item2", "item3"), new Record("item1", "item2", "x", "x", "x"),
                new Record("item1", "item2", "x", "x", "x"));

        final Map<Record, Integer> resultTally = result.stream()
                .collect(Collectors.toMap(rec -> rec, rec -> 1, Integer::sum));
        final Map<Record, Integer> shouldBeTally = shouldBe.stream()
                .collect(Collectors.toMap(rec -> rec, rec -> 1, Integer::sum));

        assertEquals(resultTally, shouldBeTally);
    }

    @Test
    void filterWithNotLike() throws Exception {
        final SqlContext sqlContext = createSqlContext("/data/largeLeftTableIndex.csv");

        final Tuple2<Collection<Record>, WayangPlan> t = this.buildCollectorAndWayangPlan(sqlContext,
                "SELECT * FROM fs.largeLeftTableIndex WHERE (largeLeftTableIndex.NAMEA NOT LIKE '_est1')" //
        );

        final Collection<Record> result = t.field0;
        final WayangPlan wayangPlan = t.field1;
        sqlContext.execute(wayangPlan);

        assertTrue(result.stream().noneMatch(rec -> rec.getString(0).equals("test1")));
    }

    @Test
    void javaFilterWithAlgebra() throws Exception {
        final SqlContext sqlContext = createSqlContext("/data/exampleInt.csv");

        final Tuple2<Collection<Record>, WayangPlan> t = this.buildCollectorAndWayangPlan(sqlContext,
                "SELECT * FROM fs.exampleInt WHERE exampleInt.NAMEC = 0 - 1 + 1" //
        );

        final Collection<Record> result = t.field0;
        final WayangPlan wayangPlan = t.field1;
        sqlContext.execute(wayangPlan);

        assertEquals(0, result.size());
    }

    @Test
    void filterWithLike() throws Exception {
        final SqlContext sqlContext = createSqlContext("/data/largeLeftTableIndex.csv");

        final Tuple2<Collection<Record>, WayangPlan> t = this.buildCollectorAndWayangPlan(sqlContext,
                "SELECT * FROM fs.largeLeftTableIndex WHERE largeLeftTableIndex.NAMEA LIKE '_est1'" //
        );

        final Collection<Record> result = t.field0;
        final WayangPlan wayangPlan = t.field1;
        sqlContext.execute(wayangPlan);

        assertTrue(result.stream().anyMatch(rec -> rec.equals(new Record("test1", "test1", "test2"))));
    }

    @Test
    void javaLimit() throws Exception {
        final SqlContext sqlContext = createSqlContext("/data/exampleSort.csv");

        final Tuple2<Collection<Record>, WayangPlan> t = this.buildCollectorAndWayangPlan(sqlContext,
                "SELECT col1, col2, col3, count(*) as total from fs.exampleSort group by col1, col2, col3 order by col1 desc, col2, col3 desc LIMIT 1");

        final Collection<Record> r = t.field0;
        final WayangPlan wayangPlan = t.field1;

        sqlContext.execute(wayangPlan);

        final List<Record> result = new ArrayList<>(r);

        assertEquals(1, result.size());
        assertEquals(new Record(2, "a", "a", 2), result.get(0));
    }

    @Test
    void javaLimitNoSort() throws Exception {
        final SqlContext sqlContext = createSqlContext("/data/exampleSort.csv");

        final Tuple2<Collection<Record>, WayangPlan> t = this.buildCollectorAndWayangPlan(sqlContext,
                "SELECT col1, col2, col3 from fs.exampleSort LIMIT 2");

        final Collection<Record> r = t.field0;
        final WayangPlan wayangPlan = t.field1;

        sqlContext.execute(wayangPlan);

        final List<Record> result = new ArrayList<>(r);

        assertEquals(2, result.size());
    }

    @Test
    void javaSort() throws Exception {
        final SqlContext sqlContext = createSqlContext("/data/exampleSort.csv");

        final Tuple2<Collection<Record>, WayangPlan> t = this.buildCollectorAndWayangPlan(sqlContext,
                "SELECT col1, col2, col3, count(*) as total from fs.exampleSort group by col1, col2, col3 order by col1 desc, col2, col3 desc");

        final Collection<Record> r = t.field0;
        final WayangPlan wayangPlan = t.field1;

        sqlContext.execute(wayangPlan);

        final List<Record> result = new ArrayList<>(r);

        assertEquals(new Record(2, "a", "a", 2), result.get(0));
        assertEquals(new Record(1, "a", "b", 1), result.get(1));
        assertEquals(new Record(1, "a", "a", 1), result.get(2));
        assertEquals(new Record(1, "b", "b", 1), result.get(3));
        assertEquals(new Record(0, "a", "b", 1), result.get(4));
        assertEquals(new Record(0, "a", "a", 1), result.get(5));
        assertEquals(new Record(0, "b", "b", 1), result.get(6));
    }

    @Test
    void joinWithLargeLeftTableIndexCorrect() throws Exception {
        final SqlContext sqlContext = createSqlContext("/data/largeLeftTableIndex.csv");

        final Tuple2<Collection<Record>, WayangPlan> t = this.buildCollectorAndWayangPlan(sqlContext,
                "SELECT * FROM fs.largeLeftTableIndex AS na INNER JOIN fs.largeLeftTableIndex AS nb ON na.NAMEB = nb.NAMEA " //
        );

        final Collection<Record> result = t.field0;
        final WayangPlan wayangPlan = t.field1;
        sqlContext.execute(wayangPlan);

        final List<Record> shouldBe = Arrays.asList(new Record("test1", "test1", "test2", "test1", "test1", "test2"),
                new Record("test2", "", "test2", "", "test2", "test2"),
                new Record("", "test2", "test2", "test2", "", "test2"));

        final Map<Record, Integer> resultTally = result.stream()
                .collect(Collectors.toMap(rec -> rec, rec -> 1, Integer::sum));
        final Map<Record, Integer> shouldBeTally = shouldBe.stream()
                .collect(Collectors.toMap(rec -> rec, rec -> 1, Integer::sum));

        assertEquals(resultTally, shouldBeTally);
    }

    @Test
    void joinWithLargeLeftTableIndexMirrorAlias() throws Exception {
        final SqlContext sqlContext = createSqlContext("/data/largeLeftTableIndex.csv");

        final Tuple2<Collection<Record>, WayangPlan> t = this.buildCollectorAndWayangPlan(sqlContext,
                "SELECT * FROM fs.largeLeftTableIndex AS na INNER JOIN fs.largeLeftTableIndex AS nb ON nb.NAMEB = na.NAMEA " //
        );

        final Collection<Record> result = t.field0;
        final WayangPlan wayangPlan = t.field1;
        sqlContext.execute(wayangPlan);

        final List<Record> shouldBe = Arrays.asList(new Record("test1", "test1", "test2", "test1", "test1", "test2"),
                new Record("test2", "", "test2", "", "test2", "test2"),
                new Record("", "test2", "test2", "test2", "", "test2"));

        final Map<Record, Integer> resultTally = result.stream()
                .collect(Collectors.toMap(rec -> rec, rec -> 1, Integer::sum));
        final Map<Record, Integer> shouldBeTally = shouldBe.stream()
                .collect(Collectors.toMap(rec -> rec, rec -> 1, Integer::sum));

        assertEquals(resultTally, shouldBeTally);
    }

    @Test
    void sparkFilter() throws Exception {
        final SqlContext sqlContext = createSqlContext("/data/largeLeftTableIndex.csv");

        final Tuple2<Collection<Record>, WayangPlan> t = this.buildCollectorAndWayangPlan(sqlContext,
                "SELECT * FROM fs.largeLeftTableIndex AS na WHERE na.NAMEA = 'test1'" //
        );

        final Collection<Record> result = t.field0;
        final WayangPlan wayangPlan = t.field1;

        PlanTraversal.upstream().traverse(wayangPlan.getSinks()).getTraversedNodes()
                .forEach(node -> node.addTargetPlatform(Spark.platform()));

        sqlContext.execute(wayangPlan);

        assertTrue(result.stream().anyMatch(rec -> rec.equals(new Record("test1", "test1", "test2"))));
    }

    @Test
    void sparkGroupedAggregatesSkipNulls() throws Exception {
        final SqlContext sqlContext = this.createSqlContext("/data/exampleNullGroups.csv");
        final Tuple2<Collection<Record>, WayangPlan> t = this.buildCollectorAndWayangPlan(sqlContext,
                "SELECT col2, COUNT(col1), SUM(col1), AVG(col1) FROM fs.exampleNullGroups GROUP BY col2");
        final Collection<Record> result = t.field0;
        final WayangPlan wayangPlan = t.field1;

        PlanTraversal.upstream().traverse(wayangPlan.getSinks()).getTraversedNodes()
                .forEach(node -> node.addTargetPlatform(Spark.platform()));

        sqlContext.execute(wayangPlan);

        final List<Record> expected = List.of(
                new Record("a", 1, 1, 1.0),
                new Record("b", 2, 8, 4.0),
                new Record("c", 0, null, null));
        assertEquals(expected.size(), result.size());
        assertTrue(result.containsAll(expected), "expected " + expected + ", got: " + result);
    }

    @Test
    void sparkFilterThreeValuedLogic() throws Exception {
        assertSameRecords(List.of(NULL_ROW_C),
                this.executeOnNulls("SELECT * FROM fs.exampleNull WHERE col1 <> 1", Spark.platform()));
        assertSameRecords(List.of(NULL_ROW_B, NULL_ROW_C),
                this.executeOnNulls("SELECT * FROM fs.exampleNull WHERE col1 > 1 OR col2 > 15", Spark.platform()));
    }

    @Test
    void sparkProjectionWithNulls() throws Exception {
        assertSameRecords(
                List.of(new Record(11.0, 2.0), new Record(null, null), new Record(null, 6.0), new Record(null, null)),
                this.executeOnNulls("SELECT col1 + col2, col1 * 2 FROM fs.exampleNull", Spark.platform()));
    }

    @Test
    void sparkJoinSkipsNullKeys() throws Exception {
        assertSameRecords(List.of(new Record("a", "a"), new Record("c", "c")), this.executeOnNulls(
                "SELECT a.col3, b.col3 FROM fs.exampleNull AS a JOIN fs.exampleNull AS b ON a.col1 = b.col1",
                Spark.platform()));
        assertSameRecords(List.of(new Record("a", "a")), this.executeOnNulls(
                "SELECT a.col3, b.col3 FROM fs.exampleNull AS a JOIN fs.exampleNull AS b"
                        + " ON a.col1 = b.col1 AND a.col2 = b.col2",
                Spark.platform()));
    }

    @Test
    void sparkAggregate() throws Exception {
        final SqlContext sqlContext = this.createSqlContext("/data/largeLeftTableIndex.csv");
        final Tuple2<Collection<Record>, WayangPlan> t = this.buildCollectorAndWayangPlan(sqlContext,
                "SELECT largeLeftTableIndex.NAMEC, COUNT(*) FROM fs.largeLeftTableIndex GROUP BY NAMEC");
        final Collection<Record> result = t.field0;
        final WayangPlan wayangPlan = t.field1;

        // except reduce by
        PlanTraversal.upstream().traverse(wayangPlan.getSinks()).getTraversedNodes()
                .forEach(node -> node.addTargetPlatform(Spark.platform()));

        sqlContext.execute(wayangPlan);

        final Record rec = result.stream().findFirst().orElseThrow(() -> new RuntimeException("No record found"));
        assertEquals(2, rec.size());
        assertEquals(3, rec.getInt(1));
    }

    @Test
    void sparkInnerJoin() throws Exception {
        final SqlContext sqlContext = createSqlContext("/data/largeLeftTableIndex.csv");

        final Tuple2<Collection<Record>, WayangPlan> t = this.buildCollectorAndWayangPlan(sqlContext,
                "SELECT * FROM fs.largeLeftTableIndex AS na INNER JOIN fs.largeLeftTableIndex AS nb ON nb.NAMEB = na.NAMEA " //
        );

        final Collection<Record> result = t.field0;
        final WayangPlan wayangPlan = t.field1;

        PlanTraversal.upstream().traverse(wayangPlan.getSinks()).getTraversedNodes()
                .forEach(node -> node.addTargetPlatform(Spark.platform()));

        sqlContext.execute(wayangPlan);

        final List<Record> shouldBe = Arrays.asList(new Record("test1", "test1", "test2", "test1", "test1", "test2"),
                new Record("test2", "", "test2", "", "test2", "test2"),
                new Record("", "test2", "test2", "test2", "", "test2"));

        final Map<Record, Integer> resultTally = result.stream()
                .collect(Collectors.toMap(rec -> rec, rec -> 1, Integer::sum));
        final Map<Record, Integer> shouldBeTally = shouldBe.stream()
                .collect(Collectors.toMap(rec -> rec, rec -> 1, Integer::sum));

        assertEquals(resultTally, shouldBeTally);
    }

    @Test
    void serializeProjection() throws Exception {
        final RexBuilder rb = new RexBuilder(new JavaTypeFactoryImpl());

        final RelDataTypeFactory typeFactory = rb.getTypeFactory();
        final RelDataType intType = typeFactory.createSqlType(SqlTypeName.INTEGER);
        final RelDataType rowType = typeFactory.createStructType(Arrays.asList(intType, intType, intType),
                Arrays.asList("x", "b", "y"));

        final RexNode inputRefX = rb.makeInputRef(rowType, 0);
        final RexNode inputRefB = rb.makeInputRef(rowType, 1);
        final RexNode inputRefY = rb.makeInputRef(rowType, 2);
        final SqlOperator add = SqlStdOperatorTable.PLUS;
        final SqlOperator multiply = SqlStdOperatorTable.MULTIPLY;

        final RexNode addition = rb.makeCall(add, Arrays.asList(inputRefX, inputRefB));
        final RexNode multiplication = rb.makeCall(multiply, Arrays.asList(addition, inputRefY));

        final RexCall projection = (RexCall) multiplication;

        final ProjectMapFuncImpl impl = new ProjectMapFuncImpl(Arrays.asList(projection));

        final ByteArrayOutputStream byteOutStream = new ByteArrayOutputStream();
        final ObjectOutputStream outStream = new ObjectOutputStream(byteOutStream);
        outStream.writeObject(impl);
        outStream.close();

        final ByteArrayInputStream byteInStream = new ByteArrayInputStream(byteOutStream.toByteArray());
        final ObjectInputStream inStream = new ObjectInputStream(byteInStream);
        final ProjectMapFuncImpl deserializedImpl = (ProjectMapFuncImpl) inStream.readObject();
        inStream.close();

        final Record testRecord = new Record(1, 2, 3);

        assertEquals(impl.apply(testRecord), deserializedImpl.apply(testRecord));
    }

    @Test
    void exampleFilterTableRefToTableRef() throws Exception {
        final SqlContext sqlContext = createSqlContext("/data/exampleRefToRef.csv");

        final Tuple2<Collection<Record>, WayangPlan> t = this.buildCollectorAndWayangPlan(sqlContext,
                "SELECT * FROM fs.exampleRefToRef WHERE exampleRefToRef.NAMEA = exampleRefToRef.NAMEB" //
        );

        final Collection<Record> result = t.field0;
        final WayangPlan wayangPlan = t.field1;
        sqlContext.execute(wayangPlan);

        assertTrue(result.stream().anyMatch(rec -> rec.equals(new Record("test1", "test1"))));
    }

    @Test
    void exampleMinWithStrings() throws Exception {
        final SqlContext sqlContext = createSqlContext("/data/exampleMin.csv");

        final Tuple2<Collection<Record>, WayangPlan> t = this.buildCollectorAndWayangPlan(sqlContext,
                "SELECT MIN(exampleMin.NAME) FROM fs.exampleMin" //
        );
        final Collection<Record> result = t.field0;
        final WayangPlan wayangPlan = t.field1;
        sqlContext.execute(wayangPlan);

        assertEquals("AA",
                result.stream().findAny().orElseThrow(() -> new RuntimeException("No record found")).getString(0));
    }

    @Test
    void exampleCustomDelimiter() throws Exception {
        final String calciteModel = "{\r\n" + //
                "    \"calcite\": {\r\n" + //
                "      \"version\": \"1.0\",\r\n" + //
                "      \"defaultSchema\": \"wayang\",\r\n" + //
                "      \"schemas\": [\r\n" + //
                "        {\r\n" + //
                "          \"name\": \"fs\",\r\n" + //
                "          \"type\": \"custom\",\r\n" + //
                "          \"factory\": \"org.apache.calcite.adapter.file.FileSchemaFactory\",\r\n" + //
                "          \"operand\": {\r\n" + //
                "            \"directory\": \"" + "/" + this.getClass().getResource("/data").getPath() + "\",\r\n" + //
                "            \"delimiter\": \"|\"" + "          }\r\n" + //
                "        }\r\n" + //
                "      ]\r\n" + //
                "    }\r\n" + //
                "  }";

        final JsonNode calciteModelJSON = new ObjectMapper().readTree(calciteModel);

        final Configuration configuration = new ModelParser(new Configuration(), calciteModelJSON).setProperties();
        assertNotNull(configuration, "Could not get configuration with calcite model: " + calciteModel);

        final String tableResourceName = "/data/exampleDelimiter.csv";

        final String dataPath = this.getClass().getResource(tableResourceName).getPath();
        assertTrue(dataPath != null && !dataPath.isEmpty(),
                "Could not get table resource from path: " + tableResourceName);

        configuration.setProperty("wayang.fs.table.url", dataPath);

        configuration.setProperty("wayang.ml.executions.file", "mle" + ".txt");

        configuration.setProperty("wayang.ml.optimizations.file", "mlo" + ".txt");

        configuration.setProperty("wayang.ml.experience.enabled", "false");

        final SqlContext sqlContext = new SqlContext(configuration);

        final Tuple2<Collection<Record>, WayangPlan> t = this.buildCollectorAndWayangPlan(sqlContext,
                "SELECT count(*) FROM fs.exampleDelimiter" //
        );

        final Collection<Record> result = t.field0;
        final WayangPlan wayangPlan = t.field1;
        sqlContext.execute(wayangPlan);

        assertEquals(result.size(), 1);
        assertEquals(result.stream().findFirst().get().getInt(0), 3);
    }

    @Test
    void sqlApiMultiConditionJoinGeneratesJdbcSql() throws Exception {
        final JavaTypeFactoryImpl typeFactory = new JavaTypeFactoryImpl();
        final RexBuilder rexBuilder = new RexBuilder(typeFactory);

        final VolcanoPlanner planner = new VolcanoPlanner(RelOptCostImpl.FACTORY, Contexts.empty());
        planner.addRelTraitDef(ConventionTraitDef.INSTANCE);
        final RelOptCluster cluster = RelOptCluster.create(planner, rexBuilder);

        final SchemaPlus rootSchema = Frameworks.createRootSchema(true);
        final RelDataType ordersRowType = new Builder(typeFactory)
                .add("order_id", typeFactory.createJavaType(Integer.class))
                .add("customer_id", typeFactory.createJavaType(Integer.class))
                .add("product_id", typeFactory.createJavaType(Integer.class)).build();

        final RelDataType shipmentsRowType = new Builder(typeFactory)
                .add("order_id", typeFactory.createJavaType(Integer.class))
                .add("customer_id", typeFactory.createJavaType(Integer.class))
                .add("ship_date", typeFactory.createJavaType(String.class)).build();

        rootSchema.add("orders", new AbstractTable() {
            @Override
            public RelDataType getRowType(final RelDataTypeFactory typeFactory) {
                return ordersRowType;
            }
        });

        rootSchema.add("shipments", new AbstractTable() {
            @Override
            public RelDataType getRowType(final RelDataTypeFactory typeFactory) {
                return shipmentsRowType;
            }
        });

        final Properties configProperties = Optimizer.ConfigProperties.getDefaults();
        final RelDataTypeFactory relDataTypeFactory = new JavaTypeFactoryImpl();

        final Optimizer optimizer = Optimizer.create(CalciteSchema.from(rootSchema), configProperties,
                relDataTypeFactory);

        final SqlNode sqlNode = optimizer.parseSql(
                "SELECT * FROM orders JOIN shipments ON orders.order_id = shipments.order_id AND orders.customer_id = shipments.customer_id");
        final SqlNode validatedSqlNode = optimizer.validate(sqlNode);
        final RelNode relNode = optimizer.convert(validatedSqlNode);

        final RuleSet rules = RuleSets.ofList(CoreRules.FILTER_INTO_JOIN, WayangRules.WAYANG_TABLESCAN_RULE,
                WayangRules.WAYANG_TABLESCAN_ENUMERABLE_RULE, WayangRules.WAYANG_PROJECT_RULE,
                WayangRules.WAYANG_FILTER_RULE, WayangRules.WAYANG_JOIN_RULE, WayangRules.WAYANG_AGGREGATE_RULE,
                WayangRules.WAYANG_SORT_RULE);

        final RelNode wayangRel = optimizer.optimize(relNode, relNode.getTraitSet().plus(WayangConvention.INSTANCE),
                rules);

        final WayangPlan plan = Optimizer.convert(wayangRel, new ArrayList<Record>());

        final ProjectionMapping projectionMapping = new ProjectionMapping();
        final PlanTransformation projectionTransformation = projectionMapping.getTransformations().iterator().next()
                .thatReplaces();

        plan.applyTransformations(Arrays.asList(projectionTransformation));

        final Collection<Operator> operators = PlanTraversal.upstream().traverse(plan.getSinks()).getTraversedNodes();

        final JdbcTableSource ordersTable = operators.stream().filter(op -> op instanceof JdbcTableSource)
                .map(JdbcTableSource.class::cast).filter(table -> table.getTableName().equals("orders")).findFirst()
                .orElseThrow(() -> new RuntimeException("Orders table not found"));

        final JdbcTableSource shipmentsTable = operators.stream().filter(op -> op instanceof JdbcTableSource)
                .map(JdbcTableSource.class::cast).filter(table -> table.getTableName().equals("shipments")).findFirst()
                .orElseThrow(() -> new RuntimeException("Shipments table not found"));

        assertNotNull(ordersTable, "orders table should be present");
        assertNotNull(shipmentsTable, "shipments table should be present");

        final org.apache.wayang.basic.operators.JoinOperator<?, ?, ?> joinOp = operators.stream()
                .filter(op -> op instanceof org.apache.wayang.basic.operators.JoinOperator)
                .map(op -> (org.apache.wayang.basic.operators.JoinOperator<?, ?, ?>) op).findFirst()
                .orElseThrow(() -> new RuntimeException("Join operator not found"));

        assertNotNull(joinOp, "Join operator should be present");

        // Verify the join operator has SQL implementations with correct field names
        // This validates that WayangMultiConditionJoinVisitor called
        // withSqlImplementation()
        final Tuple<String, String> leftSqlImpl = joinOp.getKeyDescriptor0().getSqlImplementation();
        final Tuple<String, String> rightSqlImpl = joinOp.getKeyDescriptor1().getSqlImplementation();

        assertNotNull(leftSqlImpl, "Left join key should have SQL implementation");
        assertNotNull(rightSqlImpl, "Right join key should have SQL implementation");

        // Verify table names
        assertEquals("orders", leftSqlImpl.field0, "Left table should be 'orders'");
        assertEquals("shipments", rightSqlImpl.field0, "Right table should be 'shipments'");

        // Verify field names are comma-separated (multi-condition)
        final String leftFields = leftSqlImpl.field1;
        final String rightFields = rightSqlImpl.field1;

        assertTrue(leftFields.contains("order_id") && leftFields.contains("customer_id"),
                "Left SQL implementation should contain both order_id and customer_id, got: " + leftFields);
        assertTrue(rightFields.contains("order_id") && rightFields.contains("customer_id"),
                "Right SQL implementation should contain both order_id and customer_id, got: " + rightFields);

        // Verify comma-separated format
        assertTrue(leftFields.contains(","), "Left fields should be comma-separated for multi-condition join");
        assertTrue(rightFields.contains(","), "Right fields should be comma-separated for multi-condition join");
    }

    /**
     * Method for building {@link WayangPlan}s useful for testing, benchmarking and
     * other usages where you want to handle the intermediate {@link WayangPlan}
     *
     * @param sql     sql query string with the {@code ;} cut off
     * @param udfJars
     * @return a {@link WayangPlan} of a given sql string
     * @throws SqlParseException
     * @throws SQLException
     */
    static Tuple2<Collection<Record>, WayangPlan> buildCollectorAndWayangPlan(final SqlContext context,
            final String sql, final String... udfJars) throws SqlParseException, SQLException {
        final Properties configProperties = Optimizer.ConfigProperties.getDefaults();
        final RelDataTypeFactory relDataTypeFactory = new JavaTypeFactoryImpl();

        final Optimizer optimizer = Optimizer.create(SchemaUtils.getSchema(context.getConfiguration()),
                configProperties, relDataTypeFactory);

        final SqlNode sqlNode = optimizer.parseSql(sql);
        final SqlNode validatedSqlNode = optimizer.validate(sqlNode);
        final RelNode relNode = optimizer.convert(validatedSqlNode);

        final RuleSet rules = RuleSets.ofList(CoreRules.FILTER_INTO_JOIN, WayangRules.WAYANG_TABLESCAN_RULE,
                WayangRules.WAYANG_TABLESCAN_ENUMERABLE_RULE, WayangRules.WAYANG_PROJECT_RULE,
                WayangRules.WAYANG_FILTER_RULE, WayangRules.WAYANG_JOIN_RULE, WayangRules.WAYANG_AGGREGATE_RULE,
                WayangRules.WAYANG_SORT_RULE);

        final RelNode wayangRel = optimizer.optimize(relNode, relNode.getTraitSet().plus(WayangConvention.INSTANCE),
                rules);

        final Collection<Record> collector = new ArrayList<>();

        final WayangPlan wayangPlan = Optimizer.convertWithConfig(wayangRel, context.getConfiguration(), collector);

        return new Tuple2<>(collector, wayangPlan);
    }

    static SqlContext createSqlContext(final String tableResourceName)
            throws IOException, ParseException, SQLException {
        final String calciteModel = "{\r\n" + "    \"calcite\": {\r\n" + "      \"version\": \"1.0\",\r\n"
                + "      \"defaultSchema\": \"wayang\",\r\n" + "      \"schemas\": [\r\n" + "        {\r\n"
                + "          \"name\": \"fs\",\r\n" + "          \"type\": \"custom\",\r\n"
                + "          \"factory\": \"org.apache.calcite.adapter.file.FileSchemaFactory\",\r\n"
                + "          \"operand\": {\r\n" + "            \"directory\": \"" + "/"
                + SqlToWayangRelTest.class.getResource("/data").getPath() + "\"\r\n" + "          }\r\n" + "        }\r\n"
                + "      ]\r\n" + "    }\r\n" + "  }";

        final JsonNode calciteModelJSON = new ObjectMapper().readTree(calciteModel);

        final Configuration configuration = new ModelParser(new Configuration(), calciteModelJSON).setProperties();
        assertNotNull(configuration, "Could not get configuration with calcite model: " + calciteModel);

        final String dataPath = SqlToWayangRelTest.class.getResource(tableResourceName).getPath();
        assertTrue(dataPath != null && !dataPath.isEmpty(),
                "Could not get table resource from path: " + tableResourceName);

        configuration.setProperty("wayang.fs.table.url", dataPath);

        configuration.setProperty("wayang.ml.executions.file", "mle" + ".txt");

        configuration.setProperty("wayang.ml.optimizations.file", "mlo" + ".txt");

        configuration.setProperty("wayang.ml.experience.enabled", "false");

        return new SqlContext(configuration);
    }
}
