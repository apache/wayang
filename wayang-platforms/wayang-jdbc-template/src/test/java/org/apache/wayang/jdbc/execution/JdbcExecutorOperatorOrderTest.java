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

package org.apache.wayang.jdbc.execution;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import org.apache.wayang.basic.data.Record;
import org.apache.wayang.core.api.Configuration;
import org.apache.wayang.core.api.Job;
import org.apache.wayang.core.api.exception.WayangException;
import org.apache.wayang.core.function.PredicateDescriptor;
import org.apache.wayang.core.function.ReduceDescriptor;
import org.apache.wayang.core.function.TransformationDescriptor;
import org.apache.wayang.core.optimizer.DefaultOptimizationContext;
import org.apache.wayang.core.plan.executionplan.ExecutionStage;
import org.apache.wayang.core.plan.executionplan.ExecutionTask;
import org.apache.wayang.core.plan.wayangplan.ExecutionOperator;
import org.apache.wayang.core.platform.CrossPlatformExecutor;
import org.apache.wayang.core.profiling.NoInstrumentationStrategy;
import org.apache.wayang.jdbc.channels.SqlQueryChannel;
import org.apache.wayang.jdbc.operators.SqlToStreamOperator;
import org.apache.wayang.jdbc.test.HsqldbFilterOperator;
import org.apache.wayang.jdbc.test.HsqldbGlobalReduceOperator;
import org.apache.wayang.jdbc.test.HsqldbJoinOperator;
import org.apache.wayang.jdbc.test.HsqldbPlatform;
import org.apache.wayang.jdbc.test.HsqldbProjectionOperator;
import org.apache.wayang.jdbc.test.HsqldbReduceByOperator;
import org.apache.wayang.jdbc.test.HsqldbSortOperator;
import org.apache.wayang.jdbc.test.HsqldbTableSinkOperator;
import org.apache.wayang.jdbc.test.HsqldbTableSource;
import org.junit.jupiter.api.Test;

/**
 * Checks that {@link JdbcExecutor} keeps the plan order of the operators in a JDBC stage, in particular that
 * operators following an aggregation are applied to the aggregated rows.
 */
class JdbcExecutorOperatorOrderTest {

    private static final String REDUCE = "col0,SUM(col1) AS total";

    @Test
    void filterBeforeReduceByStaysInWhere() {
        assertEquals("SELECT col0,SUM(col1) AS total FROM testA WHERE col1 > 1 GROUP BY col0",
                sqlFor(filter("col1 > 1"), reduceBy()));
    }

    @Test
    void filterAfterReduceByAppliesToAggregatedRows() {
        assertEquals("SELECT * FROM (SELECT " + REDUCE + " FROM testA GROUP BY col0) AS wayang_sq1 WHERE total > 1",
                sqlFor(reduceBy(), filter("total > 1")));
    }

    @Test
    void filtersOnBothSidesOfReduceBy() {
        assertEquals("SELECT * FROM (SELECT " + REDUCE + " FROM testA WHERE col1 > 0 GROUP BY col0) AS wayang_sq1"
                        + " WHERE total > 1",
                sqlFor(filter("col1 > 0"), reduceBy(), filter("total > 1")));
    }

    @Test
    void filterAfterGlobalReduceAppliesToAggregatedRow() {
        assertEquals("SELECT * FROM (SELECT SUM(col1) AS total FROM testA) AS wayang_sq1 WHERE total > 1",
                sqlFor(globalReduce(), filter("total > 1")));
    }

    @Test
    void projectionAfterReduceByIsKept() {
        assertEquals("SELECT total FROM (SELECT " + REDUCE + " FROM testA GROUP BY col0) AS wayang_sq1",
                sqlFor(reduceBy(), projection("total")));
    }

    @Test
    void sortBeforeFilterAfterReduceByMovesToOuterQuery() {
        assertEquals("SELECT * FROM (SELECT " + REDUCE + " FROM testA GROUP BY col0) AS wayang_sq1"
                        + " WHERE total > 1 ORDER BY total DESC",
                sqlFor(reduceBy(), sort("total", "DESC"), filter("total > 1")));
    }

    @Test
    void sortAfterReduceByNeedsNoSubquery() {
        assertEquals("SELECT " + REDUCE + " FROM testA GROUP BY col0 ORDER BY total DESC",
                sqlFor(reduceBy(), sort("total", "DESC")));
    }

    @Test
    void sortBeforeReduceByIsDropped() {
        assertEquals("SELECT " + REDUCE + " FROM testA GROUP BY col0",
                sqlFor(sort("col1", "ASC"), reduceBy()));
    }

    @Test
    void sortBeforeReduceByDoesNotMoveToOuterQuery() {
        assertEquals("SELECT * FROM (SELECT " + REDUCE + " FROM testA GROUP BY col0) AS wayang_sq1 WHERE total > 1",
                sqlFor(sort("col1", "ASC"), reduceBy(), filter("total > 1")));
    }

    @Test
    void sortBetweenTwoAggregationsIsDropped() {
        assertEquals("SELECT SUM(total) AS grand_total FROM (SELECT " + REDUCE + " FROM testA GROUP BY col0)"
                        + " AS wayang_sq1",
                sqlFor(reduceBy(), sort("total", "DESC"), globalReduce("SUM(total) AS grand_total")));
    }

    @Test
    void twoAggregationsNestTwoSubqueries() {
        assertEquals("SELECT * FROM (SELECT SUM(total) AS grand_total FROM (SELECT " + REDUCE
                        + " FROM testA GROUP BY col0) AS wayang_sq1 WHERE total > 1) AS wayang_sq2"
                        + " WHERE grand_total > 10",
                sqlFor(reduceBy(), filter("total > 1"), globalReduce("SUM(total) AS grand_total"),
                        filter("grand_total > 10")));
    }

    @Test
    void joinBeforeAggregationIsAllowed() {
        assertEquals("SELECT " + REDUCE + " FROM testA JOIN testB ON testB.col0=testA.col0 GROUP BY col0",
                sqlFor(join(), reduceBy()));
    }

    @Test
    void joinAfterReduceByIsRejected() {
        final WayangException e = assertThrows(WayangException.class, () -> sqlFor(reduceBy(), join()));
        assertTrue(e.getMessage().contains("join after an aggregation"), e.getMessage());
    }

    @Test
    void joinAfterSubqueryIsRejected() {
        final WayangException e = assertThrows(WayangException.class,
                () -> sqlFor(reduceBy(), filter("total > 1"), join()));
        assertTrue(e.getMessage().contains("join after an aggregation"), e.getMessage());
    }

    @Test
    void filterAfterReduceByReturnsAggregatedRows() throws SQLException {
        assertEquals(Arrays.asList("a=2", "b=5"),
                runOnHsqldb("SUM(col1) AS total", filter("total > 1")));
    }

    @Test
    void filterOnAliasShadowingInputColumnReturnsAggregatedRows() throws SQLException {
        // Before the fix this ran as "... WHERE col1 > 1 GROUP BY col0" and returned only b=5.
        assertEquals(Arrays.asList("a=2", "b=5"),
                runOnHsqldb("SUM(col1) AS col1", filter("col1 > 1")));
    }

    @Test
    void sinkStageAppliesFilterAfterReduceBy() throws SQLException {
        final Configuration configuration = new Configuration();
        createSalesTable(configuration);
        final ExecutionOperator sink = new HsqldbTableSinkOperator("order_test_target", new String[]{"col0", "col1"});
        ((HsqldbTableSinkOperator) sink).setMode("overwrite");

        execute(configuration, "order_test_sales",
                reduceBy("SUM(col1) AS total"), filter("total > 1"), sink);

        assertEquals(Arrays.asList("a=2", "b=5"), query(configuration, "SELECT * FROM order_test_target"));
    }

    private static ExecutionOperator join() {
        return new HsqldbJoinOperator<Record>(
                new TransformationDescriptor<Record, Record>().withSqlImplementation("testA", "col0"),
                new TransformationDescriptor<Record, Record>().withSqlImplementation("testB", "col0"));
    }

    private static ExecutionOperator filter(final String sql) {
        return new HsqldbFilterOperator(new PredicateDescriptor<>(null, Record.class).withSqlImplementation(sql));
    }

    private static ExecutionOperator reduceBy() {
        return reduceBy("SUM(col1) AS total");
    }

    private static ExecutionOperator reduceBy(final String aggregate) {
        return new HsqldbReduceByOperator(
                new TransformationDescriptor<Record, Record>().withSqlImplementation("col0", "col0"),
                new ReduceDescriptor<Record>(null, Record.class).withSqlImplementation(aggregate));
    }

    private static ExecutionOperator globalReduce() {
        return globalReduce("SUM(col1) AS total");
    }

    private static ExecutionOperator globalReduce(final String aggregate) {
        return new HsqldbGlobalReduceOperator(
                new ReduceDescriptor<Record>(null, Record.class).withSqlImplementation(aggregate));
    }

    private static ExecutionOperator projection(final String... fields) {
        return new HsqldbProjectionOperator(fields);
    }

    private static ExecutionOperator sort(final String field, final String direction) {
        return new HsqldbSortOperator(
                new TransformationDescriptor<Record, Record>().withSqlImplementation(field, direction));
    }

    /**
     * Runs a JDBC stage made of a table source followed by {@code operators} and returns the generated query.
     */
    private static String sqlFor(final ExecutionOperator... operators) {
        return execute(new Configuration(), "testA", operators);
    }

    /**
     * Runs {@code reduceBy(col0, aggregate)} followed by {@code next} on the sales table in HSQLDB and returns the
     * result rows as sorted {@code key=value} strings.
     */
    private static List<String> runOnHsqldb(final String aggregate, final ExecutionOperator next)
            throws SQLException {
        final Configuration configuration = new Configuration();
        createSalesTable(configuration);
        return query(configuration, execute(configuration, "order_test_sales", reduceBy(aggregate), next));
    }

    /** Creates the table {@code order_test_sales(col0, col1)} with the rows a=1, a=1, b=5, c=1. */
    private static void createSalesTable(final Configuration configuration) throws SQLException {
        try (Connection connection = HsqldbPlatform.getInstance().createDatabaseDescriptor(configuration)
                .createJdbcConnection();
             Statement statement = connection.createStatement()) {
            statement.execute("DROP TABLE IF EXISTS order_test_target");
            statement.execute("DROP TABLE IF EXISTS order_test_sales");
            statement.execute("CREATE TABLE order_test_sales (col0 VARCHAR(10), col1 INT)");
            statement.execute("INSERT INTO order_test_sales VALUES ('a', 1), ('a', 1), ('b', 5), ('c', 1)");
        }
    }

    private static List<String> query(final Configuration configuration, final String sql) throws SQLException {
        final List<String> rows = new ArrayList<>();
        try (Connection connection = HsqldbPlatform.getInstance().createDatabaseDescriptor(configuration)
                .createJdbcConnection();
             Statement statement = connection.createStatement();
             ResultSet resultSet = statement.executeQuery(sql)) {
            while (resultSet.next()) {
                rows.add(resultSet.getString(1) + "=" + resultSet.getInt(2));
            }
        }
        Collections.sort(rows);
        return rows;
    }

    /**
     * Runs a JDBC stage made of a table source on {@code table} followed by {@code operators}. Returns the
     * generated query, or {@code null} if the last operator is a table sink, in which case the query was executed.
     */
    private static String execute(final Configuration configuration, final String table,
                                  final ExecutionOperator... operators) {
        final Job job = mock(Job.class);
        when(job.getConfiguration()).thenReturn(configuration);
        when(job.getCrossPlatformExecutor())
                .thenReturn(new CrossPlatformExecutor(job, new NoInstrumentationStrategy()));
        final SqlQueryChannel.Descriptor sqlChannelDescriptor =
                HsqldbPlatform.getInstance().getSqlQueryChannelDescriptor();
        final ExecutionStage sqlStage = mock(ExecutionStage.class);

        final HsqldbTableSource tableSource = new HsqldbTableSource(table);
        final ExecutionTask sourceTask = new ExecutionTask(tableSource);
        sourceTask.setOutputChannel(0, new SqlQueryChannel(sqlChannelDescriptor, tableSource.getOutput(0)));
        sourceTask.setStage(sqlStage);

        ExecutionTask lastTask = sourceTask;
        for (final ExecutionOperator operator : operators) {
            final ExecutionTask task = new ExecutionTask(operator);
            lastTask.getOutputChannel(0).addConsumer(task, 0);
            if (operator.getNumOutputs() > 0) {
                task.setOutputChannel(0, new SqlQueryChannel(sqlChannelDescriptor, operator.getOutput(0)));
            }
            task.setStage(sqlStage);
            lastTask = task;
        }
        when(sqlStage.getStartTasks()).thenReturn(Collections.singleton(sourceTask));
        when(sqlStage.getTerminalTasks()).thenReturn(Collections.singleton(lastTask));

        final JdbcExecutor executor = new JdbcExecutor(HsqldbPlatform.getInstance(), job);
        if (lastTask.getOperator() instanceof HsqldbTableSinkOperator) {
            executor.execute(sqlStage, new DefaultOptimizationContext(job), job.getCrossPlatformExecutor());
            return null;
        }

        final SqlToStreamOperator sqlToStreamOperator = new SqlToStreamOperator(HsqldbPlatform.getInstance());
        final ExecutionTask sqlToStreamTask = new ExecutionTask(sqlToStreamOperator);
        lastTask.getOutputChannel(0).addConsumer(sqlToStreamTask, 0);
        sqlToStreamTask.setStage(mock(ExecutionStage.class));

        executor.execute(sqlStage, new DefaultOptimizationContext(job), job.getCrossPlatformExecutor());

        final SqlQueryChannel.Instance sqlQueryChannelInstance = (SqlQueryChannel.Instance) job
                .getCrossPlatformExecutor().getChannelInstance(sqlToStreamTask.getInputChannel(0));
        return sqlQueryChannelInstance.getSqlQuery();
    }
}
