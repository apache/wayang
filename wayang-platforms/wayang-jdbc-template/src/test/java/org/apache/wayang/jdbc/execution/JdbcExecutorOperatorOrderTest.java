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
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.Collections;

import org.apache.wayang.basic.data.Record;
import org.apache.wayang.core.api.Configuration;
import org.apache.wayang.core.api.Job;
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
import org.apache.wayang.jdbc.test.HsqldbPlatform;
import org.apache.wayang.jdbc.test.HsqldbProjectionOperator;
import org.apache.wayang.jdbc.test.HsqldbReduceByOperator;
import org.apache.wayang.jdbc.test.HsqldbSortOperator;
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

    private static ExecutionOperator filter(final String sql) {
        return new HsqldbFilterOperator(new PredicateDescriptor<>(null, Record.class).withSqlImplementation(sql));
    }

    private static ExecutionOperator reduceBy() {
        return new HsqldbReduceByOperator(
                new TransformationDescriptor<Record, Record>().withSqlImplementation("col0", "col0"),
                new ReduceDescriptor<Record>(null, Record.class).withSqlImplementation("SUM(col1) AS total"));
    }

    private static ExecutionOperator globalReduce() {
        return new HsqldbGlobalReduceOperator(
                new ReduceDescriptor<Record>(null, Record.class).withSqlImplementation("SUM(col1) AS total"));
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
        final Configuration configuration = new Configuration();
        final Job job = mock(Job.class);
        when(job.getConfiguration()).thenReturn(configuration);
        when(job.getCrossPlatformExecutor())
                .thenReturn(new CrossPlatformExecutor(job, new NoInstrumentationStrategy()));
        final SqlQueryChannel.Descriptor sqlChannelDescriptor =
                HsqldbPlatform.getInstance().getSqlQueryChannelDescriptor();
        final ExecutionStage sqlStage = mock(ExecutionStage.class);

        final HsqldbTableSource tableSource = new HsqldbTableSource("testA");
        final ExecutionTask sourceTask = new ExecutionTask(tableSource);
        sourceTask.setOutputChannel(0, new SqlQueryChannel(sqlChannelDescriptor, tableSource.getOutput(0)));
        sourceTask.setStage(sqlStage);

        ExecutionTask lastTask = sourceTask;
        for (final ExecutionOperator operator : operators) {
            final ExecutionTask task = new ExecutionTask(operator);
            lastTask.getOutputChannel(0).addConsumer(task, 0);
            task.setOutputChannel(0, new SqlQueryChannel(sqlChannelDescriptor, operator.getOutput(0)));
            task.setStage(sqlStage);
            lastTask = task;
        }
        when(sqlStage.getStartTasks()).thenReturn(Collections.singleton(sourceTask));
        when(sqlStage.getTerminalTasks()).thenReturn(Collections.singleton(lastTask));

        final SqlToStreamOperator sqlToStreamOperator = new SqlToStreamOperator(HsqldbPlatform.getInstance());
        final ExecutionTask sqlToStreamTask = new ExecutionTask(sqlToStreamOperator);
        lastTask.getOutputChannel(0).addConsumer(sqlToStreamTask, 0);
        sqlToStreamTask.setStage(mock(ExecutionStage.class));

        final JdbcExecutor executor = new JdbcExecutor(HsqldbPlatform.getInstance(), job);
        executor.execute(sqlStage, new DefaultOptimizationContext(job), job.getCrossPlatformExecutor());

        final SqlQueryChannel.Instance sqlQueryChannelInstance = (SqlQueryChannel.Instance) job
                .getCrossPlatformExecutor().getChannelInstance(sqlToStreamTask.getInputChannel(0));
        return sqlQueryChannelInstance.getSqlQuery();
    }
}
