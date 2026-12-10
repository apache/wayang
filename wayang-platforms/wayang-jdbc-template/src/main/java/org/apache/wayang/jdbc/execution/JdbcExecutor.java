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

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Collection;
import java.util.stream.Collectors;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.wayang.basic.data.Tuple2;
import org.apache.wayang.basic.operators.FilterOperator;
import org.apache.wayang.basic.operators.JoinOperator;
import org.apache.wayang.basic.operators.SpatialFilterOperator;
import org.apache.wayang.basic.operators.SpatialJoinOperator;
import org.apache.wayang.core.api.Configuration;
import org.apache.wayang.core.api.Job;
import org.apache.wayang.core.api.exception.WayangException;
import org.apache.wayang.core.optimizer.OptimizationContext;
import org.apache.wayang.core.plan.executionplan.Channel;
import org.apache.wayang.core.plan.executionplan.ExecutionStage;
import org.apache.wayang.core.plan.executionplan.ExecutionTask;
import org.apache.wayang.core.plan.wayangplan.ExecutionOperator;
import org.apache.wayang.core.platform.ExecutionState;
import org.apache.wayang.core.platform.Executor;
import org.apache.wayang.core.platform.ExecutorTemplate;
import org.apache.wayang.core.platform.PartialExecution;
import org.apache.wayang.core.platform.Platform;
import org.apache.wayang.core.platform.lineage.ExecutionLineageNode;
import org.apache.wayang.jdbc.channels.SqlQueryChannel;
import org.apache.wayang.jdbc.compiler.FunctionCompiler;
import org.apache.wayang.jdbc.operators.JdbcExecutionOperator;
import org.apache.wayang.jdbc.operators.JdbcGlobalReduceOperator;
import org.apache.wayang.jdbc.operators.JdbcJoinOperator;
import org.apache.wayang.jdbc.operators.JdbcProjectionOperator;
import org.apache.wayang.jdbc.operators.JdbcReduceByOperator;
import org.apache.wayang.jdbc.operators.JdbcSortOperator;
import org.apache.wayang.jdbc.operators.JdbcSourceOperator;
import org.apache.wayang.jdbc.operators.JdbcTableSinkOperator;
import org.apache.wayang.jdbc.platform.JdbcPlatformTemplate;

/**
 * {@link Executor} implementation for the {@link JdbcPlatformTemplate}.
 */
public class JdbcExecutor extends ExecutorTemplate {
    public static StringBuilder createSqlString(final JdbcExecutor jdbcExecutor, final JdbcSourceOperator sourceOp,
            final Collection<JdbcExecutionOperator> filterTasks, final JdbcProjectionOperator projectionTask, final JdbcGlobalReduceOperator globalReduceTask, final JdbcReduceByOperator reduceByTask, final JdbcSortOperator sortTask, 
            final Collection<JdbcExecutionOperator> joinTasks) {
        return createSqlString(jdbcExecutor, sourceOp, filterTasks, projectionTask, globalReduceTask, reduceByTask,
                sortTask, joinTasks, null);
    }

    public static StringBuilder createSqlString(final JdbcExecutor jdbcExecutor, final JdbcSourceOperator sourceOp,
            final Collection<JdbcExecutionOperator> filterTasks, final JdbcProjectionOperator projectionTask, final JdbcGlobalReduceOperator globalReduceTask, final JdbcReduceByOperator reduceByTask, final JdbcSortOperator sortTask,
            final Collection<JdbcExecutionOperator> joinTasks, final Configuration configuration) {
        final String sourceName = sourceOp.createSqlClause(
                jdbcExecutor.connection,
                jdbcExecutor.functionCompiler,
                configuration
        );
        return createSqlString(jdbcExecutor, sourceName, filterTasks, projectionTask, globalReduceTask,
                reduceByTask, sortTask, joinTasks, configuration);
    }

    /**
     * Composes a single {@code SELECT} over {@code sourceName}, which is either a table or a parenthesized,
     * aliased subquery produced by {@link SqlQueryBuilder}.
     */
    private static StringBuilder createSqlString(final JdbcExecutor jdbcExecutor, final String sourceName,
            final Collection<JdbcExecutionOperator> filterTasks, final JdbcProjectionOperator projectionTask,
            final JdbcGlobalReduceOperator globalReduceTask, final JdbcReduceByOperator reduceByTask,
            final JdbcSortOperator sortTask, final Collection<JdbcExecutionOperator> joinTasks,
            final Configuration configuration) {
        final Collection<String> conditions = filterTasks.stream()
                .map(op -> op.createSqlClause(jdbcExecutor.connection, jdbcExecutor.functionCompiler, configuration))
                .collect(Collectors.toList());
        final Collection<String> joins = joinTasks.stream()
                .map(op -> op.createSqlClause(jdbcExecutor.connection, jdbcExecutor.functionCompiler, configuration))
                .collect(Collectors.toList());
                
        final String selectClause;
            if (globalReduceTask != null) {
                selectClause = globalReduceTask.createSqlClause(
                    jdbcExecutor.connection,
                    jdbcExecutor.functionCompiler,
                    configuration
                );
            } else if (reduceByTask != null) {
                selectClause = reduceByTask.createSqlClause(
                    jdbcExecutor.connection,
                    jdbcExecutor.functionCompiler,
                    configuration
                );
            } else if (projectionTask != null) {
                selectClause = projectionTask.createSqlClause(
                    jdbcExecutor.connection,
                    jdbcExecutor.functionCompiler,
                    configuration
                );
            } else {
                selectClause = "*";
            }

        final StringBuilder sb = new StringBuilder(1000);
        sb.append("SELECT ").append(selectClause).append(" FROM ").append(sourceName);
        if (!joins.isEmpty()) {
            final String separator = " ";
            for (final String join : joins) {
                sb.append(separator).append(join);
            }
        }
        if (!conditions.isEmpty()) {
            sb.append(" WHERE ");
            sb.append(String.join(" AND ", conditions));
        }
        if (reduceByTask != null) {
            sb.append(" GROUP BY " + reduceByTask.getKeyDescriptor().getSqlImplementation().getField0());
        }        
        if (sortTask != null) {
            sb.append(sortTask.createSqlClause(
                jdbcExecutor.connection,
                jdbcExecutor.functionCompiler,
                configuration
            ));
        }

        // Intentionally no trailing ';'. A trailing semicolon is unnecessary for a
        // single-statement JDBC executeQuery and is rejected by strict SQL parsers
        // such as Trino and BigQuery. Postgres/SQLite/HSQLDB accept its absence.
        return sb;
    }

    /**
     * Creates a query channel and the sql statement
     * 
     * @param stage
     * @param context
     * @return a tuple containing the sql statement
     */
    protected static Tuple2<String, SqlQueryChannel.Instance> createSqlQuery(final ExecutionStage stage,
            final OptimizationContext context, final JdbcExecutor jdbcExecutor) {
        final Collection<?> startTasks = stage.getStartTasks();

        // Verify that we can handle this instance.
        JdbcExecutor.prepareSourceTasks(startTasks, jdbcExecutor, context.getConfiguration());
        final ExecutionTask startTask = JdbcExecutor.selectStartTask(startTasks, stage, context.getConfiguration());
        assert startTask.getOperator() instanceof JdbcSourceOperator
                : "Invalid JDBC stage: Start task has to be a JDBC source";

        // Extract the different types of ExecutionOperators from the stage.
        final JdbcSourceOperator sourceOp = (JdbcSourceOperator) startTask.getOperator();
        SqlQueryChannel.Instance tipChannelInstance = JdbcExecutor.instantiateOutboundChannel(startTask, context,
                jdbcExecutor);
        final SqlQueryBuilder queryBuilder = new SqlQueryBuilder(jdbcExecutor, sourceOp, context.getConfiguration());
        ExecutionTask nextTask = JdbcExecutor.findJdbcExecutionOperatorTaskInStage(startTask, stage);
        while (nextTask != null) {
            // Evaluate the nextTask, in plan order.
            queryBuilder.add(nextTask);

            // Move the tipChannelInstance.
            tipChannelInstance = JdbcExecutor.instantiateOutboundChannel(nextTask, context, tipChannelInstance,
                    jdbcExecutor);

            // Go to the next nextTask.
            nextTask = JdbcExecutor.findJdbcExecutionOperatorTaskInStage(nextTask, stage);
        }

        // Create the SQL query.
        return new Tuple2<>(queryBuilder.build(), tipChannelInstance);
    }

    /**
     * Selects the table source that belongs on the left-hand side of a JDBC join.
     * Stage start tasks are not ordered, but {@link JdbcJoinOperator#createSqlClause}
     * assumes its first key descriptor's table is used in the {@code FROM} clause.
     */
    private static ExecutionTask selectStartTask(final Collection<?> startTasks, final ExecutionStage stage) {
        return selectStartTask(startTasks, stage, null);
    }

    private static ExecutionTask selectStartTask(final Collection<?> startTasks,
                                                 final ExecutionStage stage,
                                                 final Configuration configuration) {
        if (startTasks.size() == 1) {
            return (ExecutionTask) startTasks.iterator().next();
        }

        for (ExecutionTask task : stage.getAllTasks()) {
            if (task.getOperator() instanceof JdbcJoinOperator) {
                final JdbcJoinOperator<?> joinOperator = (JdbcJoinOperator<?>) task.getOperator();
                final String leftTableName = joinOperator.getKeyDescriptor0().getSqlImplementation().field0;
                for (Object startTaskObject : startTasks) {
                    final ExecutionTask startTask = (ExecutionTask) startTaskObject;
                    if (startTask.getOperator() instanceof JdbcSourceOperator) {
                        final JdbcSourceOperator sourceOperator = (JdbcSourceOperator) startTask.getOperator();
                        if (sourceOperator.getSourceName().equals(leftTableName)
                                || sourceOperator.getSourceName(configuration).equals(leftTableName)) {
                            return startTask;
                        }
                    }
                }
            }
        }

        throw new WayangException("Could not determine the left table source for JDBC stage.");
    }

    private static void prepareSourceTasks(final Collection<?> startTasks,
                                           final JdbcExecutor jdbcExecutor,
                                           final Configuration configuration) {
        for (Object startTaskObject : startTasks) {
            final ExecutionTask startTask = (ExecutionTask) startTaskObject;
            if (startTask.getOperator() instanceof JdbcSourceOperator) {
                ((JdbcSourceOperator) startTask.getOperator()).prepareSource(
                        jdbcExecutor.connection,
                        jdbcExecutor.functionCompiler,
                        configuration
                );
            }
        }
    }

    /**
     * Handles execution stages that end with a {@link JdbcTableSinkOperator}.
     * Composes a SQL query from the stage's operators and executes it directly on
     * the database connection, keeping all data within the database.
     *
     * @param stage               the execution stage ending with a sink
     * @param optimizationContext provides optimization information
     * @param jdbcExecutor        the executor with the database connection
     */
    private static long executeSinkStage(final ExecutionStage stage, final OptimizationContext optimizationContext,
            final JdbcExecutor jdbcExecutor) {
        final Collection<?> startTasks = stage.getStartTasks();
        final Collection<?> termTasks = stage.getTerminalTasks();
        JdbcExecutor.prepareSourceTasks(startTasks, jdbcExecutor, optimizationContext.getConfiguration());

        final ExecutionTask startTask = JdbcExecutor.selectStartTask(
                startTasks,
                stage,
                optimizationContext.getConfiguration()
        );
        assert termTasks.size() == 1 : "Invalid JDBC stage: multiple terminal tasks are not currently supported.";
        final ExecutionTask termTask = (ExecutionTask) termTasks.toArray()[0];
        assert startTask.getOperator() instanceof JdbcSourceOperator
                : "Invalid JDBC stage: Start task has to be a JDBC source";
        assert termTask.getOperator() instanceof JdbcTableSinkOperator
                : "Invalid JDBC stage: Terminal task has to be a JdbcTableSinkOperator";

        // Extract operators from the stage
        final JdbcSourceOperator sourceOp = (JdbcSourceOperator) startTask.getOperator();
        final JdbcTableSinkOperator sinkOp = (JdbcTableSinkOperator) termTask.getOperator();
        final SqlQueryBuilder queryBuilder =
                new SqlQueryBuilder(jdbcExecutor, sourceOp, optimizationContext.getConfiguration());

        // Walk through intermediate operators in plan order, stopping at the sink
        ExecutionTask nextTask = JdbcExecutor.findJdbcExecutionOperatorTaskInStage(startTask, stage);
        while (nextTask != null && !(nextTask.getOperator() instanceof JdbcTableSinkOperator)) {
            queryBuilder.add(nextTask);
            nextTask = JdbcExecutor.findJdbcExecutionOperatorTaskInStage(nextTask, stage);
        }

        // Compose the SELECT query
        final String selectSql = queryBuilder.build();

        // Get the sink's SQL clause
        final String sinkClause = sinkOp.createSqlClause(jdbcExecutor.connection, jdbcExecutor.functionCompiler);

        // Execute on the database
        try (Statement stmt = jdbcExecutor.connection.createStatement()) {
            // Handle overwrite: drop existing table first
            if ("overwrite".equals(sinkOp.getMode())) {
                stmt.execute("DROP TABLE IF EXISTS " + sinkOp.getQuotedTableName(jdbcExecutor.connection));
            }
            // Execute the composed query: CREATE TABLE x AS SELECT ... or INSERT INTO x
            // SELECT ...
            final String fullSql = sinkClause + " " + selectSql + sinkOp.createSqlSuffix();
            final long startTime = System.currentTimeMillis();
            stmt.execute(fullSql);
            final long executionDuration = System.currentTimeMillis() - startTime;
            jdbcExecutor.logger.info("Executed SQL sink: {}", fullSql);
            System.out.println("Executed sql sink: " + fullSql);
            return executionDuration;
        } catch (final SQLException e) {
            throw new WayangException("Failed to execute SQL sink on table: " + sinkOp.getTableName(), e);
        }
    }

    /**
     * Creates lineage nodes for the JDBC operators that were executed as one SQL
     * statement. Operators without an optimization context or load estimator are
     * skipped, so JDBC platforms without cost specifications can still execute.
     */
    private Collection<ExecutionLineageNode> createExecutionLineageNodes(
            final ExecutionStage stage,
            final OptimizationContext optimizationContext) {
        final Collection<ExecutionLineageNode> executionLineageNodes = new ArrayList<>();
        for (ExecutionTask task : stage.getAllTasks()) {
            final OptimizationContext.OperatorContext operatorContext =
                    optimizationContext.getOperatorContext(task.getOperator());
            if (operatorContext == null) {
                this.logger.warn("Cannot profile {} because its optimization context is missing.", task);
                continue;
            }
            if (operatorContext.getLoadProfileEstimator() == null) {
                this.logger.warn("Cannot profile {} because its load profile estimator is missing.", task);
                continue;
            }
            executionLineageNodes.add(
                    new ExecutionLineageNode(operatorContext).addAtomicExecutionFromOperatorContext());
        }
        return executionLineageNodes;
    }

    /**
     * Retrieves the follow-up {@link ExecutionTask} of the given {@code task}
     * unless it is not comprising a {@link JdbcExecutionOperator} and/or not in the
     * given {@link ExecutionStage}.
     *
     * @param task  whose follow-up {@link ExecutionTask} is requested
     * @param stage in which the follow-up {@link ExecutionTask} should be
     * @return the said follow-up {@link ExecutionTask} or {@code null} if none
     */
    private static ExecutionTask findJdbcExecutionOperatorTaskInStage(final ExecutionTask task,
            final ExecutionStage stage) {
        if (task.getNumOuputChannels() != 1) {
            return null;
        }
        final Channel outputChannel = task.getOutputChannel(0);
        if (outputChannel == null || outputChannel.getConsumers().size() != 1) {
            return null;
        }
        final ExecutionTask consumer = outputChannel.getConsumers().iterator().next();
        return consumer.getStage() == stage && consumer.getOperator() instanceof JdbcExecutionOperator
                ? consumer
                : null;
    }

    /**
     * Instantiates the outbound {@link SqlQueryChannel} of an
     * {@link ExecutionTask}.
     *
     * @param task                whose outbound {@link SqlQueryChannel} should be
     *                            instantiated
     * @param optimizationContext provides information about the
     *                            {@link ExecutionTask}
     * @return the {@link SqlQueryChannel.Instance}
     */
    private static SqlQueryChannel.Instance instantiateOutboundChannel(final ExecutionTask task,
            final OptimizationContext optimizationContext, final JdbcExecutor jdbcExecutor) {
        assert task.getNumOuputChannels() == 1 : String.format("Illegal task: %s.", task);
        assert task.getOutputChannel(0) instanceof SqlQueryChannel : String.format("Illegal task: %s.", task);

        final SqlQueryChannel outputChannel = (SqlQueryChannel) task.getOutputChannel(0);
        final OptimizationContext.OperatorContext operatorContext = optimizationContext
                .getOperatorContext(task.getOperator());
        return outputChannel.createInstance(jdbcExecutor, operatorContext, 0);
    }

    /**
     * Instantiates the outbound {@link SqlQueryChannel} of an
     * {@link ExecutionTask}.
     *
     * @param task                       whose outbound {@link SqlQueryChannel}
     *                                   should be instantiated
     * @param optimizationContext        provides information about the
     *                                   {@link ExecutionTask}
     * @param predecessorChannelInstance preceeding {@link SqlQueryChannel.Instance}
     *                                   to keep track of lineage
     * @return the {@link SqlQueryChannel.Instance}
     */
    private static SqlQueryChannel.Instance instantiateOutboundChannel(final ExecutionTask task,
            final OptimizationContext optimizationContext, final SqlQueryChannel.Instance predecessorChannelInstance,
            final JdbcExecutor jdbcExecutor) {
        final SqlQueryChannel.Instance newInstance = JdbcExecutor.instantiateOutboundChannel(task, optimizationContext,
                jdbcExecutor);
        newInstance.getLineage().addPredecessor(predecessorChannelInstance.getLineage());
        return newInstance;
    }

    private final JdbcPlatformTemplate platform;

    private final Connection connection;

    private final Logger logger = LogManager.getLogger(this.getClass());

    private final FunctionCompiler functionCompiler = new FunctionCompiler();

    public JdbcExecutor(final JdbcPlatformTemplate platform, final Job job) {
        super(job.getCrossPlatformExecutor());
        this.platform = platform;
        this.connection = this.platform.createDatabaseDescriptor(job.getConfiguration()).createJdbcConnection();
    }

    @Override
    public void execute(final ExecutionStage stage, final OptimizationContext optimizationContext,
            final ExecutionState executionState) {
        // Check if this stage ends with a sink operator
        final Collection<?> termTasks = stage.getTerminalTasks();
        assert termTasks.size() == 1 : "Invalid JDBC stage: multiple terminal tasks are not currently supported.";
        final ExecutionTask termTask = (ExecutionTask) termTasks.toArray()[0];

        if (termTask.getOperator() instanceof JdbcTableSinkOperator) {
            final long executionDuration = JdbcExecutor.executeSinkStage(stage, optimizationContext, this);
            if (this.isProfilingEnabled()) {
                final PartialExecution partialExecution = this.createPartialExecution(
                        this.createExecutionLineageNodes(stage, optimizationContext),
                        executionDuration
                );
                if (partialExecution != null) {
                    executionState.add(partialExecution);
                }
            }
        } else {
            // If it is normal stage: compose SQL and store in channel for downstream
            // consumption
            final Tuple2<String, SqlQueryChannel.Instance> pair = JdbcExecutor.createSqlQuery(stage,
                    optimizationContext, this);
            final String query = pair.field0;
            final SqlQueryChannel.Instance queryChannel = pair.field1;
            queryChannel.setSqlQuery(query);
            executionState.register(queryChannel);
        }
    }

    private boolean isProfilingEnabled() {
        return this.getConfiguration().getBooleanProperty("wayang.core.log.enabled", false);
    }

    @Override
    public void dispose() {
        try {
            this.connection.close();
        } catch (final SQLException e) {
            this.logger.error("Could not close JDBC connection to PostgreSQL correctly.", e);
        }
    }

    @Override
    public Platform getPlatform() {
        return this.platform;
    }

    /**
     * Collects the operators of a JDBC stage in plan order and composes them into one SQL query.
     * <p>
     * A single {@code SELECT … WHERE … GROUP BY … ORDER BY} evaluates its clauses in a fixed order: filters before
     * grouping. Whenever an operator must run on the result of an earlier aggregation (a filter, a projection or
     * another aggregation), or a second projection follows a first one, the query built so far is wrapped as a
     * subquery and the operator is applied in an outer query. Sorts and joins do not start a new query level.
     */
    private static final class SqlQueryBuilder {

        private final JdbcExecutor jdbcExecutor;
        private final Configuration configuration;
        private String sourceName;
        private int numSubqueries = 0;

        private final Collection<JdbcExecutionOperator> filterTasks = new ArrayList<>(4);
        private final Collection<JdbcExecutionOperator> joinTasks = new ArrayList<>();
        private JdbcProjectionOperator projectionTask;
        private JdbcGlobalReduceOperator globalReduceTask;
        private JdbcReduceByOperator reduceByTask;
        private JdbcSortOperator sortTask;

        SqlQueryBuilder(final JdbcExecutor jdbcExecutor, final JdbcSourceOperator sourceOp,
                        final Configuration configuration) {
            this.jdbcExecutor = jdbcExecutor;
            this.configuration = configuration;
            this.sourceName = sourceOp.createSqlClause(
                    jdbcExecutor.connection, jdbcExecutor.functionCompiler, configuration);
        }

        void add(final ExecutionTask task) {
            final ExecutionOperator operator = task.getOperator();
            if (operator instanceof FilterOperator || operator instanceof SpatialFilterOperator) {
                if (this.hasAggregation()) this.wrapAsSubquery();
                this.filterTasks.add((JdbcExecutionOperator) operator);
            } else if (operator instanceof final JdbcProjectionOperator projection) {
                // A second projection could replace the first one, but wrapping keeps each step's column list as
                // written, e.g. when the second projection refers to an alias defined by the first.
                if (this.hasAggregation() || this.projectionTask != null) this.wrapAsSubquery();
                this.projectionTask = projection;
            } else if (operator instanceof final JdbcGlobalReduceOperator globalReduce) {
                if (this.hasAggregation()) this.wrapAsSubquery();
                this.globalReduceTask = globalReduce;
                // The order of the input rows does not affect an aggregation's result.
                this.sortTask = null;
            } else if (operator instanceof final JdbcReduceByOperator reduceBy) {
                if (this.hasAggregation()) this.wrapAsSubquery();
                this.reduceByTask = reduceBy;
                // The order of the input rows does not affect an aggregation's result.
                this.sortTask = null;
            } else if (operator instanceof final JdbcSortOperator sort) {
                // The last sort determines the output order.
                this.sortTask = sort;
            } else if (operator instanceof JoinOperator || operator instanceof SpatialJoinOperator) {
                if (this.hasAggregation() || this.numSubqueries > 0) {
                    // Join clauses refer to the joined tables by name, which are not visible outside a subquery.
                    throw new WayangException(String.format(
                            "A join after an aggregation is not supported in a single JDBC stage: %s", task));
                }
                this.joinTasks.add((JdbcExecutionOperator) operator);
            } else {
                throw new WayangException(String.format("Unsupported JDBC execution task %s", task));
            }
        }

        String build() {
            return this.compose(this.sortTask).toString();
        }

        private boolean hasAggregation() {
            return this.reduceByTask != null || this.globalReduceTask != null;
        }

        private StringBuilder compose(final JdbcSortOperator sort) {
            return createSqlString(this.jdbcExecutor, this.sourceName, this.filterTasks, this.projectionTask,
                    this.globalReduceTask, this.reduceByTask, sort, this.joinTasks, this.configuration);
        }

        /**
         * Turns the query built so far into a subquery that the following operators read from. A pending sort is
         * kept for the outer query, because ORDER BY inside a subquery has no guaranteed effect. Operators after
         * the subquery must refer to an aggregate by its alias.
         */
        private void wrapAsSubquery() {
            this.sourceName = "(" + this.compose(null) + ") AS wayang_sq" + (++this.numSubqueries);
            this.filterTasks.clear();
            this.joinTasks.clear();
            this.projectionTask = null;
            this.globalReduceTask = null;
            this.reduceByTask = null;
        }
    }
}
