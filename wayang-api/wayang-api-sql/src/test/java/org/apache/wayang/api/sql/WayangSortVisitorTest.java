/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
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

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.calcite.jdbc.JavaTypeFactoryImpl;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.tools.RuleSet;
import org.apache.calcite.tools.RuleSets;
import org.apache.wayang.api.sql.calcite.convention.WayangConvention;
import org.apache.wayang.api.sql.calcite.converter.functions.SortFilter;
import org.apache.wayang.api.sql.calcite.optimizer.Optimizer;
import org.apache.wayang.api.sql.calcite.rules.WayangRules;
import org.apache.wayang.api.sql.calcite.schema.SchemaUtils;
import org.apache.wayang.api.sql.calcite.utils.ModelParser;
import org.apache.wayang.api.sql.context.SqlContext;
import org.apache.wayang.basic.data.Record;
import org.apache.wayang.core.api.Configuration;
import org.apache.wayang.core.plan.wayangplan.WayangPlan;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Properties;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;

class WayangSortVisitorTest {

    @Test
    void sortFilterHandlesLimitAndOffsetCombinations() {
        assertEquals(List.of(0, 1), filterRange(2, 0, 10));
        assertEquals(List.of(2, 3, 4), filterRange(3, 2, 10));
        assertEquals(List.of(5, 6), filterRange(2, 5, 10));
        assertEquals(List.of(3, 4, 5, 6, 7, 8, 9), filterRange(Integer.MAX_VALUE, 3, 10));
        assertEquals(List.of(), filterRange(0, 2, 10));
    }

    @Test
    void sqlOrderByWithOffsetAndLimitExecutesOnJava(@TempDir Path tempDir) throws Exception {
        Path csv = tempDir.resolve("items.csv");
        Files.writeString(csv, "ID:int\n10\n5\n1\n4\n2\n3\n", StandardCharsets.UTF_8);

        List<Record> rows = executeSql(tempDir, "SELECT ID FROM fs.items ORDER BY ID ASC LIMIT 2 OFFSET 2");
        assertEquals(List.of(new Record(3), new Record(4)), rows);
    }

    @Test
    void sqlOrderByWithOffsetGreaterThanLimitExecutesOnJava(@TempDir Path tempDir) throws Exception {
        Path csv = tempDir.resolve("items.csv");
        Files.writeString(csv, "ID:int\n10\n5\n1\n4\n2\n3\n6\n7\n", StandardCharsets.UTF_8);

        List<Record> rows = executeSql(tempDir, "SELECT ID FROM fs.items ORDER BY ID ASC LIMIT 2 OFFSET 4");
        assertEquals(List.of(new Record(5), new Record(6)), rows);
    }

    @Test
    void sqlOrderByWithOffsetOnlyExecutesOnJava(@TempDir Path tempDir) throws Exception {
        Path csv = tempDir.resolve("items.csv");
        Files.writeString(csv, "ID:int\n10\n5\n1\n4\n2\n3\n", StandardCharsets.UTF_8);

        List<Record> rows = executeSql(tempDir, "SELECT ID FROM fs.items ORDER BY ID ASC OFFSET 3");
        assertEquals(List.of(new Record(4), new Record(5), new Record(10)), rows);
    }

    private static List<Integer> filterRange(final int fetch, final int offset, final int count) {
        final SortFilter filter = new SortFilter(fetch, offset);
        return IntStream.range(0, count)
                .filter(i -> filter.test(new Record(i)))
                .boxed()
                .collect(Collectors.toList());
    }

    private static List<Record> executeSql(final Path directory, final String sql) throws Exception {
        final ObjectMapper mapper = new ObjectMapper();
        final ObjectNode root = mapper.createObjectNode();
        final ObjectNode calcite = root.putObject("calcite");
        calcite.put("version", "1.0");
        calcite.put("defaultSchema", "wayang");
        final ArrayNode schemas = calcite.putArray("schemas");
        final ObjectNode fsSchema = schemas.addObject();
        fsSchema.put("name", "fs");
        fsSchema.put("type", "custom");
        fsSchema.put("factory", "org.apache.calcite.adapter.file.FileSchemaFactory");
        String fsDir = directory.toAbsolutePath().toString().replace('\\', '/');
        if (fsDir.startsWith("/")) {
            // WayangTableScanVisitor prepends "file:/", so POSIX paths need a leading "//" for "file:///...".
            fsDir = "/" + fsDir;
        }
        fsSchema.putObject("operand").put("directory", fsDir);

        final Configuration configuration = new ModelParser(new Configuration(), root).setProperties();
        configuration.setProperty("wayang.fs.table.url", directory.resolve("items.csv").toUri().toString());
        configuration.setProperty("wayang.ml.executions.file", directory.resolve("mle.txt").toString());
        configuration.setProperty("wayang.ml.optimizations.file", directory.resolve("mlo.txt").toString());
        configuration.setProperty("wayang.ml.experience.enabled", "false");

        final SqlContext sqlContext = new SqlContext(configuration);
        final Properties configProperties = Optimizer.ConfigProperties.getDefaults();
        final RelDataTypeFactory relDataTypeFactory = new JavaTypeFactoryImpl();
        final Optimizer optimizer = Optimizer.create(
                SchemaUtils.getSchema(sqlContext.getConfiguration()),
                configProperties,
                relDataTypeFactory);

        final SqlNode sqlNode = optimizer.parseSql(sql);
        final SqlNode validatedSqlNode = optimizer.validate(sqlNode);
        final RelNode relNode = optimizer.convert(validatedSqlNode);
        final RuleSet rules = RuleSets.ofList(
                WayangRules.WAYANG_TABLESCAN_RULE,
                WayangRules.WAYANG_TABLESCAN_ENUMERABLE_RULE,
                WayangRules.WAYANG_PROJECT_RULE,
                WayangRules.WAYANG_FILTER_RULE,
                WayangRules.WAYANG_SORT_RULE);
        final RelNode wayangRel = optimizer.optimize(
                relNode,
                relNode.getTraitSet().plus(WayangConvention.INSTANCE),
                rules);

        final Collection<Record> collector = new ArrayList<>();
        final WayangPlan wayangPlan = Optimizer.convertWithConfig(wayangRel, sqlContext.getConfiguration(), collector);
        sqlContext.execute(wayangPlan);
        return new ArrayList<>(collector);
    }
}
