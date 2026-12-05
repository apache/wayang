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

package org.apache.wayang.java.operators;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.types.Types;
import org.apache.wayang.basic.data.Record;
import org.apache.wayang.basic.operators.ApacheIcebergSink;
import org.apache.wayang.core.api.exception.WayangException;
import org.apache.wayang.core.platform.ChannelInstance;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Test suite for {@link JavaApacheIcebergSink}.
 */
class JavaApacheIcebergSinkTest extends JavaExecutionOperatorTestBase {

    private static final Schema TEST_SCHEMA = new Schema(
            Types.NestedField.required(1, "id", Types.IntegerType.get()),
            Types.NestedField.optional(2, "name", Types.StringType.get())
    );

    @TempDir
    Path warehouseDir;

    /**
     * Regression test for issue 916: writing records to a new Iceberg table must close
     * the writer and commit the resulting data file via {@link Table#newAppend()} so that
     * a snapshot is created and the written rows are immediately visible to readers.
     */
    @Test
    void testWriteCreatesTableAndCommitsRows() throws IOException {
        TableIdentifier tableId = TableIdentifier.of("db", "users");
        List<Record> records = Arrays.asList(
                new Record(1, "alice"),
                new Record(2, "bob")
        );

        try (HadoopCatalog catalog = new HadoopCatalog(new Configuration(), warehouseDir.toUri().toString())) {
            JavaApacheIcebergSink sink = new JavaApacheIcebergSink(
                    new ApacheIcebergSink(catalog, TEST_SCHEMA, tableId, FileFormat.PARQUET)
            );

            ChannelInstance[] inputs = new ChannelInstance[]{
                    createCollectionChannelInstance(records)
            };
            evaluate(sink, inputs, new ChannelInstance[0]);

            Table table = catalog.loadTable(tableId);
            assertSingleAddedDataFileFormat(table, FileFormat.PARQUET);

            List<Record> readBack = readTableRecords(table);
            assertEquals(records, readBack);
        }
    }

    /**
     * Regression test for issue 916 and {@link JavaApacheIcebergSink} append semantics:
     * writing a second batch (including via a {@code StreamChannel}) to an existing table
     * must commit a follow-up snapshot and preserve both prior and newly appended rows.
     */
    @Test
    void testAppendToExistingTableCommitsAdditionalRows() throws IOException {
        TableIdentifier tableId = TableIdentifier.of("db", "append_users");
        List<Record> firstBatch = Arrays.asList(
                new Record(1, "alice"),
                new Record(2, "bob")
        );
        List<Record> secondBatch = Arrays.asList(
                new Record(3, "charlie"),
                new Record(4, "dana")
        );

        try (HadoopCatalog catalog = new HadoopCatalog(new Configuration(), warehouseDir.toUri().toString())) {
            JavaApacheIcebergSink firstSink = new JavaApacheIcebergSink(
                    catalog, TEST_SCHEMA, tableId, FileFormat.PARQUET
            );
            evaluate(
                    firstSink,
                    new ChannelInstance[]{createCollectionChannelInstance(firstBatch)},
                    new ChannelInstance[0]
            );

            Table tableAfterFirst = catalog.loadTable(tableId);
            assertNotNull(tableAfterFirst.currentSnapshot());
            long firstSnapshotId = tableAfterFirst.currentSnapshot().snapshotId();

            JavaApacheIcebergSink secondSink = new JavaApacheIcebergSink(
                    catalog, TEST_SCHEMA, tableId, FileFormat.PARQUET
            );
            evaluate(
                    secondSink,
                    new ChannelInstance[]{createStreamChannelInstance(secondBatch.stream())},
                    new ChannelInstance[0]
            );

            Table tableAfterSecond = catalog.loadTable(tableId);
            assertNotNull(tableAfterSecond.currentSnapshot());
            assertNotEquals(firstSnapshotId, tableAfterSecond.currentSnapshot().snapshotId());
            assertEquals(firstSnapshotId, tableAfterSecond.currentSnapshot().parentId());

            List<Record> readBack = readTableRecords(tableAfterSecond);
            readBack.sort(Comparator.comparingInt(r -> (Integer) r.getField(0)));
            List<Record> expected = Arrays.asList(
                    new Record(1, "alice"),
                    new Record(2, "bob"),
                    new Record(3, "charlie"),
                    new Record(4, "dana")
            );
            assertEquals(expected, readBack);
        }
    }

    /**
     * Regression test for issue 916 with {@link FileFormat#AVRO}: committing the closed
     * writer's {@code DataFile} must make rows readable regardless of the Iceberg file format.
     */
    @Test
    void testWriteAvroFormatCommitsRows() throws IOException {
        TableIdentifier tableId = TableIdentifier.of("db", "avro_users");
        List<Record> records = Arrays.asList(
                new Record(10, "eve"),
                new Record(20, "frank")
        );

        try (HadoopCatalog catalog = new HadoopCatalog(new Configuration(), warehouseDir.toUri().toString())) {
            JavaApacheIcebergSink sink = new JavaApacheIcebergSink(
                    catalog, TEST_SCHEMA, tableId, FileFormat.AVRO
            );

            evaluate(
                    sink,
                    new ChannelInstance[]{createCollectionChannelInstance(records)},
                    new ChannelInstance[0]
            );

            Table table = catalog.loadTable(tableId);
            assertSingleAddedDataFileFormat(table, FileFormat.AVRO);
            assertEquals(records, readTableRecords(table));
        }
    }

    /**
     * Empty-input boundary test for issue 916: writing zero records must still ensure the
     * target table exists, but must not create empty data files or commit an empty snapshot
     * on either a newly created table or an existing table with committed data.
     */
    @Test
    void testWriteEmptyInputDoesNotCommitEmptySnapshot() throws IOException {
        TableIdentifier tableId = TableIdentifier.of("db", "empty_users");

        try (HadoopCatalog catalog = new HadoopCatalog(new Configuration(), warehouseDir.toUri().toString())) {
            JavaApacheIcebergSink emptySink = new JavaApacheIcebergSink(
                    catalog, TEST_SCHEMA, tableId, FileFormat.PARQUET
            );
            evaluate(
                    emptySink,
                    new ChannelInstance[]{createCollectionChannelInstance(Collections.emptyList())},
                    new ChannelInstance[0]
            );

            assertTrue(catalog.tableExists(tableId));
            Table emptyTable = catalog.loadTable(tableId);
            assertNull(emptyTable.currentSnapshot());
            assertTrue(readTableRecords(emptyTable).isEmpty());

            Path dataDir = warehouseDir.resolve("db").resolve("empty_users").resolve("data");
            if (Files.exists(dataDir)) {
                try (Stream<Path> files = Files.list(dataDir)) {
                    assertEquals(0L, files.count());
                }
            }

            // Writing an empty batch to a populated table must keep the existing snapshot unchanged.
            List<Record> records = Collections.singletonList(new Record(1, "alice"));
            JavaApacheIcebergSink populateSink = new JavaApacheIcebergSink(
                    catalog, TEST_SCHEMA, tableId, FileFormat.PARQUET
            );
            evaluate(
                    populateSink,
                    new ChannelInstance[]{createCollectionChannelInstance(records)},
                    new ChannelInstance[0]
            );
            long snapshotId = catalog.loadTable(tableId).currentSnapshot().snapshotId();

            JavaApacheIcebergSink emptyAppendSink = new JavaApacheIcebergSink(
                    catalog, TEST_SCHEMA, tableId, FileFormat.PARQUET
            );
            evaluate(
                    emptyAppendSink,
                    new ChannelInstance[]{createCollectionChannelInstance(Collections.emptyList())},
                    new ChannelInstance[0]
            );

            Table tableAfterEmptyAppend = catalog.loadTable(tableId);
            assertEquals(snapshotId, tableAfterEmptyAppend.currentSnapshot().snapshotId());
            assertEquals(records, readTableRecords(tableAfterEmptyAppend));
        }
    }

    /**
     * Error-path test for issue 916: if writing fails mid-stream on a non-Record element,
     * the sink must throw {@link WayangException} and must not commit a partial snapshot.
     */
    @Test
    void testWriteFailureDoesNotCommitPartialSnapshot() throws IOException {
        TableIdentifier tableId = TableIdentifier.of("db", "failed_users");
        List<Object> invalidInput = Arrays.asList(new Record(1, "alice"), "not-a-record");

        try (HadoopCatalog catalog = new HadoopCatalog(new Configuration(), warehouseDir.toUri().toString())) {
            JavaApacheIcebergSink sink = new JavaApacheIcebergSink(
                    new ApacheIcebergSink(catalog, TEST_SCHEMA, tableId, FileFormat.PARQUET)
            );

            assertThrows(WayangException.class, () -> evaluate(
                    sink,
                    new ChannelInstance[]{createCollectionChannelInstance(invalidInput)},
                    new ChannelInstance[0]
            ));

            Table table = catalog.loadTable(tableId);
            assertNull(table.currentSnapshot());
            assertTrue(readTableRecords(table).isEmpty());
        }
    }

    private void assertSingleAddedDataFileFormat(Table table, FileFormat expectedFormat) {
        assertNotNull(table.currentSnapshot());
        List<DataFile> addedFiles = new ArrayList<>();
        table.currentSnapshot().addedDataFiles(table.io()).forEach(addedFiles::add);
        assertEquals(1, addedFiles.size());
        assertEquals(expectedFormat, addedFiles.get(0).format());
    }

    private List<Record> readTableRecords(Table table) throws IOException {
        List<Record> result = new ArrayList<>();
        try (CloseableIterable<org.apache.iceberg.data.Record> iterable = IcebergGenerics.read(table).build()) {
            for (org.apache.iceberg.data.Record icebergRecord : iterable) {
                Object[] fields = new Object[icebergRecord.size()];
                for (int i = 0; i < fields.length; i++) {
                    fields[i] = icebergRecord.get(i);
                }
                result.add(new Record(fields));
            }
        }
        return result;
    }
}
