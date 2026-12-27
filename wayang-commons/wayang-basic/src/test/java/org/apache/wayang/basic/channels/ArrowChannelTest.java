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

package org.apache.wayang.basic.channels;

import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.dictionary.Dictionary;
import org.apache.arrow.vector.dictionary.DictionaryEncoder;
import org.apache.arrow.vector.dictionary.DictionaryProvider;
import org.apache.arrow.vector.ipc.ArrowReader;
import org.apache.arrow.vector.ipc.ArrowStreamReader;
import org.apache.arrow.vector.ipc.ArrowStreamWriter;
import org.apache.arrow.vector.types.pojo.DictionaryEncoding;
import org.apache.wayang.core.api.Configuration;
import org.apache.wayang.core.api.exception.WayangException;
import org.apache.wayang.core.platform.ChannelDescriptor;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests for {@link ArrowChannel}.
 */
class ArrowChannelTest {

    private static final List<String> ROWS = List.of("1:a", "2:null", "3:c");

    @Test
    void descriptorsDiffer() {
        assertFalse(ArrowChannel.STREAMED_DESCRIPTOR.isReusable());
        assertTrue(ArrowChannel.REUSABLE_DESCRIPTOR.isReusable());
        assertNotEquals(ArrowChannel.STREAMED_DESCRIPTOR, ArrowChannel.REUSABLE_DESCRIPTOR);
    }

    @Test
    void streamedChannelCanBeReadOnce() throws IOException {
        ArrowChannel.Instance instance = createInstance(ArrowChannel.STREAMED_DESCRIPTOR);
        ArrowReader reader = createReader(instance.getAllocator());
        instance.accept(reader);

        // Nothing must be read before the consumer asks for it.
        assertEquals(0, reader.bytesRead());
        assertFalse(instance.getMeasuredCardinality().isPresent());
        assertEquals(ROWS, readRows(instance.provideReader()));
        assertThrows(IllegalStateException.class, instance::provideReader);

        assertDisposeFreesMemory(instance);
    }

    @Test
    void reusableChannelCanBeReadSeveralTimes() throws IOException {
        ArrowChannel.Instance instance = createInstance(ArrowChannel.REUSABLE_DESCRIPTOR);
        instance.accept(createReader(instance.getAllocator()));

        assertEquals(ROWS.size(), instance.getMeasuredCardinality().getAsLong());

        // A reader that stops early must not disturb the others, and closing one must not free the batches.
        ArrowReader unfinished = instance.provideReader();
        assertTrue(unfinished.loadNextBatch());
        try (ArrowReader closed = instance.provideReader()) {
            assertEquals(ROWS, readRows(closed));
        }
        assertEquals(ROWS, readRows(instance.provideReader()));
        assertEquals(1, ((BigIntVector) unfinished.getVectorSchemaRoot().getVector("id")).get(0));

        assertDisposeFreesMemory(instance);
    }

    @Test
    void unreadChannelFreesMemory() throws IOException {
        for (ChannelDescriptor descriptor : List.of(ArrowChannel.STREAMED_DESCRIPTOR, ArrowChannel.REUSABLE_DESCRIPTOR)) {
            ArrowChannel.Instance instance = createInstance(descriptor);
            instance.accept(createReader(instance.getAllocator()));
            assertDisposeFreesMemory(instance);
        }
    }

    @Test
    void acceptsDataOnlyOnce() throws IOException {
        ArrowChannel.Instance instance = createInstance(ArrowChannel.STREAMED_DESCRIPTOR);
        assertThrows(IllegalStateException.class, instance::provideReader);
        instance.accept(createReader(instance.getAllocator()));
        try (ArrowReader second = createReader(instance.getAllocator())) {
            assertThrows(IllegalStateException.class, () -> instance.accept(second));
        }
        assertDisposeFreesMemory(instance);
    }

    @Test
    void reusableChannelRejectsDictionaries() throws IOException {
        ArrowChannel.Instance instance = createInstance(ArrowChannel.REUSABLE_DESCRIPTOR);
        ArrowReader reader = createDictionaryReader(instance.getAllocator());
        assertThrows(WayangException.class, () -> instance.accept(reader));
        assertDisposeFreesMemory(instance);
    }

    private static ArrowChannel.Instance createInstance(ChannelDescriptor descriptor) {
        ArrowChannel channel = (ArrowChannel) descriptor.createChannel(null, new Configuration());
        return channel.createInstance(null, null, -1);
    }

    private static void assertDisposeFreesMemory(ArrowChannel.Instance instance) {
        // Closing the allocator fails if there is a leak.
        instance.dispose();
        assertEquals(0, instance.getAllocator().getAllocatedMemory());
    }

    /**
     * Creates a reader with {@link #ROWS} in two batches.
     */
    private static ArrowReader createReader(BufferAllocator allocator) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        try (BigIntVector ids = new BigIntVector("id", allocator);
             VarCharVector names = new VarCharVector("name", allocator);
             VectorSchemaRoot root = VectorSchemaRoot.of(ids, names);
             ArrowStreamWriter writer = new ArrowStreamWriter(root, null, out)) {
            ids.setSafe(0, 1);
            ids.setSafe(1, 2);
            names.setSafe(0, "a".getBytes(StandardCharsets.UTF_8));
            names.setNull(1);
            root.setRowCount(2);
            writer.writeBatch();

            root.clear();
            ids.setSafe(0, 3);
            names.setSafe(0, "c".getBytes(StandardCharsets.UTF_8));
            root.setRowCount(1);
            writer.writeBatch();
        }
        return new ArrowStreamReader(new ByteArrayInputStream(out.toByteArray()), allocator);
    }

    private static ArrowReader createDictionaryReader(BufferAllocator allocator) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        try (VarCharVector values = new VarCharVector("name", allocator);
             VarCharVector names = new VarCharVector("name", allocator)) {
            values.setSafe(0, "a".getBytes(StandardCharsets.UTF_8));
            values.setValueCount(1);
            names.setSafe(0, "a".getBytes(StandardCharsets.UTF_8));
            names.setValueCount(1);
            Dictionary dictionary = new Dictionary(values, new DictionaryEncoding(1, false, null));
            try (FieldVector encoded = (FieldVector) DictionaryEncoder.encode(names, dictionary);
                 VectorSchemaRoot root = VectorSchemaRoot.of(encoded);
                 ArrowStreamWriter writer = new ArrowStreamWriter(
                         root, new DictionaryProvider.MapDictionaryProvider(dictionary), out)) {
                writer.writeBatch();
            }
        }
        return new ArrowStreamReader(new ByteArrayInputStream(out.toByteArray()), allocator);
    }

    private static List<String> readRows(ArrowReader reader) throws IOException {
        List<String> rows = new ArrayList<>();
        while (reader.loadNextBatch()) {
            VectorSchemaRoot root = reader.getVectorSchemaRoot();
            for (int i = 0; i < root.getRowCount(); i++) {
                rows.add(root.getVector("id").getObject(i) + ":" + root.getVector("name").getObject(i));
            }
        }
        return rows;
    }
}
