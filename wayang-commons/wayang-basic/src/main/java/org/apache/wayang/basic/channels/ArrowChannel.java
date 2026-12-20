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
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.util.AutoCloseables;
import org.apache.arrow.vector.VectorLoader;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.VectorUnloader;
import org.apache.arrow.vector.ipc.ArrowReader;
import org.apache.arrow.vector.ipc.message.ArrowRecordBatch;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.wayang.core.api.exception.WayangException;
import org.apache.wayang.core.optimizer.OptimizationContext;
import org.apache.wayang.core.plan.executionplan.Channel;
import org.apache.wayang.core.plan.wayangplan.OutputSlot;
import org.apache.wayang.core.platform.AbstractChannelInstance;
import org.apache.wayang.core.platform.ChannelDescriptor;
import org.apache.wayang.core.platform.Executor;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;

/**
 * Represents a {@link Channel} that is realized via Apache Arrow record batches.
 */
public class ArrowChannel extends Channel {

    /**
     * The batches are passed on as they are produced and can be read only once.
     */
    public static final ChannelDescriptor STREAMED_DESCRIPTOR = new ChannelDescriptor(ArrowChannel.class, false, false);

    /**
     * All batches are kept in memory and can be read several times.
     */
    public static final ChannelDescriptor REUSABLE_DESCRIPTOR = new ChannelDescriptor(ArrowChannel.class, true, true);

    /**
     * Arrow can only share buffers between allocators that have the same root, so all instances use this one.
     */
    private static final BufferAllocator ROOT_ALLOCATOR = new RootAllocator();

    public ArrowChannel(ChannelDescriptor descriptor, OutputSlot<?> outputSlot) {
        super(descriptor, outputSlot);
        assert STREAMED_DESCRIPTOR.equals(descriptor) || REUSABLE_DESCRIPTOR.equals(descriptor);
    }

    private ArrowChannel(ArrowChannel parent) {
        super(parent);
    }

    @Override
    public ArrowChannel copy() {
        return new ArrowChannel(this);
    }

    @Override
    public Instance createInstance(Executor executor,
                                   OptimizationContext.OperatorContext producerOperatorContext,
                                   int producerOutputIndex) {
        // NB: Like file channels, Arrow channels are not tied to a certain Platform and thus not to the executor.
        return new Instance(producerOperatorContext, producerOutputIndex);
    }

    /**
     * {@link org.apache.wayang.core.platform.ChannelInstance} implementation for {@link ArrowChannel}s.
     */
    public class Instance extends AbstractChannelInstance {

        private final BufferAllocator allocator =
                ROOT_ALLOCATOR.newChildAllocator(ArrowChannel.class.getSimpleName(), 0, Long.MAX_VALUE);

        /**
         * Readers to close when this instance is disposed.
         */
        private final List<ArrowReader> readers = new ArrayList<>();

        /**
         * The kept batches; only used if the channel is reusable.
         */
        private final List<ArrowRecordBatch> batches = new ArrayList<>();

        private Schema schema;

        /**
         * The reader to pass on; only used if the channel is not reusable.
         */
        private ArrowReader streamedReader;

        private boolean isAccepted = false;

        protected Instance(OptimizationContext.OperatorContext producerOperatorContext, int producerOutputIndex) {
            super(null, producerOperatorContext, producerOutputIndex);
        }

        /**
         * Provides the {@link BufferAllocator} that the producer should use to create its batches. It is closed when
         * this instance is disposed.
         */
        public BufferAllocator getAllocator() {
            return this.allocator;
        }

        /**
         * Accepts the output of the producer. This instance takes over the {@code reader} and closes it.
         * <p>If the channel is reusable, all batches are read right away and the cardinality is measured. Otherwise,
         * nothing is read here, so the producer has to set the cardinality if it knows it.</p>
         *
         * @param reader provides the batches; must have been created with {@link #getAllocator()}
         */
        public void accept(ArrowReader reader) throws IOException {
            if (this.isAccepted) throw new IllegalStateException(this + " already has data.");
            this.isAccepted = true;
            this.readers.add(reader);

            if (!this.getChannel().isReusable()) {
                this.streamedReader = reader;
                return;
            }

            final VectorSchemaRoot root = reader.getVectorSchemaRoot();
            if (!reader.getDictionaryVectors().isEmpty()) {
                throw new WayangException("Dictionary-encoded vectors are not supported in reusable Arrow channels.");
            }
            this.schema = root.getSchema();
            final VectorUnloader unloader = new VectorUnloader(root);
            long cardinality = 0;
            while (reader.loadNextBatch()) {
                // This does not copy the data but keeps the buffers alive when the reader loads its next batch.
                this.batches.add(unloader.getRecordBatch());
                cardinality += root.getRowCount();
            }
            this.setMeasuredCardinality(cardinality);
        }

        /**
         * Provides the batches to a consumer. If the channel is reusable, every call gives a new reader that starts at
         * the first batch. Otherwise, this method can be called only once.
         *
         * @return the reader, which is closed at the latest when this instance is disposed
         */
        public ArrowReader provideReader() {
            if (!this.isAccepted) throw new IllegalStateException(this + " does not have data.");

            if (this.getChannel().isReusable()) {
                final ArrowReader reader = new BatchReader(this.allocator, this.schema, this.batches);
                this.readers.add(reader);
                return reader;
            }

            if (this.streamedReader == null) throw new IllegalStateException(this + " can be read only once.");
            final ArrowReader reader = this.streamedReader;
            this.streamedReader = null;
            return reader;
        }

        @Override
        public ArrowChannel getChannel() {
            return ArrowChannel.this;
        }

        @Override
        protected void doDispose() throws Exception {
            // The allocator must be closed last: it fails if any buffer is still in use.
            final List<AutoCloseable> resources = new ArrayList<>(this.readers);
            resources.addAll(this.batches);
            resources.add(this.allocator);
            this.readers.clear();
            this.batches.clear();
            this.streamedReader = null;
            AutoCloseables.close(resources);
        }
    }

    /**
     * Reads {@link ArrowRecordBatch}es that are already in memory, without copying or closing them.
     */
    private static class BatchReader extends ArrowReader {

        private final Schema schema;

        private final Iterator<ArrowRecordBatch> batches;

        private long bytesRead = 0;

        private BatchReader(BufferAllocator allocator, Schema schema, List<ArrowRecordBatch> batches) {
            super(allocator);
            this.schema = schema;
            this.batches = batches.iterator();
        }

        @Override
        public boolean loadNextBatch() throws IOException {
            this.prepareLoadNextBatch();
            if (!this.batches.hasNext()) return false;
            final ArrowRecordBatch batch = this.batches.next();
            new VectorLoader(this.getVectorSchemaRoot()).load(batch);
            this.bytesRead += batch.computeBodyLength();
            return true;
        }

        @Override
        public long bytesRead() {
            return this.bytesRead;
        }

        @Override
        protected void closeReadSource() {
            // The batches belong to the channel instance.
        }

        @Override
        protected Schema readSchema() {
            return this.schema;
        }
    }
}
