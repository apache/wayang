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

package org.apache.wayang.api;

import org.apache.wayang.core.api.WayangContext;
import org.apache.wayang.core.function.TransformationDescriptor;
import org.apache.wayang.core.types.DataSetType;
import org.apache.wayang.java.Java;
import org.apache.wayang.java.operators.JavaMapOperator;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collection;
import java.util.List;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class JavaPlanBuilderTest {

    @Test
    void testReadTextFile(@TempDir Path tempDir) throws IOException {
        Path input = tempDir.resolve("input.txt");
        Files.write(input, List.of("beta", "alpha", "alpha"));
        WayangContext context = new WayangContext().with(Java.basicPlugin());

        Collection<String> actual = new JavaPlanBuilder(context)
                .readTextFile(input.toUri().toString())
                .collect();

        assertEquals(List.of("alpha", "alpha", "beta"),
                actual.stream().sorted().collect(Collectors.toList()));
    }

    @Test
    void testCustomOperator() {
        JavaPlanBuilder builder = new JavaPlanBuilder(new WayangContext().with(Java.basicPlugin()));
        JavaMapOperator<Integer, Integer> operator = new JavaMapOperator<>(
                DataSetType.createDefault(Integer.class),
                DataSetType.createDefault(Integer.class),
                new TransformationDescriptor<>(i -> i + 1, Integer.class, Integer.class));
        DataQuantaBuilder<?, ?>[] inputs = {builder.loadCollection(List.of(1, 2, 3))};

        var outputs = builder.customOperator(operator, inputs);

        assertEquals(1, outputs.size());
        Collection<?> actual = outputs.apply(0).collect();
        assertEquals(List.of(2, 3, 4), actual.stream().sorted().collect(Collectors.toList()));
    }

    @Test
    void testCustomOperatorRejectsWrongInputCount() {
        JavaPlanBuilder builder = new JavaPlanBuilder(new WayangContext());
        JavaMapOperator<Integer, Integer> operator = new JavaMapOperator<>(
                DataSetType.createDefault(Integer.class),
                DataSetType.createDefault(Integer.class),
                new TransformationDescriptor<>(i -> i + 1, Integer.class, Integer.class));

        assertThrows(IllegalArgumentException.class,
                () -> builder.customOperator(operator, new DataQuantaBuilder<?, ?>[0]));
    }
}
