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

package org.apache.wayang.basic.types;

import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.sql.Timestamp;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests for the {@link FieldType}.
 */
class FieldTypeTest {

    @Test
    void testPlainType() {
        FieldType type = FieldType.of(Long.class);

        assertEquals(Long.class, type.getJavaClass());
        assertTrue(type.isNullable());
        assertNull(type.getPrecision());
        assertNull(type.getTimeUnit());
        assertNull(type.getElementType());
        assertEquals("Long", type.toString());
    }

    @Test
    void testDecimal() {
        FieldType type = FieldType.decimal(10, 2);

        assertEquals(BigDecimal.class, type.getJavaClass());
        assertEquals(10, type.getPrecision());
        assertEquals(2, type.getScale());
        assertEquals("BigDecimal(10, 2)", type.toString());
        assertNotEquals(FieldType.decimal(10, 3), type);
    }

    @Test
    void testTimestamp() {
        FieldType type = FieldType.timestamp(TimeUnit.MICROSECONDS, "UTC");

        assertEquals(Timestamp.class, type.getJavaClass());
        assertEquals(TimeUnit.MICROSECONDS, type.getTimeUnit());
        assertEquals("UTC", type.getTimeZone());
        assertEquals("Timestamp(MICROSECONDS, UTC)", type.toString());
        assertNotEquals(FieldType.timestamp(TimeUnit.MICROSECONDS, null), type);
    }

    @Test
    void testList() {
        FieldType type = FieldType.list(FieldType.of(String.class));

        assertEquals(List.class, type.getJavaClass());
        assertEquals(FieldType.of(String.class), type.getElementType());
        assertEquals("List<String>", type.toString());
    }

    @Test
    void testNullable() {
        FieldType type = FieldType.of(Integer.class).withNullable(false);

        assertFalse(type.isNullable());
        assertEquals("Integer not null", type.toString());
        assertNotEquals(FieldType.of(Integer.class), type);
        assertEquals(FieldType.of(Integer.class), type.withNullable(true));
        assertEquals(FieldType.of(Integer.class).hashCode(), type.withNullable(true).hashCode());
    }

    @Test
    void testJavaClassIsRequired() {
        assertThrows(NullPointerException.class, () -> FieldType.of(null));
    }
}
