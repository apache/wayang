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

import org.apache.wayang.basic.data.Record;
import org.apache.wayang.core.types.BasicDataUnitType;

import java.util.Arrays;
import java.util.Objects;

/**
 * This is a specific {@link BasicDataUnitType} for {@link Record}s. In particular, it adds schema information.
 */
public class RecordType extends BasicDataUnitType<Record> {

    /**
     * Names of fields in the described {@link Record}s in order of appearance.
     */
    private String[] fieldNames;

    /**
     * Types of the fields in the described {@link Record}s, in the same order as {@link #fieldNames},
     * or {@code null} if the types are not known.
     */
    private Class<?>[] fieldTypes;

    /**
     * Creates a new instance without field types.
     *
     * @param fieldNames names of fields in the described {@link Record}s in order of appearance
     */
    public RecordType(String... fieldNames) {
        this(fieldNames, null);
    }

    /**
     * Creates a new instance.
     *
     * @param fieldNames names of fields in the described {@link Record}s in order of appearance
     * @param fieldTypes types of the fields in the same order as {@code fieldNames}, or {@code null} if unknown
     */
    public RecordType(String[] fieldNames, Class<?>[] fieldTypes) {
        super(Record.class);
        if (fieldTypes != null && fieldNames.length != fieldTypes.length) {
            throw new IllegalArgumentException(String.format(
                    "Got %d field names but %d field types.", fieldNames.length, fieldTypes.length));
        }
        this.fieldNames = fieldNames;
        this.fieldTypes = fieldTypes;
    }

    public String[] getFieldNames() {
        return this.fieldNames;
    }

    /**
     * @return the types of the fields in the same order as {@link #getFieldNames()}, or {@code null} if unknown
     */
    public Class<?>[] getFieldTypes() {
        return this.fieldTypes;
    }

    /**
     * @return whether the field types are known
     */
    public boolean hasFieldTypes() {
        return this.fieldTypes != null;
    }

    /**
     * Returns the type of a field.
     *
     * @param fieldName the name of the field
     * @return the type of the field, or {@code null} if the field types are not known
     */
    public Class<?> getFieldType(String fieldName) {
        int index = this.getIndex(fieldName);
        return this.fieldTypes == null ? null : this.fieldTypes[index];
    }

    @Override
    public boolean isSupertypeOf(BasicDataUnitType<?> that) {
        // A RecordType cannot have subtypes.
        return this.equals(that);
    }

    /**
     * Two instances are equal if they have the same field names. The field types are not compared, so that
     * a {@link RecordType} with field types still matches one without them.
     */
    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        if (!super.equals(o)) return false;
        RecordType that = (RecordType) o;
        return Arrays.equals(fieldNames, that.fieldNames);
    }

    @Override
    public int hashCode() {
        return Objects.hash(super.hashCode(), Arrays.hashCode(fieldNames));
    }

    @Override
    public String toString() {
        if (this.fieldTypes == null) {
            return "RecordType" + Arrays.toString(fieldNames);
        }
        StringBuilder sb = new StringBuilder("RecordType[");
        for (int i = 0; i < this.fieldNames.length; i++) {
            if (i > 0) sb.append(", ");
            Class<?> type = this.fieldTypes[i];
            sb.append(this.fieldNames[i]).append(": ").append(type == null ? "?" : type.getSimpleName());
        }
        return sb.append(']').toString();
    }

    /**
     * Returns the index of a field according to this instance.
     *
     * @param fieldName the name of the field
     * @return the index of the field
     */
    public int getIndex(String fieldName) {
        for (int i = 0; i < this.fieldNames.length; i++) {
            String name = this.fieldNames[i];
            if (name.equals(fieldName)) {
                return i;
            }
        }
        throw new IllegalArgumentException(String.format("No such field \"%s\" in %s.", fieldName, this));
    }
}
