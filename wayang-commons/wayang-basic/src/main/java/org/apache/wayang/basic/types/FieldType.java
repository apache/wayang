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

import java.io.Serializable;
import java.math.BigDecimal;
import java.sql.Timestamp;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

/**
 * Describes the type of a field in a {@link RecordType}. Besides the Java class of the values, it can hold
 * details that the class alone does not capture, such as the precision and scale of a decimal or the unit
 * and time zone of a timestamp. Details that do not apply are {@code null}.
 */
public class FieldType implements Serializable {

    /**
     * Java class of the field values.
     */
    private final Class<?> javaClass;

    /**
     * Whether the field may contain {@code null}.
     */
    private final boolean nullable;

    /**
     * Total number of digits of a decimal, or {@code null}.
     */
    private final Integer precision;

    /**
     * Number of digits after the decimal point of a decimal, or {@code null}.
     */
    private final Integer scale;

    /**
     * Unit of a time, timestamp or duration, or {@code null}.
     */
    private final TimeUnit timeUnit;

    /**
     * Time zone of a timestamp (e.g. {@code "UTC"}), or {@code null} if it has none.
     */
    private final String timeZone;

    /**
     * Type of the elements of a list, or {@code null}.
     */
    private final FieldType elementType;

    public FieldType(Class<?> javaClass, boolean nullable, Integer precision, Integer scale,
                     TimeUnit timeUnit, String timeZone, FieldType elementType) {
        this.javaClass = Objects.requireNonNull(javaClass, "javaClass must not be null");
        this.nullable = nullable;
        this.precision = precision;
        this.scale = scale;
        this.timeUnit = timeUnit;
        this.timeZone = timeZone;
        this.elementType = elementType;
    }

    /**
     * @return a nullable type with only a Java class
     */
    public static FieldType of(Class<?> javaClass) {
        return new FieldType(javaClass, true, null, null, null, null, null);
    }

    /**
     * @return a nullable {@link BigDecimal} type with the given precision and scale
     */
    public static FieldType decimal(int precision, int scale) {
        return new FieldType(BigDecimal.class, true, precision, scale, null, null, null);
    }

    /**
     * @param timeZone the time zone, or {@code null} for a timestamp without time zone
     * @return a nullable {@link Timestamp} type with the given unit and time zone
     */
    public static FieldType timestamp(TimeUnit timeUnit, String timeZone) {
        return new FieldType(Timestamp.class, true, null, null, timeUnit, timeZone, null);
    }

    /**
     * @return a nullable {@link List} type with the given element type
     */
    public static FieldType list(FieldType elementType) {
        return new FieldType(List.class, true, null, null, null, null, elementType);
    }

    /**
     * @return a copy of this instance with the given nullability
     */
    public FieldType withNullable(boolean nullable) {
        return new FieldType(this.javaClass, nullable, this.precision, this.scale,
                this.timeUnit, this.timeZone, this.elementType);
    }

    public Class<?> getJavaClass() {
        return this.javaClass;
    }

    public boolean isNullable() {
        return this.nullable;
    }

    public Integer getPrecision() {
        return this.precision;
    }

    public Integer getScale() {
        return this.scale;
    }

    public TimeUnit getTimeUnit() {
        return this.timeUnit;
    }

    public String getTimeZone() {
        return this.timeZone;
    }

    public FieldType getElementType() {
        return this.elementType;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        FieldType that = (FieldType) o;
        return this.nullable == that.nullable
                && this.javaClass.equals(that.javaClass)
                && Objects.equals(this.precision, that.precision)
                && Objects.equals(this.scale, that.scale)
                && this.timeUnit == that.timeUnit
                && Objects.equals(this.timeZone, that.timeZone)
                && Objects.equals(this.elementType, that.elementType);
    }

    @Override
    public int hashCode() {
        return Objects.hash(this.javaClass, this.nullable, this.precision, this.scale,
                this.timeUnit, this.timeZone, this.elementType);
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder(this.javaClass.getSimpleName());
        if (this.elementType != null) {
            sb.append('<').append(this.elementType).append('>');
        }
        if (this.precision != null || this.timeUnit != null) {
            sb.append('(');
            if (this.precision != null) {
                sb.append(this.precision).append(", ").append(this.scale);
            } else {
                sb.append(this.timeUnit);
                if (this.timeZone != null) sb.append(", ").append(this.timeZone);
            }
            sb.append(')');
        }
        if (!this.nullable) {
            sb.append(" not null");
        }
        return sb.toString();
    }
}
