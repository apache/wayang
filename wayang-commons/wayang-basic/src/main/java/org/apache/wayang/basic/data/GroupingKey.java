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

package org.apache.wayang.basic.data;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/**
 * Key under which a CUBE groups its elements: a grouping set, i.e., the positions of the dimensions that are grouped
 * on, together with one value per dimension. Dimensions that are not in the grouping set are rolled up and hold
 * {@code null}.
 * <p>
 * Because the grouping set takes part in {@link #equals(Object)}, a dimension that is genuinely {@code null} in the
 * data is never confused with a rolled-up dimension.
 */
public final class GroupingKey implements Serializable {

    private final Set<Integer> groupingSet;

    private final List<Object> values;

    /**
     * Creates a new instance.
     *
     * @param groupingSet positions (within {@code values}) of the dimensions that are grouped on
     * @param values      one value per dimension; rolled-up dimensions must be {@code null}
     * @throws IllegalArgumentException if a grouping-set position is out of range or a rolled-up dimension is
     *                                  not {@code null}
     */
    public GroupingKey(final Set<Integer> groupingSet, final List<?> values) {
        this.groupingSet = Set.copyOf(Objects.requireNonNull(groupingSet, "groupingSet"));
        this.values = Collections.unmodifiableList(new ArrayList<>(Objects.requireNonNull(values, "values")));

        for (final int position : this.groupingSet) {
            if (position < 0 || position >= this.values.size()) {
                throw new IllegalArgumentException(String.format(
                        "Grouping-set position %d is out of range for %d dimensions.", position, this.values.size()));
            }
        }
        for (int position = 0; position < this.values.size(); position++) {
            if (this.isRolledUp(position) && this.values.get(position) != null) {
                throw new IllegalArgumentException(String.format(
                        "Rolled-up dimension %d must be null but is %s.", position, this.values.get(position)));
            }
        }
    }

    /**
     * @return the positions of the dimensions that are grouped on (unmodifiable)
     */
    public Set<Integer> getGroupingSet() {
        return this.groupingSet;
    }

    /**
     * @return one value per dimension, {@code null} for rolled-up dimensions (unmodifiable)
     */
    public List<Object> getValues() {
        return this.values;
    }

    public int getNumDimensions() {
        return this.values.size();
    }

    /**
     * Tells whether a dimension is rolled up, i.e., not part of the grouping set. This corresponds to SQL's
     * {@code GROUPING()} function.
     *
     * @param dimension position of the dimension
     * @return whether the dimension is rolled up
     */
    public boolean isRolledUp(final int dimension) {
        return !this.groupingSet.contains(dimension);
    }

    @Override
    public boolean equals(final Object o) {
        if (this == o) return true;
        if (!(o instanceof GroupingKey)) return false;
        final GroupingKey that = (GroupingKey) o;
        return this.groupingSet.equals(that.groupingSet) && this.values.equals(that.values);
    }

    @Override
    public int hashCode() {
        return Objects.hash(this.groupingSet, this.values);
    }

    @Override
    public String toString() {
        return String.format("GroupingKey[%s, %s]", this.groupingSet, this.values);
    }
}
