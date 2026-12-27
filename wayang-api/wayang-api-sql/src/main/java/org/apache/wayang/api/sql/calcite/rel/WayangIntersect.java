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
 *
 */

package org.apache.wayang.api.sql.calcite.rel;

import java.util.List;

import org.apache.calcite.plan.RelOptCluster;
import org.apache.calcite.plan.RelTraitSet;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.Intersect;
import org.apache.calcite.rel.hint.RelHint;

import org.apache.wayang.api.sql.calcite.convention.WayangConvention;

/**
 * Wayang convention counterpart of {@link Intersect}, i.e. of {@code INTERSECT}.
 */
public class WayangIntersect extends Intersect implements WayangRel {

    public WayangIntersect(final RelOptCluster cluster,
            final RelTraitSet traits,
            final List<RelHint> hints,
            final List<RelNode> inputs,
            final boolean all) {
        super(cluster, traits, hints, inputs, all);
        assert getConvention() instanceof WayangConvention;
    }

    @Override
    public Intersect copy(final RelTraitSet traitSet, final List<RelNode> inputs, final boolean all) {
        return new WayangIntersect(getCluster(), traitSet, getHints(), inputs, all);
    }

    @Override
    public String toString() {
        return "WayangIntersect";
    }
}
