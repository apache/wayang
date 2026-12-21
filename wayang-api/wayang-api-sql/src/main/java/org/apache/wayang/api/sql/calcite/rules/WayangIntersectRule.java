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

package org.apache.wayang.api.sql.calcite.rules;

import java.util.ArrayList;
import java.util.List;

import org.apache.calcite.plan.Convention;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.convert.ConverterRule;
import org.apache.calcite.rel.logical.LogicalIntersect;

import org.apache.wayang.api.sql.calcite.convention.WayangConvention;
import org.apache.wayang.api.sql.calcite.rel.WayangIntersect;

/**
 * Rule that converts {@link LogicalIntersect} to Wayang convention {@link WayangIntersect}.
 */
public class WayangIntersectRule extends ConverterRule {
    public static final Config DEFAULT_CONFIG = Config.INSTANCE
            .withConversion(LogicalIntersect.class, Convention.NONE, WayangConvention.INSTANCE, "WayangIntersectRule")
            .withRuleFactory(WayangIntersectRule::new);

    protected WayangIntersectRule(final Config config) {
        super(config);
    }

    @Override
    public RelNode convert(final RelNode rel) {
        final LogicalIntersect intersect = (LogicalIntersect) rel;

        final List<RelNode> inputs = intersect.getInputs();
        final List<RelNode> newInputs = new ArrayList<>(inputs.size());
        for (final RelNode input : inputs) {
            newInputs.add(convert(input, input.getTraitSet().replace(WayangConvention.INSTANCE)));
        }

        return new WayangIntersect(intersect.getCluster(),
                intersect.getTraitSet().replace(WayangConvention.INSTANCE),
                intersect.getHints(), newInputs, intersect.all);
    }
}
