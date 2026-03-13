/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */
package org.opensearch.tsdb.core.compaction;

import org.opensearch.tsdb.core.index.closed.ClosedChunkIndex;

import java.io.IOException;
import java.util.List;

/**
 * No-operation compaction strategy.
 * <p>
 * This strategy performs no actual compaction work. It's used as a placeholder
 * or when compaction is explicitly disabled.
 */
public class NoopCompaction implements Compaction {
    /**
     * Space multiplier for no-op compaction.
     * <p>
     * Set to 0.0 because no compaction operations are performed,
     * therefore no additional disk space is required.
     */
    private static final double SPACE_MULTIPLIER = 0.0;

    @Override
    public Plan plan(List<ClosedChunkIndex> indexes) {
        return new Plan(List.of(), this, SPACE_MULTIPLIER);
    }

    @Override
    public void compact(Plan plan, ClosedChunkIndex dest) throws IOException {
        // no-op
    }

    @Override
    public long getFrequency() {
        return Long.MAX_VALUE;
    }
}
