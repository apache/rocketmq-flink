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

package org.apache.flink.connector.rocketmq.source.enumerator;

import org.apache.flink.connector.rocketmq.source.enumerator.allocate.AllocateStrategy;
import org.apache.flink.connector.rocketmq.source.enumerator.allocate.AverageAllocateStrategy;
import org.apache.flink.connector.rocketmq.source.enumerator.allocate.ConsistentHashAllocateStrategy;
import org.apache.flink.connector.rocketmq.source.split.RocketMQSourceSplit;

import org.apache.rocketmq.common.message.MessageQueue;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression for the load-balancing (split assignment) mechanism: the decrease/rebalance path must
 * not NPE on simultaneous increase+decrease, migration to an owner absent from the rebalanced map,
 * or missing offset/owner records; the Average strategy's two-arg allocate must not return null.
 */
public class RocketMQSourceEnumeratorLoadBalanceRegressionTest
        extends RocketMQSourceEnumeratorTestBase {

    /** Fix A: a round with both new and removed queues assigns without NPE. */
    @Test
    public void simultaneousIncreaseAndDecreaseAssignsTest() throws Exception {
        RocketMQSourceEnumerator e = enumerator(2);
        setAllocated(e, owners(q(0), 0, q(1), 1), offsets(q(0), 10L, q(1), 20L));

        calculateSplitAssignment(
                e, splitChangeResult(splits(increaseSplit(q(2))), splits(decreaseSplit(q(0)))));

        assertThat(pendingSplits(e))
                .anyMatch(s -> s.getMessageQueue().equals(q(2)) && s.getIsIncrease());
        assertThat(pendingSplits(e))
                .anyMatch(s -> s.getMessageQueue().equals(q(0)) && !s.getIsIncrease());
    }

    /** Fix G: decrease rebalance with migration to an owner absent from the map does not NPE. */
    @Test
    public void decreaseRebalanceMigrationTest() throws Exception {
        RocketMQSourceEnumerator e = enumerator(2);
        setAllocated(e, owners(q(0), 0, q(1), 1), offsets(q(0), 10L, q(1), 20L));

        calculateSplitAssignment(e, splitChangeResult(splits(), splits(decreaseSplit(q(0)))));

        assertThat(pendingSplits(e))
                .anyMatch(s -> s.getMessageQueue().equals(q(0)) && !s.getIsIncrease());
    }

    /** Fix B: a surviving queue without a reported offset does not NPE (falls back to 0). */
    @Test
    public void survivingQueueWithoutOffsetNoNpeTest() throws Exception {
        RocketMQSourceEnumerator e = enumerator(2);
        setAllocated(e, owners(q(0), 0, q(1), 1), offsets(q(0), 10L)); // q1 has no offset record

        calculateSplitAssignment(e, splitChangeResult(splits(), splits(decreaseSplit(q(0)))));
        assertThat(pendingSplits(e)).isNotEmpty();
    }

    /** Fix C: a deleted queue with no recorded owner does not insert a null key / NPE. */
    @Test
    public void deletedQueueWithoutOwnerNoNpeTest() throws Exception {
        RocketMQSourceEnumerator e = enumerator(2);
        Map<MessageQueue, Byte> allocated = field(e, "allocatedSet");
        allocated.put(q(0), (byte) 1); // allocated but no reflected owner record
        checkedOffsets(e).put(q(0), 10L);

        calculateSplitAssignment(e, splitChangeResult(splits(), splits(decreaseSplit(q(0)))));
        assertThat(pendingSplits(e)).isEmpty();
    }

    /** Fix D: Average two-arg allocate returns a real distribution, not null. */
    @Test
    public void averageTwoArgAllocateTest() {
        AllocateStrategy avg = new AverageAllocateStrategy();
        Set<RocketMQSourceSplit> qs = new HashSet<>();
        for (int i = 0; i < 12; i++) {
            qs.add(increaseSplit(q(i)));
        }
        Map<Integer, Set<RocketMQSourceSplit>> result = avg.allocate(qs, 3);
        assertThat(result).isNotNull();
        assertThat(result.values().stream().mapToInt(Set::size).sum()).isEqualTo(12);
    }

    /**
     * Average owner depends on the running counter at the strategy level; the enumerator's
     * in-flight guard prevents the overlapping rounds that would otherwise exploit this drift.
     */
    @Test
    public void averageOwnerDependsOnCounterTest() {
        AverageAllocateStrategy avg = new AverageAllocateStrategy();
        RocketMQSourceSplit s = increaseSplit(q(0));
        int at0 = avg.allocate(splits(s), 4, 0).keySet().iterator().next();
        int at1 = avg.allocate(splits(s), 4, 1).keySet().iterator().next();
        assertThat(at0).isNotEqualTo(at1);
    }

    /** ConsistentHash is deterministic per queue (ignores the counter) — overlap-safe. */
    @Test
    public void hashOwnerDeterministicTest() {
        ConsistentHashAllocateStrategy hash = new ConsistentHashAllocateStrategy();
        RocketMQSourceSplit s = increaseSplit(q(3));
        assertThat(hash.allocate(splits(s), 4, 0).keySet().iterator().next())
                .isEqualTo(hash.allocate(splits(s), 4, 99).keySet().iterator().next());
    }

    /** Balance quality: ConsistentHash spreads a realistic queue count across readers. */
    @Test
    public void consistentHashDistributionTest() {
        ConsistentHashAllocateStrategy hash = new ConsistentHashAllocateStrategy();
        Set<RocketMQSourceSplit> qs = new HashSet<>();
        for (int i = 0; i < 16; i++) {
            qs.add(increaseSplit(q(i)));
        }
        Map<Integer, Set<RocketMQSourceSplit>> alloc = hash.allocate(qs, 4);
        TreeMap<Integer, Integer> counts = new TreeMap<>();
        for (int i = 0; i < 4; i++) {
            counts.put(i, alloc.getOrDefault(i, new HashSet<>()).size());
        }
        assertThat(counts.values().stream().mapToInt(Integer::intValue).sum()).isEqualTo(16);
        assertThat(counts.values().stream().mapToInt(Integer::intValue).max().orElse(0))
                .isLessThanOrEqualTo(8);
    }

    /** Baseline: increase-only incremental assignment works and advances the counter. */
    @Test
    public void increaseOnlyIncrementalTest() throws Exception {
        RocketMQSourceEnumerator e = enumerator(2);
        calculateSplitAssignment(
                e, splitChangeResult(splits(increaseSplit(q(0)), increaseSplit(q(1))), splits()));
        assertThat(pendingSplits(e)).hasSize(2);
        assertThat(partitionId(e)).isEqualTo(2);
    }

    // ---------- small builders local to this test ----------

    private static MessageQueue q(int id) {
        return queue(id);
    }

    private static Map<MessageQueue, Integer> owners(
            MessageQueue a, int oa, MessageQueue b, int ob) {
        Map<MessageQueue, Integer> m = new HashMap<>();
        m.put(a, oa);
        m.put(b, ob);
        return m;
    }

    private static Map<MessageQueue, Long> offsets(MessageQueue a, long oa) {
        Map<MessageQueue, Long> m = new HashMap<>();
        m.put(a, oa);
        return m;
    }

    private static Map<MessageQueue, Long> offsets(
            MessageQueue a, long oa, MessageQueue b, long ob) {
        Map<MessageQueue, Long> m = offsets(a, oa);
        m.put(b, ob);
        return m;
    }
}
