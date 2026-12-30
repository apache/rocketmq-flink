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

import org.apache.flink.connector.rocketmq.source.InnerConsumer;
import org.apache.flink.connector.rocketmq.source.enumerator.offset.OffsetsSelector;
import org.apache.flink.connector.rocketmq.source.split.RocketMQSourceSplit;

import org.apache.rocketmq.common.message.MessageQueue;
import org.junit.jupiter.api.Test;

import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * A queue that was revoked and later reappears (broker rolling restart, scale-down then scale-up)
 * must resume from its last checkpointed offset, the same rule the migration path applies to
 * surviving queues. Re-resolving with the configured starting selector (here EARLIEST) would replay
 * the whole queue; only genuinely new queues may go through the selector.
 */
public class RocketMQSourceEnumeratorRevokedOffsetResumeTest
        extends RocketMQSourceEnumeratorTestBase {

    @Test
    public void revokedQueueReaddedResumesFromCheckpointOffsetTest() throws Exception {
        RocketMQSourceEnumerator e = enumeratorWithOffsets(0L, 100L);
        MessageQueue q0 = queue(0);
        setAllocatedQueues(e, queues(q0));
        setReflected(e, q0, 0);
        checkedOffsets(e).put(q0, 42L);

        Object decrease = initializeAndApply(e, queues(), queues(q0));
        assertThat(splitsOf(decrease, "decreaseSet")).hasSize(1);
        assertThat(splitsOf(decrease, "decreaseSet").iterator().next().getIsIncrease()).isFalse();
        assertThat(allocatedSet(e)).isEmpty();
        assertThat(revokedQueueOffsets(e)).containsEntry(q0, 42L);

        Object increase = initializeAndApply(e, queues(q0), queues());
        RocketMQSourceSplit readded = splitFor(splitsOf(increase, "increaseSet"), q0);
        assertThat(readded.getIsIncrease()).isTrue();
        assertThat(readded.getStartingOffset()).isEqualTo(42L);
        assertThat(checkedOffsets(e)).containsEntry(q0, 42L);
        assertThat(revokedQueueOffsets(e)).isEmpty();
    }

    @Test
    public void genuinelyNewQueueUsesConfiguredSelectorTest() throws Exception {
        RocketMQSourceEnumerator e = enumeratorWithOffsets(0L, 100L);
        Object increase = initializeAndApply(e, queues(queue(1)), queues());
        // Never allocated before: the EARLIEST selector resolves the min offset (0).
        assertThat(splitFor(splitsOf(increase, "increaseSet"), queue(1)).getStartingOffset())
                .isEqualTo(0L);
    }

    @Test
    public void mixedReaddedAndNewQueuesResolveIndependentlyTest() throws Exception {
        RocketMQSourceEnumerator e = enumeratorWithOffsets(0L, 100L);
        MessageQueue q0 = queue(0);
        MessageQueue q1 = queue(1);
        setAllocatedQueues(e, queues(q0));
        setReflected(e, q0, 0);
        checkedOffsets(e).put(q0, 42L);
        initializeAndApply(e, queues(), queues(q0));

        Object increase = initializeAndApply(e, queues(q0, q1), queues());
        assertThat(splitFor(splitsOf(increase, "increaseSet"), q0).getStartingOffset())
                .isEqualTo(42L);
        assertThat(splitFor(splitsOf(increase, "increaseSet"), q1).getStartingOffset())
                .isEqualTo(0L);
    }

    @Test
    public void nonCheckpointedOffsetFallsBackToSelectorTest() throws Exception {
        RocketMQSourceEnumerator e = enumeratorWithOffsets(0L, 100L);
        MessageQueue q0 = queue(0);
        setAllocatedQueues(e, queues(q0));
        setReflected(e, q0, 0);
        // NO_STOPPING_OFFSET: restored before the first offset report; no progress to retain.
        checkedOffsets(e).put(q0, RocketMQSourceSplit.NO_STOPPING_OFFSET);

        initializeAndApply(e, queues(), queues(q0));
        assertThat(revokedQueueOffsets(e)).isEmpty();

        Object increase = initializeAndApply(e, queues(q0), queues());
        assertThat(splitFor(splitsOf(increase, "increaseSet"), q0).getStartingOffset())
                .isEqualTo(0L);
    }

    @Test
    public void outOfRangeRevokedOffsetsResumeAtEarliestRetainedOffsetTest() throws Exception {
        RocketMQSourceEnumerator e = enumeratorWithOffsets(20L, 100L);
        MessageQueue expiredQueue = queue(0);
        MessageQueue recreatedQueue = queue(1);
        revokedQueueOffsets(e).put(expiredQueue, 17L);
        revokedQueueOffsets(e).put(recreatedQueue, 101L);

        Object change = initializeAndApply(e, queues(expiredQueue, recreatedQueue), queues());

        assertThat(splitsOf(change, "increaseSet"))
                .hasSize(2)
                .allMatch(split -> split.getStartingOffset() == 20L);
        assertThat(revokedQueueOffsets(e)).isEmpty();
    }

    private static RocketMQSourceEnumerator enumeratorWithOffsets(long minOffset, long maxOffset)
            throws Exception {
        InnerConsumer consumer = mock(InnerConsumer.class);
        when(consumer.seekMinOffset(any(MessageQueue.class)))
                .thenReturn(CompletableFuture.completedFuture(minOffset));
        when(consumer.seekMaxOffset(any(MessageQueue.class)))
                .thenReturn(CompletableFuture.completedFuture(maxOffset));
        RocketMQSourceEnumerator e =
                enumerator(1, OffsetsSelector.earliest(), OffsetsSelector.latest());
        setConsumer(e, consumer);
        return e;
    }
}
