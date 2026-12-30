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

import org.apache.flink.connector.rocketmq.source.enumerator.RocketMQSourceEnumState.QueueState;

import org.apache.rocketmq.common.message.MessageQueue;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;

import static org.apache.flink.connector.rocketmq.source.enumerator.RocketMQSourceEnumState.NO_ALLOCATION_CURSOR;
import static org.assertj.core.api.Assertions.assertThat;

/** Test for {@link RocketMQSourceEnumStateSerializer}. */
public class RocketMQSourceEnumStateSerializerTest {

    private static final MessageQueue ASSIGNED_QUEUE = new MessageQueue("t1", "broker-a", 0);
    private static final MessageQueue PENDING_QUEUE = new MessageQueue("t1", "broker-a", 1);
    private static final MessageQueue REVOKED_QUEUE = new MessageQueue("t1", "broker-b", 0);
    private static final MessageQueue BROADCAST_QUEUE = new MessageQueue("t1", "broker-b", 1);
    private static final MessageQueue CACHE_ONLY_QUEUE = new MessageQueue("t1", "broker-b", 2);

    @Test
    public void versionTwoRoundTripsQueueTableInWireFormatTest() throws IOException {
        RocketMQSourceEnumStateSerializer serializer = new RocketMQSourceEnumStateSerializer();
        Map<MessageQueue, QueueState> queues = new LinkedHashMap<>();
        queues.put(ASSIGNED_QUEUE, QueueState.assigned());
        queues.put(PENDING_QUEUE, QueueState.pending(3_000_000_001L, 3_000_000_090L));
        queues.put(REVOKED_QUEUE, QueueState.revoked(3_000_000_003L));

        assertThat(serializer.getVersion()).isEqualTo(2);
        byte[] bytes = serializer.serialize(new RocketMQSourceEnumState(queues, true, 0));
        ByteArrayOutputStream expected = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(expected)) {
            out.writeBoolean(true);
            out.writeInt(3);
            writeQueue(out, ASSIGNED_QUEUE);
            out.writeByte(0);
            writeQueue(out, PENDING_QUEUE);
            out.writeByte(1);
            out.writeLong(3_000_000_001L);
            out.writeLong(3_000_000_090L);
            writeQueue(out, REVOKED_QUEUE);
            out.writeByte(2);
            out.writeLong(3_000_000_003L);
            out.writeBoolean(true);
            out.writeInt(0);
        }
        assertThat(bytes).isEqualTo(expected.toByteArray());

        RocketMQSourceEnumState actual = serializer.deserialize(2, bytes);
        assertThat(actual.getQueues()).isEqualTo(queues);
        assertThat(actual.isInitialDiscoveryFinished()).isTrue();
        assertThat(actual.getAllocationCursor()).isZero();
    }

    @Test
    public void versionTwoOmitsUnknownAllocationCursorTest() throws IOException {
        RocketMQSourceEnumStateSerializer serializer = new RocketMQSourceEnumStateSerializer();
        byte[] bytes = serializer.serialize(new RocketMQSourceEnumState(Set.of()));

        // Initial discovery flag, empty queue table, absent cursor flag (no trailing int).
        assertThat(bytes).isEqualTo(new byte[] {0, 0, 0, 0, 0, 0});
        RocketMQSourceEnumState actual = serializer.deserialize(2, bytes);
        assertThat(actual.getQueues()).isEmpty();
        assertThat(actual.isInitialDiscoveryFinished()).isFalse();
        assertThat(actual.getAllocationCursor()).isEqualTo(NO_ALLOCATION_CURSOR);
    }

    @Test
    public void versionOneRestoresOnlyAssignedQueuesAndForwardPendingSplitsTest()
            throws IOException {
        RocketMQSourceEnumStateSerializer serializer = new RocketMQSourceEnumStateSerializer();
        RocketMQSourceEnumState actual = serializer.deserialize(1, versionOneBytes());

        assertThat(actual.getQueues())
                .isEqualTo(
                        Map.of(
                                ASSIGNED_QUEUE, QueueState.assigned(),
                                PENDING_QUEUE, QueueState.pending(3L, -1L),
                                BROADCAST_QUEUE, QueueState.pending(12L, 90L)));
        assertThat(actual.isInitialDiscoveryFinished()).isFalse();
        assertThat(actual.getAllocationCursor()).isEqualTo(NO_ALLOCATION_CURSOR);
    }

    @Test
    public void versionZeroRestoresOnlyAssignedQueuesTest() throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(bytes)) {
            out.writeInt(1);
            writeQueue(out, ASSIGNED_QUEUE);
        }

        RocketMQSourceEnumState actual =
                new RocketMQSourceEnumStateSerializer().deserialize(0, bytes.toByteArray());
        assertThat(actual.getQueues()).isEqualTo(Map.of(ASSIGNED_QUEUE, QueueState.assigned()));
        assertThat(actual.isInitialDiscoveryFinished()).isTrue();
        assertThat(actual.getAllocationCursor()).isEqualTo(NO_ALLOCATION_CURSOR);
    }

    private static byte[] versionOneBytes() throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(bytes)) {
            out.writeInt(2); // Assigned queue count.
            writeQueue(out, ASSIGNED_QUEUE);
            writeQueue(out, BROADCAST_QUEUE);

            out.writeInt(1); // Assigned split map: reader count.
            out.writeInt(4);
            out.writeInt(2);
            writeLegacySplit(out, ASSIGNED_QUEUE, 7L, 90L, true);
            writeLegacySplit(out, BROADCAST_QUEUE, 8L, 90L, true);

            out.writeInt(2); // Pending split map: reader count.
            out.writeInt(8);
            out.writeInt(3);
            writeLegacySplit(out, PENDING_QUEUE, 5L, 80L, true);
            writeLegacySplit(out, BROADCAST_QUEUE, 12L, 90L, true);
            writeLegacySplit(out, REVOKED_QUEUE, 0L, -1L, false);
            out.writeInt(9);
            out.writeInt(3);
            writeLegacySplit(out, PENDING_QUEUE, 3L, -1L, true);
            writeLegacySplit(out, BROADCAST_QUEUE, 25L, 100L, true);
            writeLegacySplit(out, ASSIGNED_QUEUE, 0L, -1L, false);

            out.writeInt(2); // Queue offset count.
            writeQueue(out, ASSIGNED_QUEUE);
            out.writeLong(12L);
            writeQueue(out, CACHE_ONLY_QUEUE);
            out.writeLong(40L);

            out.writeInt(2); // Queue owner count.
            writeQueue(out, ASSIGNED_QUEUE);
            out.writeInt(4);
            writeQueue(out, CACHE_ONLY_QUEUE);
            out.writeInt(5);

            out.writeBoolean(false);
        }
        return bytes.toByteArray();
    }

    private static void writeQueue(DataOutputStream out, MessageQueue queue) throws IOException {
        out.writeUTF(queue.getBrokerName());
        out.writeUTF(queue.getTopic());
        out.writeInt(queue.getQueueId());
    }

    private static void writeLegacySplit(
            DataOutputStream out,
            MessageQueue queue,
            long startingOffset,
            long stoppingOffset,
            boolean isIncrease)
            throws IOException {
        writeQueue(out, queue);
        out.writeLong(startingOffset);
        out.writeLong(stoppingOffset);
        out.writeBoolean(isIncrease);
    }
}
