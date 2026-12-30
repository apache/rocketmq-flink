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
import org.apache.flink.connector.rocketmq.source.enumerator.RocketMQSourceEnumState.QueueStatus;
import org.apache.flink.core.io.SimpleVersionedSerializer;

import org.apache.rocketmq.common.message.MessageQueue;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.Map;

import static org.apache.flink.connector.rocketmq.source.enumerator.RocketMQSourceEnumState.NO_ALLOCATION_CURSOR;

/** The {@link SimpleVersionedSerializer Serializer} for the enumerator state of RocketMQ source. */
public class RocketMQSourceEnumStateSerializer
        implements SimpleVersionedSerializer<RocketMQSourceEnumState> {

    private static final int CURRENT_VERSION = 2;
    private static final int ASSIGNED_TAG = 0;
    private static final int PENDING_TAG = 1;
    private static final int REVOKED_TAG = 2;

    @Override
    public int getVersion() {
        return CURRENT_VERSION;
    }

    @Override
    public byte[] serialize(RocketMQSourceEnumState enumState) throws IOException {
        try (ByteArrayOutputStream baos = new ByteArrayOutputStream();
                DataOutputStream out = new DataOutputStream(baos)) {
            out.writeBoolean(enumState.isInitialDiscoveryFinished());
            Map<MessageQueue, QueueState> queues = enumState.getQueues();
            out.writeInt(queues.size());
            for (Map.Entry<MessageQueue, QueueState> entry : queues.entrySet()) {
                writeQueue(out, entry.getKey());
                writeQueueState(out, entry.getValue());
            }

            int cursor = enumState.getAllocationCursor();
            out.writeBoolean(cursor != NO_ALLOCATION_CURSOR);
            if (cursor != NO_ALLOCATION_CURSOR) {
                out.writeInt(cursor);
            }
            return baos.toByteArray();
        }
    }

    @Override
    public RocketMQSourceEnumState deserialize(int version, byte[] serialized) throws IOException {
        try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(serialized))) {
            switch (version) {
                case 0:
                    Map<MessageQueue, QueueState> assigned = readLegacyAssignedQueues(in);
                    return new RocketMQSourceEnumState(
                            assigned, !assigned.isEmpty(), NO_ALLOCATION_CURSOR);
                case 1:
                    return readVersionOne(in);
                case CURRENT_VERSION:
                    return readVersionTwo(in);
                default:
                    throw new IOException("Unsupported enumerator state version: " + version);
            }
        }
    }

    private static RocketMQSourceEnumState readVersionTwo(DataInputStream in) throws IOException {
        boolean initialDiscoveryFinished = in.readBoolean();
        int queueCount = in.readInt();
        if (queueCount < 0) {
            throw new IOException("Invalid queue count: " + queueCount);
        }
        Map<MessageQueue, QueueState> queues = new LinkedHashMap<>();
        for (int i = 0; i < queueCount; i++) {
            queues.put(readQueue(in), readQueueState(in));
        }
        int cursor = in.readBoolean() ? in.readInt() : NO_ALLOCATION_CURSOR;
        if (in.read() != -1) {
            throw new IOException("Unexpected trailing bytes in enumerator state");
        }
        return new RocketMQSourceEnumState(queues, initialDiscoveryFinished, cursor);
    }

    private static RocketMQSourceEnumState readVersionOne(DataInputStream in) throws IOException {
        Map<MessageQueue, QueueState> queues = readLegacyAssignedQueues(in);
        // The legacy assigned split cache includes splits not yet sent to readers.
        readLegacySplitMap(in, queues, false);
        readLegacySplitMap(in, queues, true);

        int offsetCount = in.readInt();
        for (int i = 0; i < offsetCount; i++) {
            readQueue(in);
            in.readLong();
        }
        int ownerCount = in.readInt();
        for (int i = 0; i < ownerCount; i++) {
            readQueue(in);
            in.readInt();
        }
        return new RocketMQSourceEnumState(queues, in.readBoolean(), NO_ALLOCATION_CURSOR);
    }

    private static Map<MessageQueue, QueueState> readLegacyAssignedQueues(DataInputStream in)
            throws IOException {
        int size = in.readInt();
        Map<MessageQueue, QueueState> queues = new LinkedHashMap<>();
        for (int i = 0; i < size; i++) {
            queues.put(readQueue(in), QueueState.assigned());
        }
        return queues;
    }

    private static void readLegacySplitMap(
            DataInputStream in, Map<MessageQueue, QueueState> queues, boolean keepPending)
            throws IOException {
        int readerCount = in.readInt();
        for (int i = 0; i < readerCount; i++) {
            in.readInt(); // Old subtask ID.
            int splitCount = in.readInt();
            for (int j = 0; j < splitCount; j++) {
                MessageQueue queue = readQueue(in);
                long startingOffset = in.readLong();
                long stoppingOffset = in.readLong();
                boolean isIncrease = in.readBoolean();
                if (!keepPending || !isIncrease) {
                    continue;
                }
                // A broadcast queue may still be pending even after its first dispatch.
                QueueState previous = queues.get(queue);
                if (previous == null
                        || previous.getStatus() != QueueStatus.PENDING
                        || startingOffset < previous.getStartingOffset()) {
                    queues.put(queue, QueueState.pending(startingOffset, stoppingOffset));
                }
            }
        }
    }

    private static void writeQueueState(DataOutputStream out, QueueState state) throws IOException {
        switch (state.getStatus()) {
            case ASSIGNED:
                out.writeByte(ASSIGNED_TAG);
                break;
            case PENDING:
                out.writeByte(PENDING_TAG);
                out.writeLong(state.getStartingOffset());
                out.writeLong(state.getStoppingOffset());
                break;
            case REVOKED:
                out.writeByte(REVOKED_TAG);
                out.writeLong(state.getResumeOffset());
                break;
            default:
                throw new IOException("Unknown queue status: " + state.getStatus());
        }
    }

    private static QueueState readQueueState(DataInputStream in) throws IOException {
        int tag = in.readUnsignedByte();
        switch (tag) {
            case ASSIGNED_TAG:
                return QueueState.assigned();
            case PENDING_TAG:
                return QueueState.pending(in.readLong(), in.readLong());
            case REVOKED_TAG:
                return QueueState.revoked(in.readLong());
            default:
                throw new IOException("Unknown queue status tag: " + tag);
        }
    }

    private static void writeQueue(DataOutputStream out, MessageQueue queue) throws IOException {
        out.writeUTF(queue.getBrokerName());
        out.writeUTF(queue.getTopic());
        out.writeInt(queue.getQueueId());
    }

    private static MessageQueue readQueue(DataInputStream in) throws IOException {
        String brokerName = in.readUTF();
        String topic = in.readUTF();
        int queueId = in.readInt();
        return new MessageQueue(topic, brokerName, queueId);
    }
}
