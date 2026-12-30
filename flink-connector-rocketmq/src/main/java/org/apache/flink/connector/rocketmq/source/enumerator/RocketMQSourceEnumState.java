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

import org.apache.flink.annotation.Internal;

import org.apache.rocketmq.common.message.MessageQueue;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

import static org.apache.flink.util.Preconditions.checkState;

/** The queue lifecycle state of the RocketMQ source enumerator. */
@Internal
public class RocketMQSourceEnumState {

    public static final int NO_ALLOCATION_CURSOR = -1;

    private final Map<MessageQueue, QueueState> queues;
    private final boolean initialDiscoveryFinished;
    private final int allocationCursor;

    public RocketMQSourceEnumState(
            Map<MessageQueue, QueueState> queues,
            boolean initialDiscoveryFinished,
            int allocationCursor) {
        this.queues = Collections.unmodifiableMap(new LinkedHashMap<>(queues));
        this.initialDiscoveryFinished = initialDiscoveryFinished;
        this.allocationCursor = allocationCursor;
    }

    public RocketMQSourceEnumState(Set<MessageQueue> assigned) {
        this(toAssignedQueueStates(assigned), !assigned.isEmpty(), NO_ALLOCATION_CURSOR);
    }

    public Map<MessageQueue, QueueState> getQueues() {
        return queues;
    }

    public boolean isInitialDiscoveryFinished() {
        return initialDiscoveryFinished;
    }

    public int getAllocationCursor() {
        return allocationCursor;
    }

    private static Map<MessageQueue, QueueState> toAssignedQueueStates(Set<MessageQueue> assigned) {
        Map<MessageQueue, QueueState> queues = new LinkedHashMap<>();
        for (MessageQueue queue : assigned) {
            queues.put(queue, QueueState.assigned());
        }
        return queues;
    }

    /** Lifecycle status of a queue at the checkpoint. */
    public enum QueueStatus {
        ASSIGNED,
        PENDING,
        REVOKED
    }

    /** A queue's status and any offsets needed by the enumerator to restore it. */
    public static final class QueueState {

        private static final QueueState ASSIGNED = new QueueState(QueueStatus.ASSIGNED, 0L, 0L);

        private final QueueStatus status;
        private final long offset;
        private final long stoppingOffset;

        private QueueState(QueueStatus status, long offset, long stoppingOffset) {
            this.status = status;
            this.offset = offset;
            this.stoppingOffset = stoppingOffset;
        }

        public static QueueState assigned() {
            return ASSIGNED;
        }

        public static QueueState pending(long startingOffset, long stoppingOffset) {
            return new QueueState(QueueStatus.PENDING, startingOffset, stoppingOffset);
        }

        public static QueueState revoked(long resumeOffset) {
            return new QueueState(QueueStatus.REVOKED, resumeOffset, 0L);
        }

        public QueueStatus getStatus() {
            return status;
        }

        public long getStartingOffset() {
            checkState(status == QueueStatus.PENDING, "Only pending queues have a starting offset");
            return offset;
        }

        public long getStoppingOffset() {
            checkState(status == QueueStatus.PENDING, "Only pending queues have a stopping offset");
            return stoppingOffset;
        }

        public long getResumeOffset() {
            checkState(status == QueueStatus.REVOKED, "Only revoked queues have a resume offset");
            return offset;
        }

        @Override
        public boolean equals(Object obj) {
            if (!(obj instanceof QueueState)) {
                return false;
            }
            QueueState other = (QueueState) obj;
            return status == other.status
                    && offset == other.offset
                    && stoppingOffset == other.stoppingOffset;
        }

        @Override
        public int hashCode() {
            return Objects.hash(status, offset, stoppingOffset);
        }
    }
}
