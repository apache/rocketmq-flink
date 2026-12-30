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
import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.api.connector.source.Boundedness;
import org.apache.flink.api.connector.source.SourceEvent;
import org.apache.flink.api.connector.source.SourceReader;
import org.apache.flink.api.connector.source.SplitEnumerator;
import org.apache.flink.api.connector.source.SplitEnumeratorContext;
import org.apache.flink.api.connector.source.SplitsAssignment;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.rocketmq.common.event.SourceCheckEvent;
import org.apache.flink.connector.rocketmq.common.event.SourceInitAssignEvent;
import org.apache.flink.connector.rocketmq.common.event.SourceReportOffsetEvent;
import org.apache.flink.connector.rocketmq.source.InnerConsumer;
import org.apache.flink.connector.rocketmq.source.InnerConsumerImpl;
import org.apache.flink.connector.rocketmq.source.RocketMQSourceOptions;
import org.apache.flink.connector.rocketmq.source.enumerator.RocketMQSourceEnumState.QueueState;
import org.apache.flink.connector.rocketmq.source.enumerator.RocketMQSourceEnumState.QueueStatus;
import org.apache.flink.connector.rocketmq.source.enumerator.allocate.AllocateStrategy;
import org.apache.flink.connector.rocketmq.source.enumerator.allocate.AllocateStrategyFactory;
import org.apache.flink.connector.rocketmq.source.enumerator.allocate.AverageAllocateStrategy;
import org.apache.flink.connector.rocketmq.source.enumerator.offset.OffsetsSelector;
import org.apache.flink.connector.rocketmq.source.split.RocketMQSourceSplit;
import org.apache.flink.util.FlinkRuntimeException;

import com.alibaba.fastjson2.JSON;
import org.apache.rocketmq.common.message.MessageQueue;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

/** The enumerator class for RocketMQ source. */
@Internal
public class RocketMQSourceEnumerator
        implements SplitEnumerator<RocketMQSourceSplit, RocketMQSourceEnumState> {

    private static final Logger log = LoggerFactory.getLogger(RocketMQSourceEnumerator.class);

    private final Configuration configuration;
    private final SplitEnumeratorContext<RocketMQSourceSplit> context;
    private final Boundedness boundedness;

    private InnerConsumer consumer;

    // Users can specify the starting / stopping offset initializer.
    private final AllocateStrategy allocateStrategy;
    private final OffsetsSelector startingOffsetsSelector;
    private final OffsetsSelector stoppingOffsetsSelector;

    // Used for queue dynamic allocation
    private final Map<MessageQueue, Long> checkedOffsets;

    // Last checkpointed offsets of revoked queues, retained so a queue that reappears (broker
    // rolling restart, scale-down then scale-up) resumes from checkpointed progress instead of
    // the configured starting selector.
    private final Map<MessageQueue, Long> revokedQueueOffsets;

    private boolean[] initTask;
    private int remainingReaderReports;
    private RocketMQSourceEnumState restoringState;
    private ServiceDiscoveryResult deferredDiscovery;

    // Enumerator state is confined to the coordinator thread. The async split initializer
    // only resolves offsets and builds splits; the state changes are applied by
    // handleSplitChanges on the coordinator thread, so no cross-thread lock is needed.
    private final Map<MessageQueue, Byte> allocatedSet;
    private final Map<Integer, Set<RocketMQSourceSplit>> pendingSplitAssignmentMap;

    // Only Maintaining mapping relationship
    private final Map<Integer, Set<RocketMQSourceSplit>> assignedMap;
    private final Map<MessageQueue, Integer /* taskId */> reflectedQueueToTaskId;

    // Param from configuration
    private final String groupId;
    private final long partitionDiscoveryIntervalMs;

    // Indicates the number of allocated queues
    private int partitionId;
    // Coordinator-thread only: guards against dispatching a new split initialization round
    // while the previous round's callback has not been applied yet.
    private boolean splitInitInFlight;
    // Coordinator-thread only: once the first discovery round has been applied, queues that
    // appear later are initialized with earliest instead of the startup selector.
    private boolean initialDiscoveryFinished;
    private boolean boundedDiscoveryFinished;
    private ScheduledExecutorService scheduledExecutorService;

    public RocketMQSourceEnumerator(
            OffsetsSelector startingOffsetsSelector,
            OffsetsSelector stoppingOffsetsSelector,
            Boundedness boundedness,
            Configuration configuration,
            SplitEnumeratorContext<RocketMQSourceSplit> context) {

        this(
                startingOffsetsSelector,
                stoppingOffsetsSelector,
                boundedness,
                configuration,
                context,
                new HashSet<>());
    }

    public RocketMQSourceEnumerator(
            OffsetsSelector startingOffsetsSelector,
            OffsetsSelector stoppingOffsetsSelector,
            Boundedness boundedness,
            Configuration configuration,
            SplitEnumeratorContext<RocketMQSourceSplit> context,
            Set<MessageQueue> currentSplitAssignment) {
        this(
                startingOffsetsSelector,
                stoppingOffsetsSelector,
                boundedness,
                configuration,
                context,
                new RocketMQSourceEnumState(currentSplitAssignment),
                !currentSplitAssignment.isEmpty());
    }

    public RocketMQSourceEnumerator(
            OffsetsSelector startingOffsetsSelector,
            OffsetsSelector stoppingOffsetsSelector,
            Boundedness boundedness,
            Configuration configuration,
            SplitEnumeratorContext<RocketMQSourceSplit> context,
            RocketMQSourceEnumState checkpoint) {
        this(
                startingOffsetsSelector,
                stoppingOffsetsSelector,
                boundedness,
                configuration,
                context,
                checkpoint,
                true);
    }

    private RocketMQSourceEnumerator(
            OffsetsSelector startingOffsetsSelector,
            OffsetsSelector stoppingOffsetsSelector,
            Boundedness boundedness,
            Configuration configuration,
            SplitEnumeratorContext<RocketMQSourceSplit> context,
            RocketMQSourceEnumState checkpoint,
            boolean restoring) {
        this.configuration = configuration;
        this.context = context;
        this.boundedness = boundedness;

        // Support allocate splits to reader
        this.checkedOffsets = new ConcurrentHashMap<>();
        this.revokedQueueOffsets = new ConcurrentHashMap<>();
        this.reflectedQueueToTaskId = new ConcurrentHashMap<>();
        this.pendingSplitAssignmentMap = new ConcurrentHashMap<>();
        this.allocatedSet = new ConcurrentHashMap<>();
        this.assignedMap = new ConcurrentHashMap<>();
        this.allocateStrategy =
                AllocateStrategyFactory.getStrategy(configuration, context, checkpoint);

        // For rocketmq setting
        this.groupId = configuration.get(RocketMQSourceOptions.CONSUMER_GROUP);
        this.startingOffsetsSelector = startingOffsetsSelector;
        this.stoppingOffsetsSelector = stoppingOffsetsSelector;
        this.partitionDiscoveryIntervalMs =
                configuration.get(RocketMQSourceOptions.PARTITION_DISCOVERY_INTERVAL_MS);
        this.scheduledExecutorService = Executors.newSingleThreadScheduledExecutor();

        if (restoring) {
            restoreFromCheckpoint(checkpoint);
        }
    }

    private void restoreFromCheckpoint(RocketMQSourceEnumState checkpoint) {
        initialDiscoveryFinished =
                checkpoint.isInitialDiscoveryFinished() || !checkpoint.getQueues().isEmpty();
        checkpoint
                .getQueues()
                .forEach(
                        (queue, state) -> {
                            if (state.getStatus() == QueueStatus.REVOKED) {
                                revokedQueueOffsets.put(queue, state.getResumeOffset());
                            }
                        });
        if (AllocateStrategyFactory.STRATEGY_NAME_AVERAGE.equals(
                allocateStrategy.getStrategyName())) {
            int cursor = checkpoint.getAllocationCursor();
            partitionId =
                    cursor == RocketMQSourceEnumState.NO_ALLOCATION_CURSOR
                            ? checkpoint.getQueues().size() - revokedQueueOffsets.size()
                            : cursor;
        }
        restoringState = checkpoint;
        remainingReaderReports = context.currentParallelism();
        initTask = new boolean[remainingReaderReports];
    }

    @Override
    public void start() {
        consumer = new InnerConsumerImpl(configuration);
        consumer.start();
        scheduledExecutorService.scheduleAtFixedRate(
                this::notifyAssignResult, 30 * 1000, 30 * 1000, TimeUnit.MILLISECONDS);

        if (partitionDiscoveryIntervalMs > 0 && boundedness != Boundedness.BOUNDED) {
            log.info(
                    "Starting the RocketMQSourceEnumerator for consumer group {} "
                            + "with partition discovery interval of {} ms.",
                    groupId,
                    partitionDiscoveryIntervalMs);

            context.callAsync(
                    this::requestServiceDiscovery,
                    this::handleSourceQueueChange,
                    0,
                    partitionDiscoveryIntervalMs);
        } else {
            log.info(
                    "Starting the RocketMQSourceEnumerator for consumer group {} "
                            + "without periodic partition discovery.",
                    groupId);

            context.callAsync(this::requestServiceDiscovery, this::handleSourceQueueChange);
        }
    }

    @Override
    public void handleSplitRequest(int subtaskId, @Nullable String requesterHostname) {
        // the rocketmq source pushes splits eagerly, rather than act upon split requests
    }

    /**
     * Add a split back to the split enumerator. It will only happen when a {@link SourceReader}
     * fails and there are splits assigned to it after the last successful checkpoint.
     *
     * @param splits The split to add back to the enumerator for reassignment.
     * @param subtaskId The id of the subtask to which the returned splits belong.
     */
    @Override
    public void addSplitsBack(List<RocketMQSourceSplit> splits, int subtaskId) {
        SourceSplitChangeResult sourceSplitChangeResult =
                new SourceSplitChangeResult(new HashSet<>(splits));
        this.calculateSplitAssignment(sourceSplitChangeResult);
        // If the failed subtask has already restarted, we need to assign splits to it
        if (context.registeredReaders().containsKey(subtaskId)) {
            sendSplitChangesToRemote(Collections.singleton(subtaskId));
        }
    }

    @Override
    public void addReader(int subtaskId) {
        log.debug(
                "Adding reader {} to RocketMQSourceEnumerator for consumer group {}.",
                subtaskId,
                groupId);
        if (remainingReaderReports > 0
                || (boundedness == Boundedness.BOUNDED && !boundedDiscoveryFinished)) {
            return;
        }
        sendSplitChangesToRemote(Collections.singleton(subtaskId));
    }

    @Override
    public RocketMQSourceEnumState snapshotState(long checkpointId) {
        if (restoringState != null) {
            // Do not replace the complete table with only the readers that have replied so far.
            return restoringState;
        }
        Map<MessageQueue, QueueState> queues = new HashMap<>();
        revokedQueueOffsets.forEach(
                (queue, offset) -> queues.put(queue, QueueState.revoked(offset)));
        allocatedSet.keySet().forEach(queue -> queues.put(queue, QueueState.assigned()));
        pendingAdditions()
                .forEach(
                        (queue, split) ->
                                queues.put(
                                        queue,
                                        QueueState.pending(
                                                split.getStartingOffset(),
                                                split.getStoppingOffset())));
        int cursor =
                AllocateStrategyFactory.STRATEGY_NAME_AVERAGE.equals(
                                allocateStrategy.getStrategyName())
                        ? partitionId
                        : RocketMQSourceEnumState.NO_ALLOCATION_CURSOR;
        return new RocketMQSourceEnumState(queues, initialDiscoveryFinished, cursor);
    }

    @Override
    public void close() {
        if (consumer != null) {
            try {
                consumer.close();
                consumer = null;
            } catch (Exception e) {
                log.error("Shutdown rocketmq internal consumer error", e);
            }
        }
    }

    @Override
    public void handleSourceEvent(int taskId, SourceEvent sourceEvent) {
        if (sourceEvent instanceof SourceReportOffsetEvent) {
            handleOffsetEvent(taskId, (SourceReportOffsetEvent) sourceEvent);
        } else if (sourceEvent instanceof SourceInitAssignEvent) {
            handleInitAssignEvent(taskId, (SourceInitAssignEvent) sourceEvent);
        }
    }

    // ----------------- private methods -------------------

    private ServiceDiscoveryResult requestServiceDiscovery() {
        Set<String> topicSet =
                new HashSet<>(
                        Arrays.asList(
                                configuration
                                        .get(RocketMQSourceOptions.TOPIC)
                                        .split(RocketMQSourceOptions.TOPIC_SEPARATOR)));

        Set<MessageQueue> fetchedQueues = new HashSet<>();
        Set<String> failedTopics = new HashSet<>();
        for (String topic : topicSet) {
            try {
                fetchedQueues.addAll(consumer.fetchMessageQueues(topic).get());
            } catch (Exception e) {
                failedTopics.add(topic);
                log.error("Request topic route for service discovery error, topic={}", topic, e);
            }
        }
        if (!failedTopics.isEmpty()) {
            // A failed fetch says nothing about the current route: the topic may be perfectly
            // healthy behind an unreachable nameserver. Reporting its queues as gone would
            // revoke and later re-initialize their splits (mass rebalance plus an offset
            // rewind once the nameserver is back), so the coordinator excludes their queues
            // from the decrease evaluation instead, and a round where every topic failed is
            // skipped entirely.
            log.warn(
                    "Skipping partition decrease evaluation for topics whose route fetch failed: {}",
                    failedTopics);
            if (failedTopics.size() == topicSet.size()) {
                return null;
            }
        }
        return new ServiceDiscoveryResult(fetchedQueues, failedTopics);
    }

    // This method should only be invoked in the coordinator executor thread.
    private void handleSourceQueueChange(ServiceDiscoveryResult discoveryResult, Throwable t) {
        if (t != null) {
            throw new FlinkRuntimeException("Failed to handle source splits change due to ", t);
        }
        if (boundedDiscoveryFinished) {
            return;
        }
        if (boundedness == Boundedness.BOUNDED
                && (discoveryResult == null || !discoveryResult.failedTopics.isEmpty())) {
            throw new FlinkRuntimeException(
                    "Unable to discover all queues for the bounded RocketMQ source");
        }
        if (discoveryResult == null) {
            return;
        }
        if (remainingReaderReports > 0) {
            deferredDiscovery = discoveryResult;
            return;
        }
        Set<MessageQueue> latestSet = discoveryResult.queues;
        Set<MessageQueue> pendingQueues = pendingQueues();
        if (latestSet.isEmpty() && (!allocatedSet.isEmpty() || !pendingQueues.isEmpty())) {
            // An empty discovery result while queues are allocated is indistinguishable from
            // "every route fetch failed" and almost never a real route deletion; treating it
            // as a decrease would revoke the whole assignment. Real deletions surface again
            // on later rounds and are handled together with the rest of the change result.
            log.warn(
                    "Partition discovery returned an empty queue set while {} queues are allocated"
                            + " and {} pending; keeping the current assignment for this round.",
                    allocatedSet.size(),
                    pendingQueues.size());
            finishBoundedDiscovery();
            return;
        }

        final SourceChangeResult sourceChangeResult =
                getSourceChangeResult(latestSet, discoveryResult.failedTopics);
        if (sourceChangeResult.isEmpty()) {
            log.debug("Skip handle source allocated due to not queue change");
            finishBoundedDiscovery();
            return;
        }

        if (splitInitInFlight) {
            log.info("Skip split initialization, the previous round is still in flight.");
            return;
        }
        splitInitInFlight = true;
        final boolean initialDiscoveryDone = initialDiscoveryFinished;
        context.callAsync(
                () -> initializeSourceSplits(sourceChangeResult, initialDiscoveryDone),
                this::handleSplitChanges);
    }

    private void finishBoundedDiscovery() {
        if (boundedness == Boundedness.BOUNDED) {
            boundedDiscoveryFinished = true;
            sendSplitChangesToRemote(context.registeredReaders().keySet());
        }
    }

    // Runs on the callAsync worker thread: resolves offsets and builds splits only, without
    // mutating enumerator state. The state changes are applied by handleSplitChanges on the
    // coordinator thread.
    private SourceSplitChangeResult initializeSourceSplits(
            SourceChangeResult sourceChangeResult, boolean initialDiscoveryDone) {
        Set<MessageQueue> increaseSet = sourceChangeResult.getIncreaseSet();
        Set<MessageQueue> decreaseSet = sourceChangeResult.getDecreaseSet();

        OffsetsSelector.MessageQueueOffsetsRetriever offsetsRetriever =
                new InnerConsumerImpl.RemotingOffsetsRetrieverImpl(consumer);

        Map<MessageQueue, Long> increaseStartingOffsets = new HashMap<>();
        Set<MessageQueue> unseenQueues = new HashSet<>();
        for (MessageQueue mq : increaseSet) {
            Long checkpointedOffset = revokedQueueOffsets.get(mq);
            if (checkpointedOffset != null) {
                increaseStartingOffsets.put(mq, checkpointedOffset);
            } else {
                unseenQueues.add(mq);
            }
        }
        if (!increaseStartingOffsets.isEmpty()) {
            Map<MessageQueue, Long> earliest =
                    offsetsRetriever.minOffsets(increaseStartingOffsets.keySet());
            Map<MessageQueue, Long> latest =
                    offsetsRetriever.maxOffsets(increaseStartingOffsets.keySet());
            increaseStartingOffsets.replaceAll(
                    (queue, savedOffset) -> {
                        long min = earliest.get(queue);
                        long max = latest.get(queue);
                        if (savedOffset < min || savedOffset > max) {
                            log.warn(
                                    "Revoked queue {} offset {} is outside [{}, {}]; resuming from earliest retained offset {}",
                                    queue,
                                    savedOffset,
                                    min,
                                    max,
                                    min);
                            return min;
                        }
                        return savedOffset;
                    });
        }
        // Queues that appear after the initial discovery start at earliest regardless of the
        // startup selector: with latest they would start at the tail and skip everything
        // produced during scale-out, matching Kafka/MQTT semantics.
        OffsetsSelector newQueueSelector =
                initialDiscoveryDone ? OffsetsSelector.earliest() : startingOffsetsSelector;
        increaseStartingOffsets.putAll(
                newQueueSelector.getMessageQueueOffsets(unseenQueues, offsetsRetriever));
        Map<MessageQueue, Long> increaseStoppingOffsets =
                stoppingOffsetsSelector.getMessageQueueOffsets(increaseSet, offsetsRetriever);

        Set<RocketMQSourceSplit> increaseSplitSet =
                increaseSet.stream()
                        .map(
                                mq -> {
                                    long startingOffset = increaseStartingOffsets.get(mq);
                                    long stoppingOffset =
                                            increaseStoppingOffsets.getOrDefault(
                                                    mq, RocketMQSourceSplit.NO_STOPPING_OFFSET);
                                    return new RocketMQSourceSplit(
                                            mq, startingOffset, stoppingOffset);
                                })
                        .collect(Collectors.toSet());

        Set<RocketMQSourceSplit> decreaseSplitSet =
                decreaseSet.stream()
                        .map(
                                mq -> {
                                    long offset = checkedOffsets.getOrDefault(mq, 0L);
                                    return new RocketMQSourceSplit(mq, offset, offset, false);
                                })
                        .collect(Collectors.toSet());

        return new SourceSplitChangeResult(increaseSplitSet, decreaseSplitSet);
    }

    /**
     * Mark partition splits initialized by {@link
     * RocketMQSourceEnumerator#initializeSourceSplits(SourceChangeResult, boolean)} as pending and
     * try to assign pending splits to registered readers.
     *
     * <p>NOTE: This method should only be invoked in the coordinator executor thread.
     *
     * @param sourceSplitChangeResult Partition split changes
     * @param t Exception in worker thread
     */
    private void handleSplitChanges(SourceSplitChangeResult sourceSplitChangeResult, Throwable t) {
        try {
            if (t != null) {
                throw new FlinkRuntimeException("Failed to initialize partition splits due to ", t);
            }
            if (partitionDiscoveryIntervalMs <= 0) {
                log.info("Split changes, but dynamic partition discovery is disabled.");
            }
            // Apply the state changes on the coordinator thread (single writer).
            for (RocketMQSourceSplit split : sourceSplitChangeResult.getIncreaseSet()) {
                checkedOffsets.put(split.getMessageQueue(), split.getStartingOffset());
                // The re-added queues are tracked in checkedOffsets again.
                revokedQueueOffsets.remove(split.getMessageQueue());
            }
            for (RocketMQSourceSplit split : sourceSplitChangeResult.getDecreaseSet()) {
                MessageQueue mq = split.getMessageQueue();
                allocatedSet.remove(mq);
                Long lastCheckpointedOffset = checkedOffsets.remove(mq);
                if (lastCheckpointedOffset != null && lastCheckpointedOffset >= 0) {
                    revokedQueueOffsets.put(mq, lastCheckpointedOffset);
                }
                // A vanished queue may still be pending for an unregistered reader; drop it so
                // the reader is never handed a split for a queue that no longer exists. Its
                // initialized offset survives in revokedQueueOffsets for a later re-add.
                for (Set<RocketMQSourceSplit> pending : pendingSplitAssignmentMap.values()) {
                    pending.removeIf(s -> s.getMessageQueue().equals(mq));
                }
                for (Set<RocketMQSourceSplit> assigned : assignedMap.values()) {
                    assigned.removeIf(s -> s.getMessageQueue().equals(mq));
                }
            }
            this.calculateSplitAssignment(sourceSplitChangeResult);
            this.initialDiscoveryFinished = true;
            this.boundedDiscoveryFinished = boundedness == Boundedness.BOUNDED;
            this.sendSplitChangesToRemote(context.registeredReaders().keySet());
        } finally {
            splitInitInFlight = false;
        }
    }

    /** Calculate new split assignment according allocate strategy */
    private void calculateSplitAssignment(SourceSplitChangeResult sourceSplitChangeResult) {
        Map<Integer, Set<RocketMQSourceSplit>> newSourceSplitAllocateMap;

        // Preliminary calculation of distribution results
        {
            // Allocate valid queues
            if (sourceSplitChangeResult.decreaseSet != null
                    && !sourceSplitChangeResult.decreaseSet.isEmpty()) {
                partitionId = 0;

                // Re-load balancing
                Map<MessageQueue, RocketMQSourceSplit> allMQ = pendingAdditions();
                // Recompute all pending additions from one assignment plan, retaining finish
                // commands.
                pendingSplitAssignmentMap
                        .values()
                        .forEach(splits -> splits.removeIf(RocketMQSourceSplit::getIsIncrease));
                pendingSplitAssignmentMap.values().removeIf(Set::isEmpty);
                OffsetsSelector.MessageQueueOffsetsRetriever offsetsRetriever =
                        new InnerConsumerImpl.RemotingOffsetsRetrieverImpl(consumer);
                Map<MessageQueue, Long> stoppingOffsets =
                        stoppingOffsetsSelector.getMessageQueueOffsets(
                                allocatedSet.keySet(), offsetsRetriever);
                Set<MessageQueue> delete =
                        sourceSplitChangeResult.decreaseSet.stream()
                                .map(RocketMQSourceSplit::getMessageQueue)
                                .collect(Collectors.toSet());

                // Calculate all queue
                sourceSplitChangeResult.increaseSet.forEach(
                        split -> allMQ.put(split.getMessageQueue(), split));
                allocatedSet
                        .keySet()
                        .forEach(
                                mq -> {
                                    if (!delete.contains(mq)) {
                                        allMQ.put(
                                                mq,
                                                new RocketMQSourceSplit(
                                                        mq,
                                                        // A surviving queue normally has a reported
                                                        // offset; fall back to 0 to avoid an
                                                        // unboxing
                                                        // NPE if it has not been checkpointed yet.
                                                        checkedOffsets.getOrDefault(mq, 0L),
                                                        stoppingOffsets.getOrDefault(
                                                                mq,
                                                                RocketMQSourceSplit
                                                                        .NO_STOPPING_OFFSET)));
                                    }
                                });
                newSourceSplitAllocateMap =
                        this.allocateStrategy.allocate(
                                allMQ.values(), context.currentParallelism(), partitionId);

                // Update cache
                assignedMap.clear();
                for (Map.Entry entry : newSourceSplitAllocateMap.entrySet()) {
                    assignedMap.put(
                            (Integer) entry.getKey(),
                            ((Set<RocketMQSourceSplit>) entry.getValue())
                                    .stream()
                                            .map(RocketMQSourceSplit::clone)
                                            .collect(Collectors.toSet()));
                }
                partitionId = allMQ.size();
            } else {
                newSourceSplitAllocateMap =
                        allocateIncrementally(
                                sourceSplitChangeResult.getIncreaseSet(), partitionId);

                // Update cache
                newSourceSplitAllocateMap.forEach(
                        (k, v) ->
                                v.forEach(
                                        mq -> {
                                            Set<RocketMQSourceSplit> assigned =
                                                    assignedMap.computeIfAbsent(
                                                            k, r -> new HashSet<>());
                                            assigned.removeIf(
                                                    s ->
                                                            s.getMessageQueue()
                                                                    .equals(mq.getMessageQueue()));
                                            assigned.add(mq);
                                        }));
                partitionId += sourceSplitChangeResult.getIncreaseSet().size();
            }

            // Allocate deleted queues
            if (sourceSplitChangeResult.decreaseSet != null
                    && !sourceSplitChangeResult.decreaseSet.isEmpty()) {
                sourceSplitChangeResult.decreaseSet.forEach(
                        mq -> {
                            Integer previousOwner =
                                    reflectedQueueToTaskId.get(mq.getMessageQueue());
                            // A deleted queue with no recorded owner has nowhere to send a finish
                            // split; skip it instead of inserting a null key (unboxing NPE later).
                            if (previousOwner != null) {
                                newSourceSplitAllocateMap
                                        .computeIfAbsent(previousOwner, k -> new HashSet<>())
                                        .add(mq);
                            }
                            reflectedQueueToTaskId.remove(mq.getMessageQueue());
                        });
            }
        }

        {
            // Calculate the result after queue migration
            if (sourceSplitChangeResult.decreaseSet != null
                    && !sourceSplitChangeResult.decreaseSet.isEmpty()) {
                Map<Integer, Set<RocketMQSourceSplit>> migrationQueue = new HashMap<>();
                Map<Integer, Set<RocketMQSourceSplit>> noMigrationQueue = new HashMap<>();
                for (Map.Entry entry : newSourceSplitAllocateMap.entrySet()) {
                    int taskId = (int) entry.getKey();
                    Set<RocketMQSourceSplit> splits = (Set<RocketMQSourceSplit>) entry.getValue();
                    for (RocketMQSourceSplit split : splits) {
                        if (!split.getIsIncrease()) {
                            continue;
                        }
                        Integer previousOwner = reflectedQueueToTaskId.get(split.getMessageQueue());
                        // A newly discovered queue has no previous owner: it is a fresh
                        // assignment, not a migration. Skip instead of unboxing null.
                        if (previousOwner == null) {
                            continue;
                        }
                        if (taskId != previousOwner) {
                            migrationQueue
                                    .computeIfAbsent(previousOwner, k -> new HashSet<>())
                                    .add(
                                            new RocketMQSourceSplit(
                                                    split.getMessageQueue(),
                                                    split.getStartingOffset(),
                                                    split.getStoppingOffset(),
                                                    false));
                        } else {
                            noMigrationQueue
                                    .computeIfAbsent(taskId, k -> new HashSet<>())
                                    .add(split);
                        }
                    }
                }

                // finally result
                migrationQueue.forEach(
                        (taskId, splits) -> {
                            // The previous owner may hold no queue after rebalance and thus be
                            // absent from the map; create its entry to receive the finish splits.
                            newSourceSplitAllocateMap
                                    .computeIfAbsent(taskId, k -> new HashSet<>())
                                    .addAll(splits);
                        });
                noMigrationQueue.forEach(
                        (taskId, splits) -> {
                            newSourceSplitAllocateMap.get(taskId).removeAll(splits);
                        });
            }
        }

        enqueueAssignments(newSourceSplitAllocateMap);
    }

    private Map<Integer, Set<RocketMQSourceSplit>> allocateIncrementally(
            Collection<RocketMQSourceSplit> splits, int cursor) {
        int parallelism = context.currentParallelism();
        if (allocateStrategy instanceof AverageAllocateStrategy && !splits.isEmpty()) {
            return ((AverageAllocateStrategy) allocateStrategy)
                    .allocateWithCurrentLoad(splits, parallelism, cursor, assignedMap);
        }
        return allocateStrategy.allocate(splits, parallelism, cursor);
    }

    private void enqueueAssignments(Map<Integer, Set<RocketMQSourceSplit>> assignments) {
        for (Map.Entry<Integer, Set<RocketMQSourceSplit>> entry : assignments.entrySet()) {
            Set<RocketMQSourceSplit> pending =
                    this.pendingSplitAssignmentMap.computeIfAbsent(
                            entry.getKey(), r -> new HashSet<>());
            for (RocketMQSourceSplit split : entry.getValue()) {
                // One split per queue: split equality includes offsets, so plain addAll would
                // accumulate two splits for the same queue if it is ever re-initialized.
                pending.removeIf(s -> s.getMessageQueue().equals(split.getMessageQueue()));
                pending.add(split);
            }
        }
    }

    /** Queues whose splits are initialized but not yet handed to a registered reader. */
    private Set<MessageQueue> pendingQueues() {
        return pendingAdditions().keySet();
    }

    private Map<MessageQueue, RocketMQSourceSplit> pendingAdditions() {
        Map<MessageQueue, RocketMQSourceSplit> additions = new HashMap<>();
        for (Set<RocketMQSourceSplit> splits : pendingSplitAssignmentMap.values()) {
            for (RocketMQSourceSplit split : splits) {
                if (split.getIsIncrease()) {
                    additions.merge(
                            split.getMessageQueue(),
                            split,
                            (a, b) -> a.getStartingOffset() <= b.getStartingOffset() ? a : b);
                }
            }
        }
        return additions;
    }

    // This method should only be invoked in the coordinator executor thread.
    private void sendSplitChangesToRemote(Set<Integer> pendingReaders) {
        Map<Integer, List<RocketMQSourceSplit>> incrementalSplit = new ConcurrentHashMap<>();

        for (Integer pendingReader : pendingReaders) {
            if (!context.registeredReaders().containsKey(pendingReader)) {
                throw new IllegalStateException(
                        String.format(
                                "Reader %d is not registered to source coordinator",
                                pendingReader));
            }

            final Set<RocketMQSourceSplit> pendingAssignmentForReader =
                    this.pendingSplitAssignmentMap.remove(pendingReader);

            // Put pending assignment into incremental assignment
            if (pendingAssignmentForReader != null && !pendingAssignmentForReader.isEmpty()) {
                incrementalSplit
                        .computeIfAbsent(pendingReader, k -> new ArrayList<>())
                        .addAll(pendingAssignmentForReader);
                pendingAssignmentForReader.forEach(
                        split -> {
                            if (split.getIsIncrease()) {
                                this.allocatedSet.put(split.getMessageQueue(), (byte) 1);
                                reflectedQueueToTaskId.put(split.getMessageQueue(), pendingReader);
                            }
                        });
            }
        }

        // Assign pending splits to readers
        if (!incrementalSplit.isEmpty()) {
            log.info(
                    "Enumerator assigning split(s) to readers {}",
                    JSON.toJSONString(incrementalSplit));
            context.assignSplits(new SplitsAssignment<>(incrementalSplit));
        }

        if (boundedDiscoveryFinished) {
            pendingReaders.forEach(context::signalNoMoreSplits);
        }
    }

    private void handleInitAssignEvent(int taskId, SourceInitAssignEvent initAssignEvent) {
        if (this.initTask == null || this.initTask[taskId]) {
            return;
        }
        // sync assign result
        if (initAssignEvent.getSplits() != null && !initAssignEvent.getSplits().isEmpty()) {
            log.info(
                    "Received SourceInitAssignEvent from reader {} with {} splits.",
                    taskId,
                    initAssignEvent.getSplits().toString());
            initAssignEvent.getSplits().stream()
                    .filter(RocketMQSourceSplit::getIsIncrease)
                    .forEach(
                            split -> {
                                this.assignedMap
                                        .computeIfAbsent(taskId, r -> new HashSet<>())
                                        .add(split);
                                // Restored splits carry the checkpointed progress in
                                // startingOffset; stoppingOffset is -1 for unbounded streams and
                                // would corrupt later rebalance offsets.
                                MessageQueue queue = split.getMessageQueue();
                                this.checkedOffsets.put(queue, split.getStartingOffset());
                                this.initialDiscoveryFinished = true;
                                this.revokedQueueOffsets.remove(queue);
                                this.reflectedQueueToTaskId.put(queue, taskId);
                                this.allocatedSet.put(queue, (byte) 1);
                            });
        }
        this.initTask[taskId] = true;
        if (--remainingReaderReports == 0) {
            finishRestoringAssignments();
        }
    }

    private void finishRestoringAssignments() {
        boolean broadcast =
                AllocateStrategyFactory.STRATEGY_NAME_BROADCAST.equals(
                        allocateStrategy.getStrategyName());
        List<RocketMQSourceSplit> additions = new ArrayList<>();
        restoringState
                .getQueues()
                .forEach(
                        (queue, state) -> {
                            if (state.getStatus() == QueueStatus.PENDING
                                    && (broadcast || !allocatedSet.containsKey(queue))) {
                                additions.add(
                                        new RocketMQSourceSplit(
                                                queue,
                                                state.getStartingOffset(),
                                                state.getStoppingOffset()));
                                checkedOffsets.putIfAbsent(queue, state.getStartingOffset());
                            }
                        });
        restoringState = null;
        Map<Integer, Set<RocketMQSourceSplit>> reassigned =
                allocateIncrementally(additions, Math.max(0, partitionId - additions.size()));
        reassigned.forEach(
                (reader, splits) -> {
                    Set<RocketMQSourceSplit> assigned =
                            assignedMap.computeIfAbsent(reader, r -> new HashSet<>());
                    if (broadcast) {
                        // A broadcast queue can be pending for one reader but already restored on
                        // another.
                        Set<MessageQueue> owned =
                                assigned.stream()
                                        .map(RocketMQSourceSplit::getMessageQueue)
                                        .collect(Collectors.toSet());
                        splits.removeIf(split -> owned.contains(split.getMessageQueue()));
                    }
                    assigned.addAll(splits);
                });
        enqueueAssignments(reassigned);
        ServiceDiscoveryResult discovery = deferredDiscovery;
        deferredDiscovery = null;
        if (discovery != null) {
            handleSourceQueueChange(discovery, null);
        }
        if (boundedness != Boundedness.BOUNDED && !splitInitInFlight) {
            sendSplitChangesToRemote(context.registeredReaders().keySet());
        }
    }

    private void handleOffsetEvent(int taskId, SourceReportOffsetEvent sourceReportOffsetEvent) {
        // Update offset of message queue
        if (sourceReportOffsetEvent != null && sourceReportOffsetEvent.getCheckpoint() != -1) {
            log.info(
                    "Received SourceReportOffsetEvent from reader {} with offset {}",
                    taskId,
                    sourceReportOffsetEvent.getCheckpoint());
            MessageQueue mq =
                    new MessageQueue(
                            sourceReportOffsetEvent.getTopic(),
                            sourceReportOffsetEvent.getBroker(),
                            sourceReportOffsetEvent.getQueueId());
            this.checkedOffsets.put(mq, sourceReportOffsetEvent.getCheckpoint());
        }
    }

    private void notifyAssignResult() {
        // Runs on the scheduler thread; hop to the coordinator thread so that all state
        // access stays single-threaded.
        context.runInCoordinatorThread(
                () -> {
                    if (remainingReaderReports > 0 || assignedMap.isEmpty()) {
                        return;
                    }
                    for (Map.Entry<Integer, Set<RocketMQSourceSplit>> entry :
                            assignedMap.entrySet()) {
                        // assignedMap also holds splits pending for readers that have not
                        // registered yet; sending them an event fails the coordinator.
                        if (!context.registeredReaders().containsKey(entry.getKey())) {
                            continue;
                        }
                        SourceCheckEvent sourceCheckEvent = new SourceCheckEvent();
                        Map<MessageQueue, Tuple2<Long, Long>> assignedMq = new HashMap<>();

                        entry.getValue()
                                .forEach(
                                        split -> {
                                            assignedMq.put(
                                                    split.getMessageQueue(),
                                                    new Tuple2<>(
                                                            split.getStartingOffset(),
                                                            split.getStoppingOffset()));
                                        });
                        sourceCheckEvent.setAssignedMq(assignedMq);
                        context.sendEventToSourceReader(entry.getKey(), sourceCheckEvent);
                    }
                });
    }

    /** The queues discovered in one round plus the topics whose route fetch failed. */
    @VisibleForTesting
    static class ServiceDiscoveryResult {
        final Set<MessageQueue> queues;
        final Set<String> failedTopics;

        ServiceDiscoveryResult(Set<MessageQueue> queues, Set<String> failedTopics) {
            this.queues = queues;
            this.failedTopics = failedTopics;
        }
    }

    /** A container class to hold the newly added partitions and removed partitions. */
    @VisibleForTesting
    private static class SourceChangeResult {
        private final Set<MessageQueue> increaseSet;
        private final Set<MessageQueue> decreaseSet;

        public SourceChangeResult(Set<MessageQueue> increaseSet, Set<MessageQueue> decreaseSet) {
            this.increaseSet = increaseSet;
            this.decreaseSet = decreaseSet;
        }

        public Set<MessageQueue> getIncreaseSet() {
            return increaseSet;
        }

        public Set<MessageQueue> getDecreaseSet() {
            return decreaseSet;
        }

        public boolean isEmpty() {
            return increaseSet.isEmpty() && decreaseSet.isEmpty();
        }
    }

    @VisibleForTesting
    public static class SourceSplitChangeResult {

        private final Set<RocketMQSourceSplit> increaseSet;
        private final Set<RocketMQSourceSplit> decreaseSet;

        private SourceSplitChangeResult(Set<RocketMQSourceSplit> increaseSet) {
            this.increaseSet = Collections.unmodifiableSet(increaseSet);
            this.decreaseSet = new HashSet<>();
        }

        private SourceSplitChangeResult(
                Set<RocketMQSourceSplit> increaseSet, Set<RocketMQSourceSplit> decreaseSet) {
            this.increaseSet = Collections.unmodifiableSet(increaseSet);
            this.decreaseSet = Collections.unmodifiableSet(decreaseSet);
        }

        public Set<RocketMQSourceSplit> getIncreaseSet() {
            return increaseSet;
        }

        public Set<RocketMQSourceSplit> getDecreaseSet() {
            return decreaseSet;
        }
    }

    @VisibleForTesting
    private SourceChangeResult getSourceChangeResult(
            Set<MessageQueue> latestSet, Set<String> failedTopics) {
        // Discovered-but-unassigned queues keep their first-initialized starting offset;
        // re-resolving them with the configured selector would advance the start past messages
        // produced while waiting for a reader to register.
        Set<MessageQueue> knownQueues = new HashSet<>(this.allocatedSet.keySet());
        knownQueues.addAll(pendingQueues());
        Set<MessageQueue> currentSet = Collections.unmodifiableSet(knownQueues);
        Set<MessageQueue> increaseSet = new HashSet<>(latestSet);
        increaseSet.removeAll(currentSet);
        Set<MessageQueue> decreaseSet = new HashSet<>(currentSet);
        decreaseSet.removeAll(latestSet);
        // A failed route fetch is no evidence that the topic's queues are gone: keep them
        // allocated until a successful fetch shows they are really absent.
        decreaseSet.removeIf(mq -> failedTopics.contains(mq.getTopic()));

        SourceChangeResult changeResult = new SourceChangeResult(increaseSet, decreaseSet);

        // Current topic route is same as before
        if (changeResult.isEmpty()) {
            log.info(
                    "Request topic route for service discovery, current allocated queues size={}",
                    currentSet.size());
        } else {
            log.info(
                    "Request topic route for service discovery, current allocated queues size: {}. "
                            + "Changed details, current={}, latest={}, increase={}, decrease={}",
                    currentSet.size(),
                    currentSet,
                    latestSet,
                    increaseSet,
                    decreaseSet);
        }
        return changeResult;
    }
}
