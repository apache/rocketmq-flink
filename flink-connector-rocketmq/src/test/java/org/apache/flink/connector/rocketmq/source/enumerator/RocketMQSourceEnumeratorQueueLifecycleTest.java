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

import org.apache.flink.api.connector.source.Boundedness;
import org.apache.flink.api.connector.source.ReaderInfo;
import org.apache.flink.api.connector.source.SourceEvent;
import org.apache.flink.api.connector.source.SplitEnumeratorContext;
import org.apache.flink.api.connector.source.SplitsAssignment;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.rocketmq.common.event.SourceCheckEvent;
import org.apache.flink.connector.rocketmq.common.event.SourceInitAssignEvent;
import org.apache.flink.connector.rocketmq.source.InnerConsumer;
import org.apache.flink.connector.rocketmq.source.RocketMQSourceOptions;
import org.apache.flink.connector.rocketmq.source.enumerator.RocketMQSourceEnumState.QueueState;
import org.apache.flink.connector.rocketmq.source.enumerator.allocate.ConsistentHashAllocateStrategy;
import org.apache.flink.connector.rocketmq.source.enumerator.offset.OffsetsSelector;
import org.apache.flink.connector.rocketmq.source.split.RocketMQSourceSplit;

import org.apache.rocketmq.common.message.MessageQueue;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.InOrder;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.function.BiConsumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** Regression tests for remoting queue discovery, assignment, and offset recovery. */
class RocketMQSourceEnumeratorQueueLifecycleTest extends RocketMQSourceEnumeratorTestBase {

    private String topic;
    private Map<Integer, ReaderInfo> readers;
    private List<SplitsAssignment<RocketMQSourceSplit>> assignments;
    private final List<Tuple2<Integer, SourceEvent>> sentEvents = new ArrayList<>();
    private final Map<MessageQueue, Long> maxOffsets = new HashMap<>();
    private final Map<MessageQueue, Long> minOffsets = new HashMap<>();
    private final Set<MessageQueue> route = new HashSet<>();
    private InnerConsumer consumer;

    private MessageQueue mq(int queueId) {
        return new MessageQueue(topic, BROKER, queueId);
    }

    /**
     * Picks a topic whose consistent-hash owners for queues 0..parallelism-1 form a bijection onto
     * the subtasks (mirrors the reported 4-queue / 4-subtask job), then builds the strict context,
     * the route and a latest-style offset fixture (tail = 1 per queue).
     */
    private SplitEnumeratorContext<RocketMQSourceSplit> fixture(int parallelism, int registered) {
        ConsistentHashAllocateStrategy strategy = new ConsistentHashAllocateStrategy();
        for (int candidate = 0; candidate < 10000 && topic == null; candidate++) {
            String t = "repro-t" + candidate;
            Set<RocketMQSourceSplit> probe = new HashSet<>();
            for (int i = 0; i < parallelism; i++) {
                probe.add(
                        new RocketMQSourceSplit(
                                new MessageQueue(t, BROKER, i),
                                0L,
                                RocketMQSourceSplit.NO_STOPPING_OFFSET));
            }
            Map<Integer, Set<RocketMQSourceSplit>> alloc = strategy.allocate(probe, parallelism);
            if (alloc.size() == parallelism
                    && alloc.values().stream().allMatch(s -> s.size() == 1)) {
                topic = t;
            }
        }
        assertThat(topic).as("bijective hash topic found").isNotNull();
        return fixture(parallelism, registered, topic);
    }

    private SplitEnumeratorContext<RocketMQSourceSplit> fixture(
            int parallelism, int registered, String fixtureTopic) {
        topic = fixtureTopic;
        SplitEnumeratorContext<RocketMQSourceSplit> ctx = strictContext(parallelism);
        for (int i = 0; i < registered; i++) {
            readers.put(i, null);
        }
        route.clear();
        maxOffsets.clear();
        minOffsets.clear();
        for (int i = 0; i < parallelism; i++) {
            route.add(mq(i));
            maxOffsets.put(mq(i), 1L);
            minOffsets.put(mq(i), 0L);
        }
        consumer = mockConsumer();
        return ctx;
    }

    /**
     * Context double with Flink's real guards: sendEventToSourceReader rejects unregistered
     * subtasks with the exact SourceCoordinatorContext message; callAsync runs worker + callback
     * synchronously; runInCoordinatorThread runs inline (an uncaught throw therefore propagates to
     * the coordinator uncaught-exception handler, i.e. job failover, as in production).
     */
    @SuppressWarnings("unchecked")
    private SplitEnumeratorContext<RocketMQSourceSplit> strictContext(int parallelism) {
        SplitEnumeratorContext<RocketMQSourceSplit> ctx = mock(SplitEnumeratorContext.class);
        readers = new HashMap<>();
        assignments = new ArrayList<>();
        sentEvents.clear();
        when(ctx.currentParallelism()).thenReturn(parallelism);
        when(ctx.registeredReaders()).thenReturn(readers);
        doAnswer(
                        inv -> {
                            int subtask = inv.getArgument(0);
                            if (!readers.containsKey(subtask)) {
                                throw new IllegalStateException(
                                        String.format(
                                                "Subtask %s is not ready yet to receive events.",
                                                subtask));
                            }
                            sentEvents.add(Tuple2.of(subtask, inv.getArgument(1)));
                            return null;
                        })
                .when(ctx)
                .sendEventToSourceReader(anyInt(), any(SourceEvent.class));
        doAnswer(
                        inv -> {
                            ((Runnable) inv.getArgument(0)).run();
                            return null;
                        })
                .when(ctx)
                .runInCoordinatorThread(any(Runnable.class));
        doAnswer(
                        inv -> {
                            Callable<Object> callable = inv.getArgument(0);
                            BiConsumer<Object, Throwable> handler = inv.getArgument(1);
                            try {
                                handler.accept(callable.call(), null);
                            } catch (Throwable t) {
                                handler.accept(null, t);
                            }
                            return null;
                        })
                .when(ctx)
                .callAsync(any(Callable.class), any(BiConsumer.class));
        doAnswer(
                        inv -> {
                            assignments.add(inv.getArgument(0));
                            return null;
                        })
                .when(ctx)
                .assignSplits(any(SplitsAssignment.class));
        return ctx;
    }

    private InnerConsumer mockConsumer() {
        InnerConsumer c = mock(InnerConsumer.class);
        when(c.fetchMessageQueues(anyString()))
                .thenAnswer(inv -> CompletableFuture.completedFuture(new HashSet<>(route)));
        when(c.seekMaxOffset(any(MessageQueue.class)))
                .thenAnswer(
                        inv ->
                                CompletableFuture.completedFuture(
                                        maxOffsets.getOrDefault(inv.getArgument(0), 0L)));
        when(c.seekMinOffset(any(MessageQueue.class)))
                .thenAnswer(
                        inv ->
                                CompletableFuture.completedFuture(
                                        minOffsets.getOrDefault(inv.getArgument(0), 0L)));
        return c;
    }

    private RocketMQSourceEnumerator enumerator(
            SplitEnumeratorContext<RocketMQSourceSplit> ctx, Set<MessageQueue> restoredAssignment) {
        Configuration cfg = new Configuration();
        cfg.set(RocketMQSourceOptions.TOPIC, topic);
        return new RocketMQSourceEnumerator(
                OffsetsSelector.latest(),
                emptyStoppingSelector(),
                Boundedness.CONTINUOUS_UNBOUNDED,
                cfg,
                ctx,
                restoredAssignment);
    }

    private RocketMQSourceEnumerator restoredEnumerator(
            SplitEnumeratorContext<RocketMQSourceSplit> ctx, RocketMQSourceEnumState state) {
        Configuration cfg = new Configuration();
        cfg.set(RocketMQSourceOptions.TOPIC, topic);
        return new RocketMQSourceEnumerator(
                OffsetsSelector.latest(),
                emptyStoppingSelector(),
                Boundedness.CONTINUOUS_UNBOUNDED,
                cfg,
                ctx,
                state);
    }

    private void discover(RocketMQSourceEnumerator e) throws Exception {
        Method request =
                RocketMQSourceEnumerator.class.getDeclaredMethod("requestServiceDiscovery");
        request.setAccessible(true);
        handleSourceQueueChange(
                e, (RocketMQSourceEnumerator.ServiceDiscoveryResult) request.invoke(e));
    }

    private void notifyAssignResult(RocketMQSourceEnumerator e) throws Exception {
        Method m = RocketMQSourceEnumerator.class.getDeclaredMethod("notifyAssignResult");
        m.setAccessible(true);
        try {
            m.invoke(e);
        } catch (InvocationTargetException ite) {
            Throwable cause = ite.getCause();
            if (cause instanceof RuntimeException) {
                throw (RuntimeException) cause;
            }
            throw ite;
        }
    }

    private List<RocketMQSourceSplit> allAssignedSplits() {
        List<RocketMQSourceSplit> all = new ArrayList<>();
        assignments.forEach(a -> a.assignment().values().forEach(all::addAll));
        return all;
    }

    private RocketMQSourceSplit assignedSplitFor(MessageQueue queue) {
        return allAssignedSplits().stream()
                .filter(s -> s.getMessageQueue().equals(queue))
                .reduce((first, second) -> second)
                .orElseThrow(() -> new AssertionError("No split assigned for " + queue));
    }

    /**
     * Problem 1 (fixed): the 30s notifyAssignResult must skip subtasks that own a pending queue but
     * have not registered; only registered readers receive the SourceCheckEvent and the pending
     * assignment stays intact.
     */
    @Test
    void periodicCheckEventSkipsUnreadyReaderTest() throws Exception {
        SplitEnumeratorContext<RocketMQSourceSplit> ctx = fixture(4, 3);
        RocketMQSourceEnumerator e = enumerator(ctx, new HashSet<>());
        setConsumer(e, consumer);

        discover(e);

        assertThat(allocatedSet(e)).hasSize(3);
        assertThat(pendingAssignment(e)).containsKey(3);
        assertThat(pendingAssignment(e).get(3)).hasSize(1);

        notifyAssignResult(e);

        assertThat(sentEvents).isNotEmpty();
        assertThat(sentEvents).allMatch(se -> se.f0 != 3);
        assertThat(sentEvents).allMatch(se -> se.f1 instanceof SourceCheckEvent);
        assertThat(pendingAssignment(e).get(3)).hasSize(1);
    }

    /**
     * Problem 2 (fixed): a discovered-but-unassigned queue is excluded from later discovery rounds,
     * so its first-initialized starting offset survives messages produced while it waits for a
     * reader; the late-registering reader receives exactly one split at the original offset.
     */
    @Test
    void pendingQueueKeepsFirstDiscoveredOffsetTest() throws Exception {
        SplitEnumeratorContext<RocketMQSourceSplit> ctx = fixture(4, 3);
        RocketMQSourceEnumerator e = enumerator(ctx, new HashSet<>());
        setConsumer(e, consumer);

        discover(e);
        RocketMQSourceSplit first = pendingAssignment(e).get(3).iterator().next();
        MessageQueue pending = first.getMessageQueue();
        assertThat(first.getStartingOffset()).isEqualTo(1L);

        maxOffsets.put(pending, 2L);
        discover(e);

        Set<RocketMQSourceSplit> pendingNow = pendingAssignment(e).get(3);
        assertThat(pendingNow).hasSize(1);
        assertThat(pendingNow.iterator().next().getStartingOffset()).isEqualTo(1L);
        assertThat(checkedOffsets(e).get(pending)).isEqualTo(1L);

        readers.put(3, null);
        e.addReader(3);

        assertThat(assignments.get(assignments.size() - 1).assignment().get(3))
                .hasSize(1)
                .allMatch(s -> s.getStartingOffset() == 1L);
    }

    @Test
    void vanishedPendingQueueIsRevokedWithoutOffsetLookupTest() throws Exception {
        SplitEnumeratorContext<RocketMQSourceSplit> ctx = fixture(2, 1);
        Configuration cfg = new Configuration();
        cfg.set(RocketMQSourceOptions.TOPIC, topic);
        RocketMQSourceEnumerator e =
                new RocketMQSourceEnumerator(
                        OffsetsSelector.earliest(),
                        OffsetsSelector.latest(),
                        Boundedness.CONTINUOUS_UNBOUNDED,
                        cfg,
                        ctx);
        setConsumer(e, consumer);
        route.forEach(
                queue -> {
                    minOffsets.put(queue, 7L);
                    maxOffsets.put(queue, 17L);
                });
        discover(e);

        MessageQueue vanished = pendingAssignment(e).get(1).iterator().next().getMessageQueue();
        assertThat(e.snapshotState(1L).getQueues())
                .containsEntry(vanished, QueueState.pending(7L, 17L));
        route.remove(vanished);
        assertThat(route).hasSize(1);
        CompletableFuture<Long> failure =
                CompletableFuture.failedFuture(new IllegalStateException("queue no longer exists"));
        doReturn(failure).when(consumer).seekMinOffset(vanished);
        doReturn(failure).when(consumer).seekMaxOffset(vanished);
        clearInvocations(consumer);

        assertThatCode(() -> discover(e)).doesNotThrowAnyException();

        verify(consumer).fetchMessageQueues(topic);
        verify(consumer, never()).seekMinOffset(vanished);
        verify(consumer, never()).seekMaxOffset(vanished);
        assertThat(pendingSplits(e)).isEmpty();
        assertThat(allocatedSet(e)).containsExactlyElementsOf(route);
        assertThat(roundTrip(e.snapshotState(2L)).getQueues())
                .containsEntry(vanished, QueueState.revoked(7L));
    }

    /**
     * Problem 3 (fixed): startup still honors the configured latest selector, but a queue added at
     * runtime starts at earliest (0) even though the tail is already 7, so messages produced during
     * scale-out are not skipped — matching Kafka/MQTT new-partition semantics.
     */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void runtimeAddedQueueStartsAtEarliestTest(boolean useLegacyConstructor) throws Exception {
        SplitEnumeratorContext<RocketMQSourceSplit> ctx = fixture(4, 4);
        Configuration cfg = new Configuration();
        cfg.set(RocketMQSourceOptions.TOPIC, topic);
        RocketMQSourceEnumerator e =
                useLegacyConstructor
                        ? enumerator(ctx, Collections.emptySet())
                        : new RocketMQSourceEnumerator(
                                OffsetsSelector.latest(),
                                emptyStoppingSelector(),
                                Boundedness.CONTINUOUS_UNBOUNDED,
                                cfg,
                                ctx);
        setConsumer(e, consumer);
        route.forEach(q -> maxOffsets.put(q, 10L));

        discover(e);
        assertThat(pendingAssignment(e)).isEmpty();
        assertThat(assignedSplitFor(mq(0)).getStartingOffset()).isEqualTo(10L);

        MessageQueue added = mq(4);
        route.add(added);
        maxOffsets.put(added, 7L);
        minOffsets.put(added, 0L);
        discover(e);

        assertThat(assignedSplitFor(added).getStartingOffset()).isEqualTo(0L);
    }

    @Test
    void checkpointStatePreservesPendingQueuesAndOffsetsTest() throws Exception {
        SplitEnumeratorContext<RocketMQSourceSplit> ctx = fixture(4, 3);
        RocketMQSourceEnumerator e = enumerator(ctx, new HashSet<>());
        setConsumer(e, consumer);

        discover(e);
        MessageQueue pending = pendingAssignment(e).get(3).iterator().next().getMessageQueue();

        RocketMQSourceEnumState restored = roundTrip(e.snapshotState(1L));
        assertThat(restored.getQueues())
                .hasSize(4)
                .containsEntry(pending, QueueState.pending(1L, -1L));
        allocatedSet(e)
                .forEach(
                        queue ->
                                assertThat(restored.getQueues())
                                        .containsEntry(queue, QueueState.assigned()));
        assertThat(restored.getAllocationCursor())
                .isEqualTo(RocketMQSourceEnumState.NO_ALLOCATION_CURSOR);
        assertThat(restored.isInitialDiscoveryFinished()).isTrue();
    }

    /** Version 0 snapshots (queue identities only) must still deserialize. */
    @Test
    void legacyV0StateStillDeserializesTest() throws Exception {
        java.io.ByteArrayOutputStream baos = new java.io.ByteArrayOutputStream();
        java.io.DataOutputStream out = new java.io.DataOutputStream(baos);
        out.writeInt(1);
        out.writeUTF(BROKER);
        out.writeUTF(TOPIC);
        out.writeInt(0);
        out.flush();

        RocketMQSourceEnumStateSerializer serializer = new RocketMQSourceEnumStateSerializer();
        RocketMQSourceEnumState state = serializer.deserialize(0, baos.toByteArray());

        assertThat(state.getQueues())
                .isEqualTo(
                        Collections.singletonMap(
                                new MessageQueue(TOPIC, BROKER, 0), QueueState.assigned()));
        assertThat(state.isInitialDiscoveryFinished()).isTrue();
    }

    @Test
    void emptyLegacyV0RestoreKeepsReaderOffsetTest() throws Exception {
        SplitEnumeratorContext<RocketMQSourceSplit> ctx = fixture(1, 1);
        RocketMQSourceEnumState state =
                new RocketMQSourceEnumStateSerializer().deserialize(0, new byte[4]);
        RocketMQSourceEnumerator restored = restoredEnumerator(ctx, state);
        setConsumer(restored, consumer);
        MessageQueue existing = mq(0);
        maxOffsets.put(existing, 100L);

        discover(restored);
        assertThat(assignments).isEmpty();
        reportRestoredSplits(restored, 0, new RocketMQSourceSplit(existing, 17L, -1L));

        assertThat(checkedOffsets(restored)).containsEntry(existing, 17L);
        assertThat(assignments).isEmpty();
        verify(consumer, never()).seekMaxOffset(existing);

        MessageQueue added = mq(1);
        route.add(added);
        minOffsets.put(added, 4L);
        maxOffsets.put(added, 100L);
        discover(restored);

        assertThat(allAssignedSplits())
                .extracting(RocketMQSourceSplit::getMessageQueue)
                .containsExactly(added);
        assertThat(assignedSplitFor(added).getStartingOffset()).isEqualTo(4L);
        assertThat(checkedOffsets(restored)).containsEntry(existing, 17L);
    }

    @Test
    void sameParallelismRestoreUsesReaderProgressTest() throws Exception {
        SplitEnumeratorContext<RocketMQSourceSplit> ctx = fixture(4, 4);
        RocketMQSourceEnumerator e = enumerator(ctx, new HashSet<>());
        setConsumer(e, consumer);
        discover(e);
        checkedOffsets(e).put(mq(0), 2L);
        checkedOffsets(e).put(mq(3), 1L);
        Map<MessageQueue, Integer> owners = reflectedQueueToTaskId(e);
        RocketMQSourceEnumState state = roundTrip(e.snapshotState(1L));

        route.forEach(q -> maxOffsets.put(q, 10L));
        SplitEnumeratorContext<RocketMQSourceSplit> ctx2 = strictContext(4);
        for (int i = 0; i < 4; i++) {
            readers.put(i, null);
        }
        RocketMQSourceEnumerator e2 = restoredEnumerator(ctx2, state);
        setConsumer(e2, consumer);

        assertThat(checkedOffsets(e2)).isEmpty();
        assertThat(initTask(e2)).containsOnly(false);
        discover(e2);
        assertThat(assignments).isEmpty();
        Map<MessageQueue, Long> readerOffsets = new HashMap<>();
        readerOffsets.put(mq(0), 5L);
        readerOffsets.put(mq(3), 3L);
        reportAssignedReaders(e2, 4, owners, readerOffsets);
        assertThat(checkedOffsets(e2).get(mq(0))).isEqualTo(5L);
        assertThat(checkedOffsets(e2).get(mq(3))).isEqualTo(3L);
        assertThat(assignments).isEmpty();

        route.remove(mq(3));
        discover(e2);
        assertThat(revokedQueueOffsets(e2).get(mq(3))).isEqualTo(3L);
        route.add(mq(3));
        discover(e2);
        assertThat(assignedSplitFor(mq(3)).getStartingOffset()).isEqualTo(3L);

        SourceInitAssignEvent report = new SourceInitAssignEvent();
        report.setSplits(
                Collections.singletonList(
                        new RocketMQSourceSplit(
                                mq(0), 99L, RocketMQSourceSplit.NO_STOPPING_OFFSET)));
        e2.handleSourceEvent(0, report);
        assertThat(checkedOffsets(e2).get(mq(0))).isEqualTo(5L);
    }

    /**
     * Version 0 restore keeps the legacy reader-report flow, and the report now writes the
     * checkpointed progress (startingOffset) instead of the stopping offset (-1 for unbounded
     * streams), which previously corrupted rebalance offsets.
     */
    @Test
    void legacyV0RestoreRebuildsFromReaderReportsTest() throws Exception {
        SplitEnumeratorContext<RocketMQSourceSplit> ctx = fixture(4, 4);
        RocketMQSourceEnumerator e = enumerator(ctx, queues(mq(0), mq(1), mq(2), mq(3)));
        setConsumer(e, consumer);
        assertThat(initTask(e)).containsOnly(false);

        SourceInitAssignEvent report = new SourceInitAssignEvent();
        report.setSplits(
                Collections.singletonList(
                        new RocketMQSourceSplit(
                                mq(0), 5L, RocketMQSourceSplit.NO_STOPPING_OFFSET)));
        e.handleSourceEvent(0, report);

        assertThat(checkedOffsets(e).get(mq(0))).isEqualTo(5L);
        assertThat(initTask(e)[0]).isTrue();

        MessageQueue newQueue = mq(4);
        route.add(newQueue);
        maxOffsets.put(newQueue, 100L);
        discover(e);
        assertThat(assignments).isEmpty();
        for (int i = 1; i < 4; i++) {
            reportRestoredSplits(e, i, new RocketMQSourceSplit(mq(i), 6L, -1L));
        }
        assertThat(allAssignedSplits()).hasSize(1);
        assertThat(assignedSplitFor(newQueue).getStartingOffset()).isZero();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void boundedRestoreSignalsAllReadersAfterDiscoveryAndPendingAssignmentTest(
            boolean discoverBeforeLastReport) throws Exception {
        SplitEnumeratorContext<RocketMQSourceSplit> ctx = fixture(3, 3, "A");
        route.remove(mq(2));
        route.forEach(queue -> maxOffsets.put(queue, 50L));
        RocketMQSourceEnumState state =
                new RocketMQSourceEnumState(
                        Map.of(mq(0), QueueState.assigned(), mq(1), QueueState.pending(4L, 50L)),
                        true,
                        RocketMQSourceEnumState.NO_ALLOCATION_CURSOR);
        Configuration cfg = new Configuration();
        cfg.set(RocketMQSourceOptions.TOPIC, topic);
        assertThat(cfg.get(RocketMQSourceOptions.PARTITION_DISCOVERY_INTERVAL_MS)).isPositive();
        RocketMQSourceEnumerator restored =
                new RocketMQSourceEnumerator(
                        OffsetsSelector.latest(),
                        OffsetsSelector.latest(),
                        Boundedness.BOUNDED,
                        cfg,
                        ctx,
                        state);
        setConsumer(restored, consumer);
        for (int reader = 0; reader < 3; reader++) {
            restored.addReader(reader);
        }
        reportRestoredSplits(restored, 0, new RocketMQSourceSplit(mq(0), 5L, 50L));
        reportRestoredSplits(restored, 1);
        if (discoverBeforeLastReport) {
            discover(restored);
        }
        assertThat(assignments).isEmpty();
        verify(ctx, never()).signalNoMoreSplits(anyInt());

        reportRestoredSplits(restored, 2);
        if (!discoverBeforeLastReport) {
            verify(ctx, never()).signalNoMoreSplits(anyInt());
            discover(restored);
        }

        verify(consumer).fetchMessageQueues(topic);
        assertThat(assignments).hasSize(1);
        assertThat(allAssignedSplits())
                .extracting(RocketMQSourceSplit::getMessageQueue)
                .containsExactly(mq(1));
        assertThat(assignedSplitFor(mq(1)).getStartingOffset()).isEqualTo(4L);
        assertThat(checkedOffsets(restored)).containsEntry(mq(0), 5L);
        InOrder order = inOrder(ctx);
        order.verify(ctx).assignSplits(any());
        order.verify(ctx, times(3)).signalNoMoreSplits(anyInt());
        verify(ctx).signalNoMoreSplits(0);
        verify(ctx).signalNoMoreSplits(1);
        verify(ctx).signalNoMoreSplits(2);
    }

    @Test
    void rescaleKeepsFlinkReaderAssignmentsAndRedistributesPendingSplitsTest() throws Exception {
        SplitEnumeratorContext<RocketMQSourceSplit> ctx = fixture(4, 3);
        RocketMQSourceEnumerator e = enumerator(ctx, new HashSet<>());
        setConsumer(e, consumer);
        discover(e);
        RocketMQSourceEnumState state = roundTrip(e.snapshotState(1L));
        MessageQueue pending = pendingAssignment(e).get(3).iterator().next().getMessageQueue();
        List<MessageQueue> assigned = new ArrayList<>(allocatedSet(e));

        SplitEnumeratorContext<RocketMQSourceSplit> rescaledContext = strictContext(2);
        readers.put(0, null);
        readers.put(1, null);
        RocketMQSourceEnumerator restored = restoredEnumerator(rescaledContext, state);
        setConsumer(restored, consumer);
        discover(restored);
        reportRestoredSplits(
                restored,
                0,
                new RocketMQSourceSplit(assigned.get(0), 12L, -1L),
                new RocketMQSourceSplit(assigned.get(1), 17L, -1L));
        notifyAssignResult(restored);
        assertThat(assignments).isEmpty();
        assertThat(sentEvents).isEmpty();
        assertThat(roundTrip(restored.snapshotState(2L)).getQueues()).isEqualTo(state.getQueues());

        reportRestoredSplits(restored, 1, new RocketMQSourceSplit(assigned.get(2), 21L, -1L));
        notifyAssignResult(restored);
        assertThat(allAssignedSplits()).hasSize(1);
        assertThat(assignedSplitFor(pending).getStartingOffset()).isEqualTo(1L);
        assertThat(checkedOffsets(restored)).containsEntry(assigned.get(1), 17L);
        assertThat(assignedByCheckEvent(0)).contains(assigned.get(0), assigned.get(1));
        assertThat(assignedByCheckEvent(1)).contains(assigned.get(2));
    }

    @Test
    void rebalanceKeepsPendingQueueInReaderReconciliationTest() throws Exception {
        SplitEnumeratorContext<RocketMQSourceSplit> ctx = fixture(4, 3);
        RocketMQSourceEnumerator e = enumerator(ctx, new HashSet<>());
        setConsumer(e, consumer);
        discover(e);
        MessageQueue pending = pendingAssignment(e).get(3).iterator().next().getMessageQueue();
        MessageQueue removed = allocatedSet(e).iterator().next();
        route.remove(removed);
        maxOffsets.put(pending, 100L);
        discover(e);
        readers.put(3, null);
        e.addReader(3);
        notifyAssignResult(e);
        assertThat(assignedByCheckEvent(3)).contains(pending);
        assertThat(assignedSplitFor(pending).getStartingOffset()).isEqualTo(1L);
    }

    @Test
    void reappearingQueueResumesFromPersistedRevocationOffsetTest() throws Exception {
        SplitEnumeratorContext<RocketMQSourceSplit> ctx = fixture(4, 4);
        RocketMQSourceEnumerator e = enumerator(ctx, new HashSet<>());
        setConsumer(e, consumer);
        discover(e);
        MessageQueue removed = mq(0);
        checkedOffsets(e).put(removed, 17L);
        route.remove(removed);
        discover(e);

        RocketMQSourceEnumState state = roundTrip(e.snapshotState(1L));
        assertThat(state.getQueues()).containsEntry(removed, QueueState.revoked(17L));
        RocketMQSourceEnumerator restored = restoredEnumerator(ctx, state);
        setConsumer(restored, consumer);
        maxOffsets.put(removed, 100L);
        route.add(removed);
        discover(restored);
        Map<MessageQueue, Integer> owners = new HashMap<>(reflectedQueueToTaskId(e));
        owners.keySet().retainAll(allocatedSet(e));
        reportAssignedReaders(restored, 4, owners, Collections.emptyMap());
        assertThat(assignedSplitFor(removed).getStartingOffset()).isEqualTo(17L);
    }

    @Test
    void averageAllocationContinuesAtSavedPartitionCursorTest() throws Exception {
        SplitEnumeratorContext<RocketMQSourceSplit> ctx = fixture(2, 2);
        Configuration cfg = new Configuration();
        cfg.set(RocketMQSourceOptions.TOPIC, topic);
        cfg.set(RocketMQSourceOptions.ALLOCATE_MESSAGE_QUEUE_STRATEGY, "average");
        RocketMQSourceEnumerator e =
                new RocketMQSourceEnumerator(
                        OffsetsSelector.latest(),
                        emptyStoppingSelector(),
                        Boundedness.CONTINUOUS_UNBOUNDED,
                        cfg,
                        ctx);
        setConsumer(e, consumer);
        route.remove(mq(1));
        discover(e);
        RocketMQSourceEnumState state = roundTrip(e.snapshotState(1L));
        assertThat(state.getAllocationCursor()).isEqualTo(1);
        RocketMQSourceEnumerator restored =
                new RocketMQSourceEnumerator(
                        OffsetsSelector.latest(),
                        emptyStoppingSelector(),
                        Boundedness.CONTINUOUS_UNBOUNDED,
                        cfg,
                        ctx,
                        state);
        setConsumer(restored, consumer);
        route.add(mq(1));
        discover(restored);
        reportAssignedReaders(restored, 2, reflectedQueueToTaskId(e), Collections.emptyMap());
        Map<MessageQueue, Integer> owners = reflectedQueueToTaskId(restored);
        assertThat(owners.get(mq(1))).isNotNull().isNotEqualTo(owners.get(mq(0)));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void averageRescalePrefersLessLoadedReaderOverSavedCursorTest(boolean restorePending)
            throws Exception {
        // For topic A, the round-robin preference at cursor 3 with two readers is reader 0.
        SplitEnumeratorContext<RocketMQSourceSplit> ctx = fixture(3, 3, "A");
        Configuration cfg = new Configuration();
        cfg.set(RocketMQSourceOptions.TOPIC, topic);
        cfg.set(RocketMQSourceOptions.ALLOCATE_MESSAGE_QUEUE_STRATEGY, "average");
        RocketMQSourceEnumerator original =
                new RocketMQSourceEnumerator(
                        OffsetsSelector.latest(),
                        emptyStoppingSelector(),
                        Boundedness.CONTINUOUS_UNBOUNDED,
                        cfg,
                        ctx);
        setConsumer(original, consumer);
        discover(original);
        assertThat(reflectedQueueToTaskId(original).values()).containsExactlyInAnyOrder(0, 1, 2);

        MessageQueue added = mq(3);
        minOffsets.put(added, 4L);
        maxOffsets.put(added, 10L);
        if (restorePending) {
            // With equal loads at parallelism three, cursor 3 selects the now absent reader 2.
            readers.remove(2);
            route.add(added);
            discover(original);
            assertThat(pendingAssignment(original)).containsOnlyKeys(2);
        }
        RocketMQSourceEnumState state = roundTrip(original.snapshotState(1L));
        assertThat(state.getAllocationCursor()).isEqualTo(restorePending ? 4 : 3);

        SplitEnumeratorContext<RocketMQSourceSplit> rescaledContext = strictContext(2);
        readers.put(0, null);
        readers.put(1, null);
        RocketMQSourceEnumerator restored =
                new RocketMQSourceEnumerator(
                        OffsetsSelector.latest(),
                        emptyStoppingSelector(),
                        Boundedness.CONTINUOUS_UNBOUNDED,
                        cfg,
                        rescaledContext,
                        state);
        setConsumer(restored, consumer);
        discover(restored);
        Map<MessageQueue, Integer> restoredOwners = Map.of(mq(0), 0, mq(1), 0, mq(2), 1);
        reportAssignedReaders(restored, 2, restoredOwners, Collections.emptyMap());
        if (!restorePending) {
            assertThat(assignments).isEmpty();
            assertThat(restored.snapshotState(2L).getAllocationCursor()).isEqualTo(3);
            route.add(added);
            discover(restored);
        }

        assertThat(assignments).hasSize(1);
        assertThat(assignments.get(0).assignment()).containsOnlyKeys(1);
        assertThat(allAssignedSplits())
                .extracting(RocketMQSourceSplit::getMessageQueue)
                .containsExactly(added);
        assertThat(assignedSplitFor(added).getStartingOffset()).isEqualTo(4L);
        assertThat(reflectedQueueToTaskId(restored))
                .hasSize(4)
                .containsAllEntriesOf(restoredOwners)
                .containsEntry(added, 1);
        assertThat(restored.snapshotState(3L).getAllocationCursor()).isEqualTo(4);
    }

    @Test
    void broadcastRestoreSendsPendingQueueOnlyToReadersWithoutItTest() throws Exception {
        SplitEnumeratorContext<RocketMQSourceSplit> ctx = fixture(2, 1);
        Configuration cfg = new Configuration();
        cfg.set(RocketMQSourceOptions.TOPIC, topic);
        cfg.set(RocketMQSourceOptions.ALLOCATE_MESSAGE_QUEUE_STRATEGY, "broadcast");
        RocketMQSourceEnumerator e =
                new RocketMQSourceEnumerator(
                        OffsetsSelector.latest(),
                        emptyStoppingSelector(),
                        Boundedness.CONTINUOUS_UNBOUNDED,
                        cfg,
                        ctx);
        setConsumer(e, consumer);
        route.remove(mq(1));
        discover(e);
        RocketMQSourceEnumState state = roundTrip(e.snapshotState(1L));
        assertThat(state.getQueues()).containsEntry(mq(0), QueueState.pending(1L, -1L));

        SplitEnumeratorContext<RocketMQSourceSplit> restoredContext = strictContext(2);
        readers.put(0, null);
        readers.put(1, null);
        RocketMQSourceEnumerator restored =
                new RocketMQSourceEnumerator(
                        OffsetsSelector.latest(),
                        emptyStoppingSelector(),
                        Boundedness.CONTINUOUS_UNBOUNDED,
                        cfg,
                        restoredContext,
                        state);
        setConsumer(restored, consumer);
        discover(restored);
        reportRestoredSplits(restored, 0, new RocketMQSourceSplit(mq(0), 5L, -1L));
        reportRestoredSplits(restored, 1);

        assertThat(assignments).hasSize(1);
        assertThat(assignments.get(0).assignment()).containsOnlyKeys(1);
        assertThat(assignedSplitFor(mq(0)).getStartingOffset()).isEqualTo(1L);
    }

    private static void reportAssignedReaders(
            RocketMQSourceEnumerator e,
            int parallelism,
            Map<MessageQueue, Integer> owners,
            Map<MessageQueue, Long> offsets) {
        Map<Integer, List<RocketMQSourceSplit>> byReader = new HashMap<>();
        owners.forEach(
                (queue, reader) ->
                        byReader.computeIfAbsent(reader, ignored -> new ArrayList<>())
                                .add(
                                        new RocketMQSourceSplit(
                                                queue, offsets.getOrDefault(queue, 1L), -1L)));
        for (int reader = 0; reader < parallelism; reader++) {
            reportRestoredSplits(
                    e,
                    reader,
                    byReader.getOrDefault(reader, Collections.emptyList())
                            .toArray(new RocketMQSourceSplit[0]));
        }
    }

    private Set<MessageQueue> assignedByCheckEvent(int reader) {
        return sentEvents.stream()
                .filter(event -> event.f0 == reader)
                .map(event -> (SourceCheckEvent) event.f1)
                .findFirst()
                .orElseThrow()
                .getAssignedMq()
                .keySet();
    }

    private static void reportRestoredSplits(
            RocketMQSourceEnumerator e, int reader, RocketMQSourceSplit... splits) {
        SourceInitAssignEvent report = new SourceInitAssignEvent();
        report.setSplits(java.util.Arrays.asList(splits));
        e.handleSourceEvent(reader, report);
    }

    private static RocketMQSourceEnumState roundTrip(RocketMQSourceEnumState state)
            throws Exception {
        RocketMQSourceEnumStateSerializer serializer = new RocketMQSourceEnumStateSerializer();
        return serializer.deserialize(serializer.getVersion(), serializer.serialize(state));
    }
}
