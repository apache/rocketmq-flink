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
import org.apache.flink.api.connector.source.SplitEnumeratorContext;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.rocketmq.common.event.SourceInitAssignEvent;
import org.apache.flink.connector.rocketmq.source.RocketMQSourceOptions;
import org.apache.flink.connector.rocketmq.source.enumerator.offset.OffsetsSelector;
import org.apache.flink.connector.rocketmq.source.split.RocketMQSourceSplit;
import org.apache.flink.util.FlinkRuntimeException;

import org.apache.rocketmq.common.message.MessageQueue;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.function.BiConsumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

/**
 * Regression for the split-restoration deadlock (Aone #90240641): the split lock used to be
 * acquired by the async initializer on a worker thread and released by {@code handleSplitChanges}
 * on the coordinator thread. A {@code SourceInitAssignEvent} processed in between made the
 * coordinator spin forever on the non-interruptible lock, so the unlock callback and every
 * checkpoint/savepoint snapshot were stuck behind it.
 *
 * <p>These tests drive the real enumerator with the Flink {@code callAsync} threading contract: the
 * initializer callable runs on a worker thread, while the completion handler, reader source events
 * and {@code snapshotState} all run on the same single coordinator thread. Every coordinator-side
 * step is bounded by a timeout, so a reintroduced cross-thread lock fails the test instead of
 * hanging it.
 */
public class RocketMQSourceEnumeratorSplitInitConcurrencyTest
        extends RocketMQSourceEnumeratorTestBase {

    private static final MessageQueue Q0 = queue(0);
    private static final MessageQueue Q1 = queue(1);
    private static final long TIMEOUT_SECONDS = 10;

    private final ExecutorService coordinator = daemonExecutor("coordinator-thread");
    private final ExecutorService worker = daemonExecutor("async-initializer-worker");

    @AfterEach
    public void tearDown() {
        coordinator.shutdownNow();
        worker.shutdownNow();
    }

    @Test
    public void restoreInitEventDuringAsyncSplitInitDoesNotDeadlockTest() throws Exception {
        BlockingOffsetsSelector starting = new BlockingOffsetsSelector();
        RocketMQSourceEnumerator e = restoredEnumerator(starting);

        Future<Object> initialized =
                worker.submit(
                        () ->
                                initializeSourceSplits(
                                        e, sourceChangeResult(queues(Q0, Q1), queues())));
        assertThat(starting.started.await(TIMEOUT_SECONDS, TimeUnit.SECONDS)).isTrue();

        // Coordinator handles the restored reader's report while the initializer holds in offset
        // resolution; before the fix this spun forever on the split lock held by the worker.
        coordinator
                .submit(() -> e.handleSourceEvent(0, initAssignEvent(Q0, Q1)))
                .get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        assertThat(initTask(e)[0]).isTrue();

        starting.release.countDown();
        Object result = initialized.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        coordinator
                .submit(() -> handleSplitChangesUnchecked(e, result, null))
                .get(TIMEOUT_SECONDS, TimeUnit.SECONDS);

        assertThat(
                        coordinator
                                .submit(() -> e.snapshotState(1L))
                                .get(TIMEOUT_SECONDS, TimeUnit.SECONDS))
                .isNotNull();
        assertThat(allocatedSet(e)).contains(Q0, Q1);
    }

    @Test
    public void asyncSplitInitFailureKeepsCoordinatorResponsiveTest() throws Exception {
        BlockingOffsetsSelector starting = new BlockingOffsetsSelector();
        starting.fail = true;
        starting.release.countDown();
        RocketMQSourceEnumerator e = restoredEnumerator(starting);

        Object changeResult = sourceChangeResult(queues(Q0, Q1), queues());
        Throwable workerError =
                worker.submit(
                                () -> {
                                    try {
                                        initializeSourceSplits(e, changeResult);
                                        return null;
                                    } catch (RuntimeException ex) {
                                        return ex;
                                    }
                                })
                        .get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        assertThat(workerError).isNotNull();

        // callAsync delivers (null, throwable): the round fails but must not leak a lock/guard.
        Throwable handlerError =
                coordinator
                        .submit(
                                () -> {
                                    try {
                                        handleSplitChanges(e, null, workerError);
                                        return null;
                                    } catch (RuntimeException ex) {
                                        return ex;
                                    }
                                })
                        .get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        assertThat(handlerError).isInstanceOf(FlinkRuntimeException.class);
        assertThat(splitInitInFlight(e)).isFalse();

        coordinator
                .submit(() -> e.handleSourceEvent(0, initAssignEvent(Q0, Q1)))
                .get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        assertThat(
                        coordinator
                                .submit(() -> e.snapshotState(1L))
                                .get(TIMEOUT_SECONDS, TimeUnit.SECONDS))
                .isNotNull();

        starting.fail = false;
        Object retry = initializeSourceSplits(e, sourceChangeResult(queues(Q0, Q1), queues()));
        coordinator
                .submit(() -> handleSplitChangesUnchecked(e, retry, null))
                .get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        assertThat(allocatedSet(e)).contains(Q0, Q1);
    }

    @Test
    public void initEventBeforeSplitInitCompletesTest() throws Exception {
        BlockingOffsetsSelector starting = new BlockingOffsetsSelector();
        starting.release.countDown();
        RocketMQSourceEnumerator e = restoredEnumerator(starting);

        coordinator
                .submit(() -> e.handleSourceEvent(0, initAssignEvent(Q0, Q1)))
                .get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        Object result = initializeSourceSplits(e, sourceChangeResult(queues(Q0, Q1), queues()));
        coordinator
                .submit(() -> handleSplitChangesUnchecked(e, result, null))
                .get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        assertThat(
                        coordinator
                                .submit(() -> e.snapshotState(1L))
                                .get(TIMEOUT_SECONDS, TimeUnit.SECONDS))
                .isNotNull();
    }

    @Test
    @SuppressWarnings("unchecked")
    public void secondDiscoveryRoundSkippedWhileSplitInitInFlightTest() throws Exception {
        SplitEnumeratorContext<RocketMQSourceSplit> context = mockContext(2);
        BlockingOffsetsSelector starting = new BlockingOffsetsSelector();
        starting.release.countDown();
        RocketMQSourceEnumerator e = withRestoredAssignment(starting, context, queues());

        RocketMQSourceEnumerator.ServiceDiscoveryResult discovery =
                new RocketMQSourceEnumerator.ServiceDiscoveryResult(
                        queues(Q0, Q1), Collections.emptySet());
        handleSourceQueueChange(e, discovery);
        handleSourceQueueChange(e, discovery);
        // The second round must be skipped while the first callback has not been applied.
        verify(context, times(1)).callAsync(any(Callable.class), any(BiConsumer.class));

        org.mockito.ArgumentCaptor<Callable<Object>> callable =
                org.mockito.ArgumentCaptor.forClass(Callable.class);
        org.mockito.ArgumentCaptor<BiConsumer<Object, Throwable>> handler =
                org.mockito.ArgumentCaptor.forClass(BiConsumer.class);
        verify(context).callAsync(callable.capture(), handler.capture());
        handler.getValue().accept(callable.getValue().call(), null);
        assertThat(splitInitInFlight(e)).isFalse();

        // First round's queues are allocated now, so a new round needs a genuine change.
        handleSourceQueueChange(
                e,
                new RocketMQSourceEnumerator.ServiceDiscoveryResult(
                        queues(Q0, Q1, queue(2)), Collections.emptySet()));
        verify(context, times(2)).callAsync(any(Callable.class), any(BiConsumer.class));
    }

    // ---------- helpers local to the concurrency scenario ----------

    private RocketMQSourceEnumerator restoredEnumerator(OffsetsSelector starting) {
        // Non-empty restored assignment => initTask allocated, the restore-only race window.
        return withRestoredAssignment(starting, mockContext(2), queues(Q0, Q1));
    }

    private RocketMQSourceEnumerator withRestoredAssignment(
            OffsetsSelector starting,
            SplitEnumeratorContext<RocketMQSourceSplit> context,
            Set<MessageQueue> restoredAssignment) {
        Configuration cfg = new Configuration();
        cfg.set(RocketMQSourceOptions.TOPIC, TOPIC);
        return new RocketMQSourceEnumerator(
                starting,
                emptyStoppingSelector(),
                Boundedness.CONTINUOUS_UNBOUNDED,
                cfg,
                context,
                restoredAssignment);
    }

    private static void handleSplitChangesUnchecked(
            RocketMQSourceEnumerator e, Object result, Throwable t) {
        try {
            handleSplitChanges(e, result, t);
        } catch (Exception ex) {
            throw new RuntimeException(ex);
        }
    }

    private static SourceInitAssignEvent initAssignEvent(MessageQueue... qs) {
        SourceInitAssignEvent event = new SourceInitAssignEvent();
        List<RocketMQSourceSplit> ss = new ArrayList<>();
        for (MessageQueue q : qs) {
            ss.add(new RocketMQSourceSplit(q, 0L, Long.MAX_VALUE));
        }
        event.setSplits(ss);
        return event;
    }

    private static ExecutorService daemonExecutor(String name) {
        return Executors.newSingleThreadExecutor(
                r -> {
                    Thread t = new Thread(r, name);
                    t.setDaemon(true);
                    return t;
                });
    }

    /** Simulates slow (or failing) offset RPCs while the initializer callable runs. */
    private static final class BlockingOffsetsSelector implements OffsetsSelector {
        final CountDownLatch started = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);
        volatile boolean fail;

        @Override
        public Map<MessageQueue, Long> getMessageQueueOffsets(
                Collection<MessageQueue> messageQueues, MessageQueueOffsetsRetriever retriever) {
            started.countDown();
            try {
                release.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new RuntimeException(e);
            }
            if (fail) {
                throw new RuntimeException("simulated offset RPC failure");
            }
            Map<MessageQueue, Long> offsets = new HashMap<>();
            for (MessageQueue q : messageQueues) {
                offsets.put(q, 0L);
            }
            return offsets;
        }

        @Override
        public org.apache.flink.streaming.connectors.rocketmq.common.config.OffsetResetStrategy
                getAutoOffsetResetStrategy() {
            return null;
        }
    }
}
