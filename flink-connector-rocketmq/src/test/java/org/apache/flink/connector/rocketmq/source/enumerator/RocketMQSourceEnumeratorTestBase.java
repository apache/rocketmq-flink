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
import org.apache.flink.api.connector.source.SplitEnumeratorContext;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.rocketmq.source.InnerConsumer;
import org.apache.flink.connector.rocketmq.source.RocketMQSourceOptions;
import org.apache.flink.connector.rocketmq.source.enumerator.offset.OffsetsSelector;
import org.apache.flink.connector.rocketmq.source.split.RocketMQSourceSplit;

import org.apache.rocketmq.common.message.MessageQueue;

import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Shared fixtures for {@link RocketMQSourceEnumerator} tests: factories, reflection access to the
 * enumerator's private state and assignment steps, and state accessors. The production class keeps
 * its members private; tests reach them reflectively here so each test class stays focused on its
 * assertions. Reflective invokers unwrap {@link InvocationTargetException} and rethrow the cause.
 */
abstract class RocketMQSourceEnumeratorTestBase {

    protected static final String TOPIC = "t1";
    protected static final String BROKER = "broker-a";

    // ---------- factories ----------

    protected static MessageQueue queue(int queueId) {
        return new MessageQueue(TOPIC, BROKER, queueId);
    }

    protected static RocketMQSourceSplit increaseSplit(MessageQueue mq) {
        return new RocketMQSourceSplit(mq, 0L, RocketMQSourceSplit.NO_STOPPING_OFFSET);
    }

    protected static RocketMQSourceSplit decreaseSplit(MessageQueue mq) {
        return new RocketMQSourceSplit(mq, 0L, RocketMQSourceSplit.NO_STOPPING_OFFSET, false);
    }

    protected static Set<MessageQueue> queues(MessageQueue... qs) {
        return new HashSet<>(Arrays.asList(qs));
    }

    protected static Set<RocketMQSourceSplit> splits(RocketMQSourceSplit... ss) {
        return new HashSet<>(Arrays.asList(ss));
    }

    @SuppressWarnings("unchecked")
    protected static SplitEnumeratorContext<RocketMQSourceSplit> mockContext(int parallelism) {
        SplitEnumeratorContext<RocketMQSourceSplit> context = mock(SplitEnumeratorContext.class);
        when(context.currentParallelism()).thenReturn(parallelism);
        Map<Integer, ReaderInfo> readers = new HashMap<>();
        for (int i = 0; i < parallelism; i++) {
            readers.put(i, null);
        }
        when(context.registeredReaders()).thenReturn(readers);
        return context;
    }

    protected static OffsetsSelector emptyStoppingSelector() {
        OffsetsSelector stopping = mock(OffsetsSelector.class);
        when(stopping.getMessageQueueOffsets(any(), any())).thenReturn(new HashMap<>());
        return stopping;
    }

    protected static RocketMQSourceEnumerator enumerator(
            int parallelism, OffsetsSelector starting, OffsetsSelector stopping) {
        Configuration cfg = new Configuration();
        cfg.set(RocketMQSourceOptions.TOPIC, TOPIC);
        return new RocketMQSourceEnumerator(
                starting,
                stopping,
                Boundedness.CONTINUOUS_UNBOUNDED,
                cfg,
                mockContext(parallelism));
    }

    protected static RocketMQSourceEnumerator enumerator(int parallelism) {
        return enumerator(parallelism, OffsetsSelector.earliest(), emptyStoppingSelector());
    }

    protected static void setConsumer(RocketMQSourceEnumerator e, InnerConsumer consumer)
            throws Exception {
        Field f = RocketMQSourceEnumerator.class.getDeclaredField("consumer");
        f.setAccessible(true);
        f.set(e, consumer);
    }

    // ---------- reflective access to private assignment steps ----------

    @SuppressWarnings("unchecked")
    protected static <T> T field(RocketMQSourceEnumerator e, String name) throws Exception {
        Field f = RocketMQSourceEnumerator.class.getDeclaredField(name);
        f.setAccessible(true);
        return (T) f.get(e);
    }

    protected static Object sourceChangeResult(
            Set<MessageQueue> increase, Set<MessageQueue> decrease) throws Exception {
        return newPrivate(
                "RocketMQSourceEnumerator$SourceChangeResult",
                Set.class,
                Set.class,
                increase,
                decrease);
    }

    protected static Object splitChangeResult(
            Set<RocketMQSourceSplit> increase, Set<RocketMQSourceSplit> decrease) throws Exception {
        return newPrivate(
                "RocketMQSourceEnumerator$SourceSplitChangeResult",
                Set.class,
                Set.class,
                increase,
                decrease);
    }

    protected static Object initializeSourceSplits(RocketMQSourceEnumerator e, Object changeResult)
            throws Exception {
        Method m =
                RocketMQSourceEnumerator.class.getDeclaredMethod(
                        "initializeSourceSplits", changeResult.getClass(), boolean.class);
        m.setAccessible(true);
        return invoke(m, e, changeResult, false);
    }

    protected static void handleSplitChanges(
            RocketMQSourceEnumerator e, Object splitChangeResult, Throwable t) throws Exception {
        Method m =
                RocketMQSourceEnumerator.class.getDeclaredMethod(
                        "handleSplitChanges",
                        RocketMQSourceEnumerator.SourceSplitChangeResult.class,
                        Throwable.class);
        m.setAccessible(true);
        invoke(m, e, splitChangeResult, t);
    }

    protected static void calculateSplitAssignment(
            RocketMQSourceEnumerator e, Object splitChangeResult) throws Exception {
        Method m =
                RocketMQSourceEnumerator.class.getDeclaredMethod(
                        "calculateSplitAssignment", splitChangeResult.getClass());
        m.setAccessible(true);
        invoke(m, e, splitChangeResult);
    }

    protected static void handleSourceQueueChange(
            RocketMQSourceEnumerator e, RocketMQSourceEnumerator.ServiceDiscoveryResult result)
            throws Exception {
        Method m =
                RocketMQSourceEnumerator.class.getDeclaredMethod(
                        "handleSourceQueueChange",
                        RocketMQSourceEnumerator.ServiceDiscoveryResult.class,
                        Throwable.class);
        m.setAccessible(true);
        invoke(m, e, result, null);
    }

    /**
     * Initializer (worker step) followed by the coordinator callback, as callAsync sequences them.
     */
    protected static Object initializeAndApply(
            RocketMQSourceEnumerator e, Set<MessageQueue> increase, Set<MessageQueue> decrease)
            throws Exception {
        Object result = initializeSourceSplits(e, sourceChangeResult(increase, decrease));
        handleSplitChanges(e, result, null);
        return result;
    }

    // ---------- state accessors ----------

    protected static Set<MessageQueue> allocatedSet(RocketMQSourceEnumerator e) throws Exception {
        return ((Map<MessageQueue, Byte>) field(e, "allocatedSet")).keySet();
    }

    protected static Map<MessageQueue, Long> checkedOffsets(RocketMQSourceEnumerator e)
            throws Exception {
        return field(e, "checkedOffsets");
    }

    protected static Map<MessageQueue, Long> revokedQueueOffsets(RocketMQSourceEnumerator e)
            throws Exception {
        return field(e, "revokedQueueOffsets");
    }

    protected static Map<MessageQueue, Integer> reflectedQueueToTaskId(RocketMQSourceEnumerator e)
            throws Exception {
        return field(e, "reflectedQueueToTaskId");
    }

    protected static Map<Integer, Set<RocketMQSourceSplit>> pendingAssignment(
            RocketMQSourceEnumerator e) throws Exception {
        return field(e, "pendingSplitAssignmentMap");
    }

    protected static boolean[] initTask(RocketMQSourceEnumerator e) throws Exception {
        return field(e, "initTask");
    }

    protected static boolean splitInitInFlight(RocketMQSourceEnumerator e) throws Exception {
        return (boolean) field(e, "splitInitInFlight");
    }

    protected static int partitionId(RocketMQSourceEnumerator e) throws Exception {
        return field(e, "partitionId");
    }

    protected static List<RocketMQSourceSplit> pendingSplits(RocketMQSourceEnumerator e)
            throws Exception {
        List<RocketMQSourceSplit> all = new ArrayList<>();
        pendingAssignment(e).values().forEach(all::addAll);
        return all;
    }

    protected static void setAllocated(
            RocketMQSourceEnumerator e,
            Map<MessageQueue, Integer> owners,
            Map<MessageQueue, Long> offsets)
            throws Exception {
        Map<MessageQueue, Byte> allocated = field(e, "allocatedSet");
        Map<MessageQueue, Integer> reflected = field(e, "reflectedQueueToTaskId");
        owners.forEach(
                (mq, owner) -> {
                    allocated.put(mq, (byte) 1);
                    reflected.put(mq, owner);
                });
        checkedOffsets(e).putAll(offsets);
    }

    protected static void setAllocatedQueues(RocketMQSourceEnumerator e, Set<MessageQueue> qs)
            throws Exception {
        Map<MessageQueue, Byte> allocated = field(e, "allocatedSet");
        qs.forEach(q -> allocated.put(q, (byte) 0));
    }

    protected static void setReflected(RocketMQSourceEnumerator e, MessageQueue mq, int taskId)
            throws Exception {
        reflectedQueueToTaskId(e).put(mq, taskId);
    }

    @SuppressWarnings("unchecked")
    protected static Set<RocketMQSourceSplit> splitsOf(Object splitChangeResult, String fieldName)
            throws Exception {
        Field f = splitChangeResult.getClass().getDeclaredField(fieldName);
        f.setAccessible(true);
        return (Set<RocketMQSourceSplit>) f.get(splitChangeResult);
    }

    protected static RocketMQSourceSplit splitFor(
            Set<RocketMQSourceSplit> splits, MessageQueue mq) {
        return splits.stream()
                .filter(s -> s.getMessageQueue().equals(mq))
                .findFirst()
                .orElseThrow(() -> new AssertionError("No split for " + mq));
    }

    // ---------- reflection plumbing ----------

    private static Object newPrivate(
            String innerClassName, Class<?> p1, Class<?> p2, Object a1, Object a2)
            throws Exception {
        Class<?> cls =
                Class.forName(
                        "org.apache.flink.connector.rocketmq.source.enumerator." + innerClassName);
        Constructor<?> c = cls.getDeclaredConstructor(p1, p2);
        c.setAccessible(true);
        return c.newInstance(a1, a2);
    }

    private static Object invoke(Method m, Object target, Object... args) throws Exception {
        try {
            return m.invoke(target, args);
        } catch (InvocationTargetException e) {
            Throwable cause = e.getCause();
            if (cause instanceof RuntimeException) {
                throw (RuntimeException) cause;
            }
            if (cause instanceof Exception) {
                throw (Exception) cause;
            }
            throw e;
        }
    }
}
