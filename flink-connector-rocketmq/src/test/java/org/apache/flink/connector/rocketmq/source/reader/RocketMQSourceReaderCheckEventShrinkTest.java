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

package org.apache.flink.connector.rocketmq.source.reader;

import org.apache.flink.api.connector.source.SourceEvent;
import org.apache.flink.api.connector.source.SourceReaderContext;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.base.source.reader.RecordEmitter;
import org.apache.flink.connector.base.source.reader.splitreader.SplitsAddition;
import org.apache.flink.connector.rocketmq.common.event.SourceCheckEvent;
import org.apache.flink.connector.rocketmq.common.event.SourceInitAssignEvent;
import org.apache.flink.connector.rocketmq.source.InnerConsumer;
import org.apache.flink.connector.rocketmq.source.RocketMQSourceOptions;
import org.apache.flink.connector.rocketmq.source.metrics.RocketMQSourceReaderMetrics;
import org.apache.flink.connector.rocketmq.source.reader.deserializer.RocketMQDeserializationSchema;
import org.apache.flink.connector.rocketmq.source.split.RocketMQSourceSplit;

import org.apache.rocketmq.common.message.MessageQueue;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.util.Collections;
import java.util.HashMap;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

/**
 * Reader-side companion of the coordinator event guard: after a route decrease the enumerator
 * rebuilds assignedMap without the removed queue while the reader still holds it; the next
 * SourceCheckEvent must finish the decreased queue gracefully instead of dereferencing a null
 * checkMap entry (the former NPE restarted the reader task).
 */
class RocketMQSourceReaderCheckEventShrinkTest {

    @Test
    @SuppressWarnings("unchecked")
    void checkEventWithShrunkAssignmentFinishesQueueTest() {
        Configuration cfg = new Configuration();
        cfg.set(RocketMQSourceOptions.TOPIC, "repro-t0");
        InnerConsumer consumer = mock(InnerConsumer.class);
        SourceReaderContext readerCtx = mock(SourceReaderContext.class, RETURNS_DEEP_STUBS);
        RocketMQSourceReaderMetrics metrics = mock(RocketMQSourceReaderMetrics.class);
        RocketMQSplitReader<MessageView> splitReader =
                new RocketMQSplitReader<>(
                        cfg,
                        readerCtx,
                        (RocketMQDeserializationSchema<MessageView>)
                                mock(RocketMQDeserializationSchema.class),
                        metrics,
                        consumer);
        RocketMQSourceReader<MessageView> reader =
                new RocketMQSourceReader<>(
                        mock(RocketMQSourceFetcherManager.class, RETURNS_DEEP_STUBS),
                        mock(RecordEmitter.class),
                        cfg,
                        readerCtx,
                        metrics,
                        () -> splitReader);

        splitReader.handleSplitsChanges(
                new SplitsAddition<>(
                        Collections.singletonList(
                                new RocketMQSourceSplit(
                                        new MessageQueue("repro-t0", "broker-a", 0),
                                        5L,
                                        RocketMQSourceSplit.NO_STOPPING_OFFSET))));

        SourceCheckEvent event = new SourceCheckEvent();
        event.setAssignedMq(new HashMap<>());

        reader.handleSourceEvents(event);

        assertThat(splitReader.getCurrentOffsetTable()).isEmpty();
    }

    @Test
    @SuppressWarnings("unchecked")
    void startReportsRestoredSplitBeforeFetcherAppliesAssignmentTest() {
        Configuration cfg = new Configuration();
        cfg.set(RocketMQSourceOptions.TOPIC, "restored-topic");
        SourceReaderContext context = mock(SourceReaderContext.class, RETURNS_DEEP_STUBS);
        RocketMQSourceReaderMetrics metrics = mock(RocketMQSourceReaderMetrics.class);
        RocketMQSplitReader<MessageView> splitReader =
                new RocketMQSplitReader<>(
                        cfg,
                        context,
                        mock(RocketMQDeserializationSchema.class),
                        metrics,
                        mock(InnerConsumer.class));
        RocketMQSourceReader<MessageView> reader =
                new RocketMQSourceReader<>(
                        mock(RocketMQSourceFetcherManager.class, RETURNS_DEEP_STUBS),
                        mock(RecordEmitter.class),
                        cfg,
                        context,
                        metrics,
                        () -> splitReader);
        RocketMQSourceSplit restored =
                new RocketMQSourceSplit(
                        new MessageQueue("restored-topic", "broker-a", 0),
                        17L,
                        RocketMQSourceSplit.NO_STOPPING_OFFSET);
        reader.addSplits(Collections.singletonList(restored));
        assertThat(splitReader.getCurrentOffsetTable()).isEmpty();
        reader.start();

        ArgumentCaptor<SourceEvent> event = ArgumentCaptor.forClass(SourceEvent.class);
        verify(context).sendSourceEventToCoordinator(event.capture());
        assertThat(event.getValue()).isInstanceOf(SourceInitAssignEvent.class);
        assertThat(((SourceInitAssignEvent) event.getValue()).getSplits())
                .containsExactly(restored);
    }
}
