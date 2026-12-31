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

import org.apache.flink.api.connector.source.ReaderOutput;
import org.apache.flink.api.connector.source.SourceOutput;
import org.apache.flink.api.connector.source.SourceReaderContext;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.rocketmq.source.InnerConsumer;
import org.apache.flink.connector.rocketmq.source.RocketMQSourceOptions;
import org.apache.flink.connector.rocketmq.source.metrics.RocketMQSourceReaderMetrics;
import org.apache.flink.connector.rocketmq.source.reader.deserializer.RocketMQDeserializationSchema;
import org.apache.flink.connector.rocketmq.source.split.RocketMQSourceSplit;
import org.apache.flink.connector.rocketmq.source.split.RocketMQSourceSplitState;
import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.Gauge;
import org.apache.flink.metrics.MetricGroup;
import org.apache.flink.metrics.SimpleCounter;
import org.apache.flink.metrics.groups.OperatorIOMetricGroup;
import org.apache.flink.metrics.groups.SourceReaderMetricGroup;
import org.apache.flink.metrics.groups.UnregisteredMetricsGroup;

import org.apache.rocketmq.common.message.MessageQueue;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.time.Duration;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Regression for Flink standard source metrics: fetched bytes advance both the custom
 * bytes-consumed-total counter and the standard numBytesIn counter (the framework inflow throughput
 * is derived from the latter), and the deserialization-drop path counts numRecordsInErrors. Fixed
 * counters in the recording group let the assertions read the standard counters back after the
 * production code has run (the unregistered factory hands out a fresh counter per call).
 */
class RocketMQSourceStandardMetricsGapTest {

    private final SimpleCounter numBytesIn = new SimpleCounter();
    private final SimpleCounter numRecordsIn = new SimpleCounter();
    private final SimpleCounter numRecordsOut = new SimpleCounter();
    private final SimpleCounter numBytesOut = new SimpleCounter();
    private final SimpleCounter numRecordsInErrors = new SimpleCounter();
    private final FixedSourceReaderMetricGroup group = new FixedSourceReaderMetricGroup();
    private final RocketMQSourceReaderMetrics metrics = new RocketMQSourceReaderMetrics(group);

    @Test
    @SuppressWarnings("unchecked")
    void numBytesInPublishesFetchTotalsOnTaskThreadTest() throws Exception {
        InnerConsumer consumer = mock(InnerConsumer.class);
        java.util.List<MessageView> batch = Arrays.asList(message(0, 100), message(1, 200));
        when(consumer.poll(any(Duration.class))).thenReturn(batch);
        RocketMQSplitReader<MessageView> reader =
                new RocketMQSplitReader<>(
                        new Configuration(),
                        mock(SourceReaderContext.class, RETURNS_DEEP_STUBS),
                        mock(RocketMQDeserializationSchema.class),
                        metrics,
                        consumer);

        reader.fetch();

        RecordingGroup fetchManager =
                group.group("RocketMQConsumer").group("consumer-fetch-manager-metrics");
        assertThat(fetchManager.counters.get("bytes-consumed-total").getCount()).isEqualTo(300L);
        // The fetcher only accumulates; the standard counter moves on the task-thread publish.
        assertThat(numBytesIn.getCount()).isZero();
        metrics.publishNumBytesIn();
        assertThat(numBytesIn.getCount()).isEqualTo(300L);
        metrics.publishNumBytesIn();
        assertThat(numBytesIn.getCount()).isEqualTo(300L);
    }

    @Test
    @SuppressWarnings("unchecked")
    void pollNextPublishesFetchedBytesTest() throws Exception {
        InnerConsumer consumer = mock(InnerConsumer.class);
        java.util.List<MessageView> batch = Arrays.asList(message(0, 100), message(1, 200));
        when(consumer.poll(any(Duration.class))).thenReturn(batch);
        Configuration cfg = new Configuration();
        cfg.set(RocketMQSourceOptions.TOPIC, "t");
        SourceReaderContext readerCtx = mock(SourceReaderContext.class, RETURNS_DEEP_STUBS);
        RocketMQSplitReader<MessageView> splitReader =
                new RocketMQSplitReader<>(
                        cfg,
                        readerCtx,
                        mock(RocketMQDeserializationSchema.class),
                        metrics,
                        consumer);
        RocketMQSourceReader<MessageView> reader =
                new RocketMQSourceReader<>(
                        new RocketMQSourceFetcherManager(() -> splitReader, (ignore) -> {}),
                        new RocketMQRecordEmitter<>(
                                mock(RocketMQDeserializationSchema.class), metrics),
                        cfg,
                        readerCtx,
                        metrics,
                        () -> splitReader);

        splitReader.fetch();
        assertThat(numBytesIn.getCount()).isZero();
        reader.pollNext(mock(ReaderOutput.class));
        assertThat(numBytesIn.getCount()).isEqualTo(300L);
        reader.close();
    }

    @Test
    @SuppressWarnings("unchecked")
    void deserializationDropCountsRecordsInErrorsTest() throws Exception {
        RocketMQDeserializationSchema<MessageView> schema =
                mock(RocketMQDeserializationSchema.class);
        doThrow(new IOException("poison message")).when(schema).deserialize(any(), any());
        RocketMQRecordEmitter<MessageView> emitter = new RocketMQRecordEmitter<>(schema, metrics);
        SourceOutput<MessageView> output = mock(SourceOutput.class);
        RocketMQSourceSplitState state =
                new RocketMQSourceSplitState(
                        new RocketMQSourceSplit(
                                new MessageQueue("t", "broker-a", 0),
                                0L,
                                RocketMQSourceSplit.NO_STOPPING_OFFSET));
        MessageView poison = message(5, 100);
        when(poison.getMessageId()).thenReturn("MSG-5");

        emitter.emitRecord(poison, output, state);

        verify(output, never()).collect(any(), anyLong());
        assertThat(state.getCurrentOffset()).isEqualTo(6L);
        assertThat(numRecordsInErrors.getCount()).isEqualTo(1L);
    }

    private static MessageView message(long offset, int storeSize) {
        MessageView view = mock(MessageView.class);
        when(view.getTopic()).thenReturn("t");
        when(view.getBrokerName()).thenReturn("broker-a");
        when(view.getQueueId()).thenReturn(0);
        when(view.getQueueOffset()).thenReturn(offset);
        when(view.getStoreSize()).thenReturn(storeSize);
        return view;
    }

    /** Records registrations and keeps one stable counter per name. */
    private class RecordingGroup extends UnregisteredMetricsGroup {
        final Map<String, Counter> counters = new HashMap<>();
        final Map<String, Gauge<?>> gauges = new HashMap<>();
        final Map<String, RecordingGroup> groups = new HashMap<>();

        @Override
        public Counter counter(String name) {
            return counters.computeIfAbsent(name, k -> new SimpleCounter());
        }

        @Override
        public <T, G extends Gauge<T>> G gauge(String name, G gauge) {
            gauges.put(name, gauge);
            return gauge;
        }

        @Override
        public MetricGroup addGroup(String name) {
            return groups.computeIfAbsent(name, k -> new RecordingGroup());
        }

        @Override
        public MetricGroup addGroup(String key, String value) {
            return addGroup(key + "=" + value);
        }

        RecordingGroup group(String name) {
            return groups.get(name);
        }
    }

    private class FixedIOGroup extends RecordingGroup implements OperatorIOMetricGroup {
        @Override
        public Counter getNumRecordsInCounter() {
            return numRecordsIn;
        }

        @Override
        public Counter getNumRecordsOutCounter() {
            return numRecordsOut;
        }

        @Override
        public Counter getNumBytesInCounter() {
            return numBytesIn;
        }

        @Override
        public Counter getNumBytesOutCounter() {
            return numBytesOut;
        }
    }

    private class FixedSourceReaderMetricGroup extends RecordingGroup
            implements SourceReaderMetricGroup {
        final FixedIOGroup ioGroup = new FixedIOGroup();

        @Override
        public OperatorIOMetricGroup getIOMetricGroup() {
            return ioGroup;
        }

        @Override
        public Counter getNumRecordsInErrorsCounter() {
            return numRecordsInErrors;
        }

        @Override
        public void setPendingBytesGauge(Gauge<Long> pendingBytesGauge) {}

        @Override
        public void setPendingRecordsGauge(Gauge<Long> pendingRecordsGauge) {}
    }
}
