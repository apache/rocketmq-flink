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

package org.apache.flink.connector.rocketmq.sink.writer;

import org.apache.flink.api.connector.sink2.WriterInitContext;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.rocketmq.sink.InnerProducer;
import org.apache.flink.connector.rocketmq.sink.RocketMQSinkOptions;
import org.apache.flink.connector.rocketmq.sink.writer.context.RocketMQSinkContext;
import org.apache.flink.connector.rocketmq.sink.writer.serializer.RocketMQSerializationSchema;
import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.Gauge;
import org.apache.flink.metrics.MetricGroup;
import org.apache.flink.metrics.SimpleCounter;
import org.apache.flink.metrics.groups.OperatorIOMetricGroup;
import org.apache.flink.metrics.groups.SinkWriterMetricGroup;
import org.apache.flink.metrics.groups.UnregisteredMetricsGroup;
import org.apache.flink.streaming.runtime.tasks.TestProcessingTimeService;

import org.apache.rocketmq.client.producer.SendResult;
import org.apache.rocketmq.client.producer.SendStatus;
import org.apache.rocketmq.common.message.Message;
import org.apache.rocketmq.common.message.MessageQueue;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Regression for Flink standard sink metrics: successful sends advance numRecordsSend /
 * numBytesSend, failed sends advance numRecordsSendErrors, and currentSendTime is registered as a
 * gauge; the custom sendCompletionRt gauge keeps working alongside the standard metrics.
 */
class RocketMQSinkStandardMetricsGapTest {

    private final SimpleCounter numRecordsSend = new SimpleCounter();
    private final SimpleCounter numBytesSend = new SimpleCounter();
    private final SimpleCounter numRecordsSendErrors = new SimpleCounter();
    private final SimpleCounter numRecordsOutErrors = new SimpleCounter();
    private final SimpleCounter numRecordsOut = new SimpleCounter();
    private final SimpleCounter numBytesOut = new SimpleCounter();
    private final FixedSinkWriterMetricGroup group = new FixedSinkWriterMetricGroup();
    private final TestProcessingTimeService timeService = new TestProcessingTimeService();

    @Test
    void idleSendMetricsArePublishedByTimerTest() throws Exception {
        timeService.setCurrentTime(0L);
        InnerProducer producer = mock(InnerProducer.class);
        CompletableFuture<SendResult> send = new CompletableFuture<>();
        when(producer.send(any(Message.class))).thenReturn(send);

        try (RocketMQWriter<String> writer = newWriter(producer)) {
            writer.write("hello", null);
            CompletableFuture.runAsync(() -> send.complete(new SendResult())).get(5, SECONDS);

            assertThat(numRecordsSend.getCount()).isZero();
            assertThat(numBytesSend.getCount()).isZero();

            timeService.advance(1_000L);
            assertThat(numRecordsSend.getCount()).isEqualTo(1L);
            assertThat(numBytesSend.getCount()).isEqualTo(5L);
            assertThat(numRecordsSendErrors.getCount()).isZero();

            timeService.advance(1_000L);
            assertThat(numRecordsSend.getCount()).isEqualTo(1L);
            assertThat(numBytesSend.getCount()).isEqualTo(5L);
            assertThat(timeService.getNumActiveTimers()).isEqualTo(1);
        }
        assertThat(timeService.getNumActiveTimers()).isZero();
        assertThat(numRecordsSend.getCount()).isEqualTo(1L);
        assertThat(numBytesSend.getCount()).isEqualTo(5L);
    }

    @Test
    void successfulSendUpdatesStandardSendMetricsTest() throws Exception {
        InnerProducer producer = mock(InnerProducer.class);
        when(producer.send(any(Message.class)))
                .thenReturn(CompletableFuture.completedFuture(new SendResult()));
        RocketMQWriter<String> writer = newWriter(producer);

        writer.write("hello", null);
        writer.flush(false);

        assertThat(numRecordsSend.getCount()).isEqualTo(1L);
        assertThat(numBytesSend.getCount()).isEqualTo(5L);
        assertThat(numRecordsSendErrors.getCount()).isZero();
        assertThat(group.currentSendTime).isNotNull();

        Gauge<?> rt = group.gauges.get("sendCompletionRt");
        assertThat(rt).as("custom sendCompletionRt gauge").isNotNull();
        assertThat(((String) rt.getValue()).split(",")[0]).isEqualTo("1");
        writer.close();
    }

    @Test
    void failedSendCountsStandardErrorTest() throws Exception {
        InnerProducer producer = mock(InnerProducer.class);
        CompletableFuture<SendResult> failed = new CompletableFuture<>();
        failed.completeExceptionally(new IllegalStateException("broker down"));
        when(producer.send(any(Message.class))).thenReturn(failed);
        RocketMQWriter<String> writer = newWriter(producer);

        writer.write("hello", null);
        assertThatThrownBy(() -> writer.flush(false)).isInstanceOf(IOException.class);

        assertThat(numRecordsSendErrors.getCount()).isEqualTo(1L);
        assertThat(numRecordsSend.getCount()).isZero();
        assertThat(numBytesSend.getCount()).isZero();
        assertThat(group.currentSendTime).isNotNull();

        String snapshot = (String) group.gauges.get("sendCompletionRt").getValue();
        assertThat(snapshot.split(",")[2]).isEqualTo("1");
    }

    @Test
    @Timeout(10)
    void nullBodySuccessReleasesCapacityTest() throws Exception {
        InnerProducer producer = mock(InnerProducer.class);
        when(producer.send(any(Message.class)))
                .thenReturn(CompletableFuture.completedFuture(new SendResult()));
        Configuration configuration = new Configuration();
        configuration.set(RocketMQSinkOptions.SEND_PENDING_MAX, 1);
        RocketMQWriter<String> writer = newWriter(producer, configuration, new NullBodySchema());

        writer.write("hello", null);
        writer.flush(false);
        // The second write blocks forever if the callback leaked the only send permit.
        writer.write("hello", null);
        writer.flush(false);

        assertThat(numRecordsSend.getCount()).isEqualTo(2L);
        assertThat(numBytesSend.getCount()).isZero();
        assertThat(numRecordsSendErrors.getCount()).isZero();
        assertThat(group.gauges.get("sendPendingRecords").getValue()).isEqualTo(0L);
        writer.close();
    }

    @Test
    @Timeout(10)
    void nullBodyFailureKeepsOriginalErrorTest() throws Exception {
        InnerProducer producer = mock(InnerProducer.class);
        CompletableFuture<SendResult> failed = new CompletableFuture<>();
        failed.completeExceptionally(new IllegalStateException("broker down"));
        when(producer.send(any(Message.class))).thenReturn(failed);
        RocketMQWriter<String> writer =
                newWriter(producer, new Configuration(), new NullBodySchema());

        writer.write("hello", null);
        assertThatThrownBy(() -> writer.flush(false))
                .isInstanceOf(IOException.class)
                .hasCauseInstanceOf(IllegalStateException.class);

        assertThat(numRecordsSendErrors.getCount()).isEqualTo(1L);
        assertThat(numRecordsSend.getCount()).isZero();
        assertThat(group.gauges.get("sendPendingRecords").getValue()).isEqualTo(0L);
    }

    @Test
    void synchronousSendFailureCountsStandardErrorTest() throws Exception {
        InnerProducer producer = mock(InnerProducer.class);
        when(producer.send(any(Message.class)))
                .thenThrow(new IllegalStateException("message illegal"))
                .thenReturn(CompletableFuture.completedFuture(new SendResult()));
        RocketMQWriter<String> writer = newWriter(producer);

        assertThatThrownBy(() -> writer.write("hello", null))
                .isInstanceOf(IllegalStateException.class);
        writer.flush(false);
        assertThat(numRecordsSendErrors.getCount()).isEqualTo(1L);
        assertThat(numRecordsSend.getCount()).isZero();

        writer.write("hello", null);
        writer.flush(false);
        assertThat(numRecordsSend.getCount()).isEqualTo(1L);
        assertThat(numRecordsSendErrors.getCount()).isEqualTo(1L);
        assertThat(group.gauges.get("sendPendingRecords").getValue()).isEqualTo(0L);
        writer.close();
    }

    @Test
    void transactionNonSendOkCountsErrorTest() throws Exception {
        InnerProducer producer = mock(InnerProducer.class);
        SendResult sendResult = new SendResult();
        sendResult.setSendStatus(SendStatus.FLUSH_DISK_TIMEOUT);
        sendResult.setTransactionId("tx-1");
        sendResult.setMessageQueue(new MessageQueue("TopicMetricsGap", "broker-a", 0));
        when(producer.sendMessageInTransaction(any(Message.class)))
                .thenReturn(CompletableFuture.completedFuture(sendResult));
        when(producer.resolvePublishAddress(any(SendResult.class))).thenReturn("broker-a:10911");
        Configuration configuration = new Configuration();
        configuration.set(
                RocketMQSinkOptions.DELIVERY_GUARANTEE, DeliveryGuarantee.EXACTLY_ONCE.name());
        RocketMQWriter<String> writer = newWriter(producer, configuration, new StringSchema());

        writer.write("hello", null);
        writer.flush(false);

        assertThat(numRecordsSendErrors.getCount()).isEqualTo(1L);
        assertThat(numRecordsSend.getCount()).isZero();
        assertThat(numBytesSend.getCount()).isZero();
        // The half message stays committable; only the metric classification changes.
        assertThat(writer.prepareCommit()).hasSize(1);
        writer.close();
    }

    @Test
    void transactionSendOkCountsSuccessTest() throws Exception {
        InnerProducer producer = mock(InnerProducer.class);
        SendResult sendResult = new SendResult();
        sendResult.setSendStatus(SendStatus.SEND_OK);
        sendResult.setTransactionId("tx-1");
        sendResult.setMessageQueue(new MessageQueue("TopicMetricsGap", "broker-a", 0));
        when(producer.sendMessageInTransaction(any(Message.class)))
                .thenReturn(CompletableFuture.completedFuture(sendResult));
        when(producer.resolvePublishAddress(any(SendResult.class))).thenReturn("broker-a:10911");
        Configuration configuration = new Configuration();
        configuration.set(
                RocketMQSinkOptions.DELIVERY_GUARANTEE, DeliveryGuarantee.EXACTLY_ONCE.name());
        RocketMQWriter<String> writer = newWriter(producer, configuration, new StringSchema());

        writer.write("hello", null);
        writer.flush(false);

        assertThat(numRecordsSend.getCount()).isEqualTo(1L);
        assertThat(numBytesSend.getCount()).isEqualTo(5L);
        assertThat(numRecordsSendErrors.getCount()).isZero();
        writer.close();
    }

    private RocketMQWriter<String> newWriter(InnerProducer producer) {
        Configuration configuration = new Configuration();
        configuration.set(
                RocketMQSinkOptions.DELIVERY_GUARANTEE, DeliveryGuarantee.AT_LEAST_ONCE.name());
        return newWriter(producer, configuration, new StringSchema());
    }

    private RocketMQWriter<String> newWriter(
            InnerProducer producer,
            Configuration configuration,
            RocketMQSerializationSchema<String> schema) {
        WriterInitContext context = mock(WriterInitContext.class, RETURNS_DEEP_STUBS);
        when(context.metricGroup()).thenReturn(group);
        when(context.getProcessingTimeService()).thenReturn(timeService);
        return new RocketMQWriter<>(configuration, null, schema, context, producer);
    }

    private static class StringSchema implements RocketMQSerializationSchema<String> {
        private static final long serialVersionUID = 1L;

        @Override
        public Message serialize(String element, RocketMQSinkContext context, Long timestamp) {
            return new Message("TopicMetricsGap", element.getBytes(StandardCharsets.UTF_8));
        }
    }

    private static class NullBodySchema implements RocketMQSerializationSchema<String> {
        private static final long serialVersionUID = 1L;

        @Override
        public Message serialize(String element, RocketMQSinkContext context, Long timestamp) {
            return new Message("TopicMetricsGap", null);
        }
    }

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
    }

    private class FixedIOGroup extends RecordingGroup implements OperatorIOMetricGroup {
        @Override
        public Counter getNumRecordsInCounter() {
            return new SimpleCounter();
        }

        @Override
        public Counter getNumRecordsOutCounter() {
            return numRecordsOut;
        }

        @Override
        public Counter getNumBytesInCounter() {
            return new SimpleCounter();
        }

        @Override
        public Counter getNumBytesOutCounter() {
            return numBytesOut;
        }
    }

    private class FixedSinkWriterMetricGroup extends RecordingGroup
            implements SinkWriterMetricGroup {
        final FixedIOGroup ioGroup = new FixedIOGroup();
        Gauge<Long> currentSendTime;

        @Override
        public OperatorIOMetricGroup getIOMetricGroup() {
            return ioGroup;
        }

        @Override
        public Counter getNumRecordsOutErrorsCounter() {
            return numRecordsOutErrors;
        }

        @Override
        public Counter getNumRecordsSendErrorsCounter() {
            return numRecordsSendErrors;
        }

        @Override
        public Counter getNumRecordsSendCounter() {
            return numRecordsSend;
        }

        @Override
        public Counter getNumBytesSendCounter() {
            return numBytesSend;
        }

        @Override
        public void setCurrentSendTimeGauge(Gauge<Long> gauge) {
            this.currentSendTime = gauge;
        }
    }
}
