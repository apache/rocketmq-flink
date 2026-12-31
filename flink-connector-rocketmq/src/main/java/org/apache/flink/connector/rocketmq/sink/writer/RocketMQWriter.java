/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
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

import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.api.common.eventtime.Watermark;
import org.apache.flink.api.common.operators.ProcessingTimeService;
import org.apache.flink.api.connector.sink2.CommittingSinkWriter;
import org.apache.flink.api.connector.sink2.WriterInitContext;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.rocketmq.sink.InnerProducer;
import org.apache.flink.connector.rocketmq.sink.InnerProducerImpl;
import org.apache.flink.connector.rocketmq.sink.RocketMQSinkOptions;
import org.apache.flink.connector.rocketmq.sink.committer.SendCommittable;
import org.apache.flink.connector.rocketmq.sink.writer.context.RocketMQSinkContext;
import org.apache.flink.connector.rocketmq.sink.writer.context.RocketMQSinkContextImpl;
import org.apache.flink.connector.rocketmq.sink.writer.serializer.RocketMQSerializationSchema;
import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.groups.SinkWriterMetricGroup;
import org.apache.flink.streaming.connectors.rocketmq.common.selector.MessageQueueSelector;
import org.apache.flink.util.FlinkRuntimeException;

import org.apache.rocketmq.client.producer.SendResult;
import org.apache.rocketmq.client.producer.SendStatus;
import org.apache.rocketmq.common.message.Message;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

public class RocketMQWriter<IN> implements CommittingSinkWriter<IN, SendCommittable> {

    private static final Logger LOG = LoggerFactory.getLogger(RocketMQWriter.class);
    private static final long METRICS_SYNC_INTERVAL_MS = 500L;

    private final transient InnerProducer producer;

    private final DeliveryGuarantee deliveryGuarantee;
    private final MessageQueueSelector messageQueueSelector;
    private final RocketMQSinkContext rocketmqSinkContext;
    private final RocketMQSerializationSchema<IN> serializationSchema;
    private final Map<String, SendCommittable> committableMap;
    private final int sendRetryTimes;
    private final long sendSleepTimeMs;
    private final long sendTimeoutMs;
    private final AtomicLong pendingRecords = new AtomicLong(0);
    /**
     * Bounds the in-flight async sends. {@code send.pending.max} was declared with exactly this
     * description but never read, so the send buffer grew without limit under a slow broker.
     */
    private final Semaphore sendPermits;

    private final AtomicReference<Throwable> asyncSendException = new AtomicReference<>();
    private final SendCompletionMetrics sendCompletionMetrics = new SendCompletionMetrics();

    private final Counter numRecordsSendCounter;
    private final Counter numBytesSendCounter;
    private final Counter numRecordsSendErrorsCounter;
    private final ProcessingTimeService processingTimeService;
    private volatile long currentSendTime;
    // Task-thread-only state publishing callback totals to the standard counters.
    private ScheduledFuture<?> metricsSyncTimer;
    private boolean closed;
    private long syncedRecordsSent;
    private long syncedBytesSent;
    private long syncedSendErrors;

    public RocketMQWriter(
            Configuration configuration,
            MessageQueueSelector messageQueueSelector,
            RocketMQSerializationSchema<IN> serializationSchema,
            WriterInitContext initContext) {
        this(configuration, messageQueueSelector, serializationSchema, initContext, null);
    }

    /** @param producer the producer to send with, or null to create and start a real one */
    @VisibleForTesting
    RocketMQWriter(
            Configuration configuration,
            MessageQueueSelector messageQueueSelector,
            RocketMQSerializationSchema<IN> serializationSchema,
            WriterInitContext initContext,
            @Nullable InnerProducer producer) {

        this.deliveryGuarantee =
                DeliveryGuarantee.valueOf(
                        configuration.get(RocketMQSinkOptions.DELIVERY_GUARANTEE));
        this.messageQueueSelector = messageQueueSelector;
        this.serializationSchema = serializationSchema;
        this.rocketmqSinkContext = new RocketMQSinkContextImpl(initContext, configuration);
        this.committableMap = new ConcurrentHashMap<>();
        this.sendRetryTimes = configuration.get(RocketMQSinkOptions.SEND_RETRY_TIMES);
        this.sendSleepTimeMs = configuration.get(RocketMQSinkOptions.OPTIONAL_WRITE_SLEEP_TIME_MS);
        this.sendTimeoutMs = configuration.get(RocketMQSinkOptions.SEND_TIMEOUT);
        org.apache.flink.util.Preconditions.checkArgument(
                sendTimeoutMs > 0, "send.timeout must be positive");
        int pendingMax = configuration.get(RocketMQSinkOptions.SEND_PENDING_MAX);
        org.apache.flink.util.Preconditions.checkArgument(
                pendingMax > 0, "send.pending.max must be positive");
        this.sendPermits = new Semaphore(pendingMax);
        SinkWriterMetricGroup metricGroup = initContext.metricGroup();
        this.numRecordsSendCounter = metricGroup.getNumRecordsSendCounter();
        this.numBytesSendCounter = metricGroup.getNumBytesSendCounter();
        this.numRecordsSendErrorsCounter = metricGroup.getNumRecordsSendErrorsCounter();
        metricGroup.setCurrentSendTimeGauge(() -> currentSendTime);
        metricGroup.gauge("sendCompletionRt", sendCompletionMetrics::snapshot);
        metricGroup.gauge("sendPendingRecords", pendingRecords::get);
        try {
            serializationSchema.open(
                    initContext.asSerializationSchemaInitializationContext(), rocketmqSinkContext);
        } catch (Exception e) {
            throw new FlinkRuntimeException("Failed to open serialization schema", e);
        }
        if (producer == null) {
            this.producer = new InnerProducerImpl(configuration);
            this.producer.start();
        } else {
            this.producer = producer;
        }
        this.processingTimeService = initContext.getProcessingTimeService();
        scheduleMetricsSync();
    }

    @Override
    public void write(IN element, Context context) throws IOException {
        checkAsyncException();
        Message message =
                serializationSchema.serialize(
                        element, rocketmqSinkContext, System.currentTimeMillis());
        // Read the body size before sending: the completion callback must not dereference the
        // body, or a null-body message would throw inside the callback and skip the cleanup.
        long bodyBytes = message.getBody() == null ? 0L : message.getBody().length;

        if (deliveryGuarantee == DeliveryGuarantee.EXACTLY_ONCE) {
            writeInTransaction(message, bodyBytes);
            return;
        }

        try {
            sendPermits.acquire();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("Interrupted while waiting for send capacity", e);
        }
        try {
            checkAsyncException();
        } catch (IOException e) {
            sendPermits.release();
            throw e;
        }
        pendingRecords.incrementAndGet();
        long sendStart = System.nanoTime();
        // The element is handed to the selector as its sharding argument, which is what lets a
        // HashMessageQueueSelector route records that share a key to the same queue.
        CompletableFuture<SendResult> sendFuture;
        try {
            sendFuture =
                    messageQueueSelector == null
                            ? producer.send(message)
                            : producer.send(message, messageQueueSelector, element);
        } catch (RuntimeException | Error e) {
            // A synchronously throwing send never reaches whenComplete, so the capacity and the
            // pending count have to be given back here or the writer would wedge at the limit.
            long duration = System.nanoTime() - sendStart;
            sendCompletionMetrics.record(duration, false, bodyBytes);
            currentSendTime = TimeUnit.NANOSECONDS.toMillis(duration);
            pendingRecords.decrementAndGet();
            sendPermits.release();
            throw e;
        }
        sendFuture.whenComplete(
                (sendResult, throwable) -> {
                    try {
                        long duration = System.nanoTime() - sendStart;
                        sendCompletionMetrics.record(duration, throwable == null, bodyBytes);
                        currentSendTime = TimeUnit.NANOSECONDS.toMillis(duration);
                        if (throwable != null) {
                            asyncSendException.compareAndSet(null, throwable);
                        }
                    } finally {
                        // Capacity must be returned even if recording throws, and the original
                        // failure must be registered before anything that could itself fail.
                        pendingRecords.decrementAndGet();
                        sendPermits.release();
                    }
                });
    }

    private void writeInTransaction(Message message, long bodyBytes) throws IOException {
        int attempt = 0;
        Exception lastException = null;
        long sendStart = System.nanoTime();
        while (attempt <= sendRetryTimes) {
            try {
                SendResult sendResult = producer.sendMessageInTransaction(message).get();
                SendCommittable committable = new SendCommittable(sendResult);
                // Record the address the half message was actually accepted by. Only that node
                // holds the transaction context needed to end it, and the committer owns a
                // producer of its own whose route table may well resolve to a different node.
                committable.setBrokerAddress(producer.resolvePublishAddress(sendResult));
                committableMap.put(sendResult.getTransactionId(), committable);
                long duration = System.nanoTime() - sendStart;
                // A half message accepted with a non-SEND_OK status is not a standard success.
                sendCompletionMetrics.record(
                        duration, sendResult.getSendStatus() == SendStatus.SEND_OK, bodyBytes);
                currentSendTime = TimeUnit.NANOSECONDS.toMillis(duration);
                return; // success
            } catch (Exception e) {
                lastException = e;
                attempt++;
                if (attempt <= sendRetryTimes) {
                    LOG.warn(
                            "Send message failed (attempt {}/{}), retrying. topic={}",
                            attempt,
                            sendRetryTimes,
                            message.getTopic(),
                            e);
                    try {
                        Thread.sleep(sendSleepTimeMs);
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        long duration = System.nanoTime() - sendStart;
                        sendCompletionMetrics.record(duration, false, bodyBytes);
                        currentSendTime = TimeUnit.NANOSECONDS.toMillis(duration);
                        throw new IOException("Interrupted during send retry", ie);
                    }
                }
            }
        }
        long duration = System.nanoTime() - sendStart;
        sendCompletionMetrics.record(duration, false, bodyBytes);
        currentSendTime = TimeUnit.NANOSECONDS.toMillis(duration);
        LOG.error(
                "Send message failed after {} retries, topic={}",
                sendRetryTimes,
                message.getTopic());
        throw new IOException(
                "Failed to send message after " + sendRetryTimes + " retries", lastException);
    }

    @Override
    public void flush(boolean endOfInput) throws IOException, InterruptedException {
        try {
            long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(sendTimeoutMs);
            while (pendingRecords.get() > 0) {
                checkAsyncException();
                if (System.nanoTime() >= deadline) {
                    IOException failure = new IOException("Timed out waiting for pending sends");
                    asyncSendException.compareAndSet(null, failure);
                    throw failure;
                }
                Thread.sleep(10);
            }
            checkAsyncException();
        } finally {
            syncStandardMetrics();
        }
    }

    private void scheduleMetricsSync() {
        metricsSyncTimer =
                processingTimeService.registerTimer(
                        processingTimeService.getCurrentProcessingTime() + METRICS_SYNC_INTERVAL_MS,
                        this::onMetricsSyncTimer);
    }

    private void onMetricsSyncTimer(long timestamp) {
        if (!closed) {
            syncStandardMetrics();
            scheduleMetricsSync();
        }
    }

    // Flink counters must only be updated on the task thread, not on producer callback threads.
    private void syncStandardMetrics() {
        // One locked snapshot so the three counters never disagree about the same completion.
        long[] totals = sendCompletionMetrics.totals();
        long records = totals[0];
        long bytes = totals[1];
        long errors = totals[2];
        if (records != syncedRecordsSent) {
            numRecordsSendCounter.inc(records - syncedRecordsSent);
            syncedRecordsSent = records;
        }
        if (bytes != syncedBytesSent) {
            numBytesSendCounter.inc(bytes - syncedBytesSent);
            syncedBytesSent = bytes;
        }
        if (errors != syncedSendErrors) {
            numRecordsSendErrorsCounter.inc(errors - syncedSendErrors);
            syncedSendErrors = errors;
        }
    }

    private void checkAsyncException() throws IOException {
        Throwable throwable = asyncSendException.get();
        if (throwable != null) {
            throw new IOException("Async send message failed", throwable);
        }
    }

    @Override
    public Collection<SendCommittable> prepareCommit() throws IOException, InterruptedException {
        LOG.info("Prepare commit");
        if (deliveryGuarantee == DeliveryGuarantee.EXACTLY_ONCE) {
            final List<SendCommittable> committables = new ArrayList<>(committableMap.values());
            LOG.info("Committable size={}.", committables.size());
            committableMap.clear();
            return committables;
        }
        return Collections.emptyList();
    }

    @Override
    public void writeWatermark(Watermark watermark) throws IOException, InterruptedException {
        CommittingSinkWriter.super.writeWatermark(watermark);
    }

    @Override
    public void close() throws Exception {
        closed = true;
        metricsSyncTimer.cancel(false);
        try {
            flush(true);
        } finally {
            producer.close();
        }
    }

    private static class SendCompletionMetrics {
        private final long[] buckets = new long[1024];
        private long count;
        private long nanos;
        private long failed;
        private long bytes;

        synchronized void record(long duration, boolean success, long messageBytes) {
            if (!success) {
                failed++;
                return;
            }
            count++;
            nanos += duration;
            bytes += messageBytes;
            buckets[(int) Math.min(duration / 250_000L, buckets.length - 1L)]++;
        }

        synchronized long[] totals() {
            return new long[] {count, bytes, failed};
        }

        synchronized String snapshot() {
            StringBuilder value = new StringBuilder();
            value.append(count).append(',').append(nanos).append(',').append(failed);
            for (long bucket : buckets) {
                value.append(',').append(bucket);
            }
            return value.toString();
        }
    }
}
