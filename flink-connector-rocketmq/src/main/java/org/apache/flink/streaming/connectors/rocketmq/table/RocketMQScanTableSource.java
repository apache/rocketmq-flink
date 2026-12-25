/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.streaming.connectors.rocketmq.table;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.rocketmq.common.config.RocketMQOptions;
import org.apache.flink.connector.rocketmq.source.RocketMQSource;
import org.apache.flink.connector.rocketmq.source.RocketMQSourceBuilder;
import org.apache.flink.connector.rocketmq.source.RocketMQSourceOptions;
import org.apache.flink.connector.rocketmq.source.enumerator.offset.OffsetsSelector;
import org.apache.flink.connector.rocketmq.source.enumerator.offset.OffsetsSelectorNoStopping;
import org.apache.flink.connector.rocketmq.source.reader.deserializer.BytesMessage;
import org.apache.flink.connector.rocketmq.source.reader.deserializer.RocketMQDeserializationSchema;
import org.apache.flink.connector.rocketmq.source.reader.deserializer.RocketMQRowDeserializationSchema;
import org.apache.flink.connector.rocketmq.source.reader.deserializer.RowDeserializationSchema.MetadataConverter;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.catalog.ResolvedSchema;
import org.apache.flink.table.connector.ChangelogMode;
import org.apache.flink.table.connector.source.DynamicTableSource;
import org.apache.flink.table.connector.source.ScanTableSource;
import org.apache.flink.table.connector.source.SourceProvider;
import org.apache.flink.table.connector.source.abilities.SupportsReadingMetadata;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.descriptors.DescriptorProperties;
import org.apache.flink.table.types.DataType;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

/** Defines the scan table source of RocketMQ. */
public class RocketMQScanTableSource implements ScanTableSource, SupportsReadingMetadata {

    private final DescriptorProperties properties;
    private final ResolvedSchema schema;

    private final String consumerOffsetMode;
    private final long consumerOffsetTimestamp;

    private final String topic;
    private final String consumerGroup;
    private final String nameServerAddress;
    private final String tag;
    private final String sql;

    private final String accessKey;
    private final String secretKey;

    private final long stopInMs;
    private final long partitionDiscoveryIntervalMs;
    private final long startMessageOffset;
    private final long startTime;
    private final long pollTime;

    private List<String> metadataKeys;

    public RocketMQScanTableSource(
            long pollTime,
            DescriptorProperties properties,
            ResolvedSchema schema,
            String topic,
            String consumerGroup,
            String nameServerAddress,
            String accessKey,
            String secretKey,
            String tag,
            String sql,
            long stopInMs,
            long startMessageOffset,
            long startTime,
            long partitionDiscoveryIntervalMs,
            String consumerOffsetMode,
            long consumerOffsetTimestamp) {
        this.pollTime = pollTime;
        this.properties = properties;
        this.schema = schema;
        this.topic = topic;
        this.consumerGroup = consumerGroup;
        this.nameServerAddress = nameServerAddress;
        this.accessKey = accessKey;
        this.secretKey = secretKey;
        this.tag = tag;
        this.sql = sql;
        this.stopInMs = stopInMs;
        this.startMessageOffset = startMessageOffset;
        this.startTime = startTime;
        this.partitionDiscoveryIntervalMs = partitionDiscoveryIntervalMs;
        this.metadataKeys = Collections.emptyList();
        this.consumerOffsetMode = consumerOffsetMode;
        this.consumerOffsetTimestamp = consumerOffsetTimestamp;
    }

    @Override
    public ChangelogMode getChangelogMode() {
        return ChangelogMode.insertOnly();
    }

    @Override
    public ScanRuntimeProvider getScanRuntimeProvider(ScanContext scanContext) {
        // Flink 2.x removed SourceFunction, so the FLIP-27 source is the only runtime path.
        Configuration sourceConfig = new Configuration();
        sourceConfig.set(RocketMQSourceOptions.ENDPOINTS, nameServerAddress);
        sourceConfig.set(RocketMQSourceOptions.CONSUMER_GROUP, consumerGroup);
        sourceConfig.set(RocketMQSourceOptions.TOPIC, topic);
        if (accessKey != null) {
            sourceConfig.set(RocketMQOptions.OPTIONAL_ACCESS_KEY, accessKey);
        }
        if (secretKey != null) {
            sourceConfig.set(RocketMQOptions.OPTIONAL_SECRET_KEY, secretKey);
        }
        sourceConfig.set(RocketMQSourceOptions.OPTIONAL_TAG, tag);
        sourceConfig.set(
                RocketMQOptions.PARTITION_DISCOVERY_INTERVAL_MS, partitionDiscoveryIntervalMs);
        // Pass SQL filter to new API path — previously only worked in old API (P0 fix)
        if (sql != null) {
            sourceConfig.set(RocketMQSourceOptions.OPTIONAL_SQL, sql);
        }

        RocketMQSourceBuilder<RowData> builder =
                RocketMQSource.<RowData>builder()
                        .setEndpoints(nameServerAddress)
                        .setGroupId(consumerGroup)
                        .setTopics(topic)
                        .setDeserializer(createRocketMQDeserializationSchema())
                        .setMinOffsets(createStartingOffsetsSelector())
                        .setConfig(sourceConfig);

        if (isBounded()) {
            builder.setBounded(createStoppingOffsetsSelector());
        } else {
            builder.setUnbounded(createStoppingOffsetsSelector());
        }

        return SourceProvider.of(builder.build());
    }

    @Override
    public Map<String, DataType> listReadableMetadata() {
        final Map<String, DataType> metadataMap = new LinkedHashMap<>();
        Stream.of(ReadableMetadata.values())
                .forEachOrdered(m -> metadataMap.putIfAbsent(m.key, m.dataType));
        return metadataMap;
    }

    @Override
    public void applyReadableMetadata(List<String> metadataKeys, DataType producedDataType) {
        this.metadataKeys = metadataKeys;
    }

    @Override
    public DynamicTableSource copy() {
        RocketMQScanTableSource tableSource =
                new RocketMQScanTableSource(
                        pollTime,
                        properties,
                        schema,
                        topic,
                        consumerGroup,
                        nameServerAddress,
                        accessKey,
                        secretKey,
                        tag,
                        sql,
                        stopInMs,
                        startMessageOffset,
                        startTime,
                        partitionDiscoveryIntervalMs,
                        consumerOffsetMode,
                        consumerOffsetTimestamp);
        tableSource.metadataKeys = metadataKeys;
        return tableSource;
    }

    @Override
    public String asSummaryString() {
        return RocketMQScanTableSource.class.getName();
    }

    private RocketMQDeserializationSchema<RowData> createRocketMQDeserializationSchema() {
        final MetadataConverter[] metadataConverters =
                metadataKeys.stream()
                        .map(
                                k ->
                                        Stream.of(ReadableMetadata.values())
                                                .filter(rm -> rm.key.equals(k))
                                                .findFirst()
                                                .orElseThrow(IllegalStateException::new))
                        .map(m -> m.converter)
                        .toArray(MetadataConverter[]::new);
        return new RocketMQRowDeserializationSchema(
                schema, properties.asMap(), metadataKeys.size() > 0, metadataConverters);
    }

    private boolean isBounded() {
        return stopInMs != Long.MAX_VALUE;
    }

    private OffsetsSelector createStartingOffsetsSelector() {
        switch (consumerOffsetMode) {
            case "earliest":
                return OffsetsSelector.earliest();
            case "timestamp":
                return OffsetsSelector.timestamp(consumerOffsetTimestamp);
            case "committed":
                return OffsetsSelector.committedOffsets();
            case "latest":
                return OffsetsSelector.latest();
            default:
                // Silently falling back to a default is what let a misspelled scan mode look like
                // a healthy job that started reading from the wrong position.
                throw new IllegalArgumentException(
                        String.format(
                                "Unsupported value '%s' for %s. Expected one of earliest, latest, "
                                        + "timestamp, committed.",
                                consumerOffsetMode,
                                RocketMQSourceOptions.OPTIONAL_STARTUP_SCAN_MODE.key()));
        }
    }

    private OffsetsSelector createStoppingOffsetsSelector() {
        if (isBounded()) {
            return OffsetsSelector.timestamp(stopInMs);
        }
        return new OffsetsSelectorNoStopping();
    }

    // --------------------------------------------------------------------------------------------
    // Metadata handling
    // --------------------------------------------------------------------------------------------

    enum ReadableMetadata {
        TOPIC(
                "topic",
                DataTypes.STRING().notNull(),
                new MetadataConverter() {
                    private static final long serialVersionUID = 1L;

                    @Override
                    public Object read(BytesMessage message) {
                        return StringData.fromString(
                                String.valueOf(message.getProperty("__topic__")));
                    }
                }),
        BROKER_NAME(
                "broker_name",
                DataTypes.STRING().nullable(),
                m -> readString(m, "__broker_name__")),
        QUEUE_ID("queue_id", DataTypes.INT().nullable(), m -> readInt(m, "__queue_id__")),
        QUEUE_OFFSET(
                "queue_offset",
                DataTypes.BIGINT().nullable(),
                m -> readLong(m, "__queue_offset__")),
        MSG_ID("msg_id", DataTypes.STRING().nullable(), m -> readString(m, "__msg_id__")),
        STORE_TIMESTAMP(
                "store_timestamp",
                DataTypes.BIGINT().nullable(),
                m -> readLong(m, "__store_timestamp__")),
        BORN_TIMESTAMP(
                "born_timestamp",
                DataTypes.BIGINT().nullable(),
                m -> readLong(m, "__born_timestamp__")),
        KEYS("keys", DataTypes.STRING().nullable(), m -> readString(m, "__keys__")),
        TAGS("tags", DataTypes.STRING().nullable(), m -> readString(m, "__tags__"));

        final String key;

        final DataType dataType;

        final MetadataConverter converter;

        ReadableMetadata(String key, DataType dataType, MetadataConverter converter) {
            this.key = key;
            this.dataType = dataType;
            this.converter = converter;
        }

        private static StringData readString(BytesMessage message, String property) {
            final Object value = message.getProperty(property);
            return value == null ? null : StringData.fromString((String) value);
        }

        private static Long readLong(BytesMessage message, String property) {
            final Object value = message.getProperty(property);
            return value == null ? null : Long.valueOf((String) value);
        }

        private static Integer readInt(BytesMessage message, String property) {
            final Object value = message.getProperty(property);
            return value == null ? null : Integer.valueOf((String) value);
        }
    }
}
