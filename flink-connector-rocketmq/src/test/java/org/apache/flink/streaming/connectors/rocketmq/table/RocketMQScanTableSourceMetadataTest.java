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

import org.apache.flink.connector.rocketmq.source.reader.MessageViewExt;
import org.apache.flink.connector.rocketmq.source.reader.deserializer.RocketMQRowDeserializationSchema;
import org.apache.flink.connector.rocketmq.source.reader.deserializer.RowDeserializationSchema.MetadataConverter;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.catalog.Column;
import org.apache.flink.table.catalog.ResolvedSchema;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.descriptors.DescriptorProperties;
import org.apache.flink.table.types.DataType;
import org.apache.flink.util.Collector;

import org.apache.rocketmq.common.message.MessageExt;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests for the readable metadata of {@link RocketMQScanTableSource}. */
class RocketMQScanTableSourceMetadataTest {

    @Test
    void listReadableMetadataExposesPublicSqlContractTest() {
        Map<String, DataType> metadata = newSource().listReadableMetadata();

        assertThat(metadata)
                .containsOnlyKeys(
                        "topic",
                        "msg_id",
                        "store_timestamp",
                        "born_timestamp",
                        "queue_id",
                        "queue_offset",
                        "broker_name",
                        "keys",
                        "tags");
        assertThat(metadata.get("topic")).isEqualTo(DataTypes.STRING().notNull());
        assertThat(metadata.get("msg_id")).isEqualTo(DataTypes.STRING().nullable());
        assertThat(metadata.get("store_timestamp")).isEqualTo(DataTypes.BIGINT().nullable());
        assertThat(metadata.get("born_timestamp")).isEqualTo(DataTypes.BIGINT().nullable());
        assertThat(metadata.get("queue_id")).isEqualTo(DataTypes.INT().nullable());
        assertThat(metadata.get("queue_offset")).isEqualTo(DataTypes.BIGINT().nullable());
        assertThat(metadata.get("broker_name")).isEqualTo(DataTypes.STRING().nullable());
        assertThat(metadata.get("keys")).isEqualTo(DataTypes.STRING().nullable());
        assertThat(metadata.get("tags")).isEqualTo(DataTypes.STRING().nullable());
    }

    @Test
    void metadataColumnsCarrySourceCoordinatesTest() throws Exception {
        MessageExt messageExt = new MessageExt();
        messageExt.setMsgId("msg-1");
        messageExt.setTopic("test-topic");
        messageExt.setBrokerName("broker-a");
        messageExt.setQueueId(3);
        messageExt.setQueueOffset(42L);
        messageExt.setBornTimestamp(1700000000000L);
        messageExt.setStoreTimestamp(1700000000123L);
        messageExt.setTags("tagA");
        messageExt.setKeys("k1 k2");
        messageExt.setBody("body".getBytes(StandardCharsets.UTF_8));

        RowData row = deserializeWithAllMetadata(messageExt);

        assertThat(row.getArity())
                .isEqualTo(1 + RocketMQScanTableSource.ReadableMetadata.values().length);
        assertThat(row.getString(0)).isEqualTo(StringData.fromString("body"));
        assertThat(row.getString(1)).isEqualTo(StringData.fromString("test-topic"));
        assertThat(row.getString(2)).isEqualTo(StringData.fromString("broker-a"));
        assertThat(row.getInt(3)).isEqualTo(3);
        assertThat(row.getLong(4)).isEqualTo(42L);
        assertThat(row.getString(5)).isEqualTo(StringData.fromString("msg-1"));
        assertThat(row.getLong(6)).isEqualTo(1700000000123L);
        assertThat(row.getLong(7)).isEqualTo(1700000000000L);
        assertThat(row.getString(8)).isEqualTo(StringData.fromString("k1 k2"));
        assertThat(row.getString(9)).isEqualTo(StringData.fromString("tagA"));
    }

    @Test
    void absentMetadataIsNullTest() throws Exception {
        MessageExt messageExt = new MessageExt();
        messageExt.setTopic("test-topic");
        messageExt.setBody("body".getBytes(StandardCharsets.UTF_8));

        RowData row = deserializeWithAllMetadata(messageExt);

        assertThat(row.isNullAt(2)).isTrue();
        assertThat(row.isNullAt(5)).isTrue();
        assertThat(row.isNullAt(9)).isTrue();
    }

    private static RowData deserializeWithAllMetadata(MessageExt messageExt) throws Exception {
        MetadataConverter[] converters =
                Stream.of(RocketMQScanTableSource.ReadableMetadata.values())
                        .map(m -> m.converter)
                        .toArray(MetadataConverter[]::new);
        RocketMQRowDeserializationSchema deserializer =
                new RocketMQRowDeserializationSchema(
                        ResolvedSchema.of(Column.physical("body", DataTypes.STRING())),
                        new HashMap<>(),
                        true,
                        converters);
        List<RowData> rows = new ArrayList<>();
        deserializer.deserialize(
                new MessageViewExt(messageExt),
                new Collector<RowData>() {
                    @Override
                    public void collect(RowData record) {
                        rows.add(record);
                    }

                    @Override
                    public void close() {}
                });
        assertThat(rows).hasSize(1);
        return rows.get(0);
    }

    private static RocketMQScanTableSource newSource() {
        DescriptorProperties properties = new DescriptorProperties();
        Map<String, String> props = new HashMap<>();
        props.put("connector", "rocketmq");
        props.put("rocketmq.source.topic", "test-topic");
        props.put("rocketmq.source.group", "test-group");
        props.put("rocketmq.client.endpoints", "127.0.0.1:9876");
        properties.putProperties(props);
        return new RocketMQScanTableSource(
                30000L,
                properties,
                ResolvedSchema.of(Column.physical("body", DataTypes.STRING())),
                "test-topic",
                "test-group",
                "127.0.0.1:9876",
                null,
                null,
                "*",
                null,
                Long.MAX_VALUE,
                -1L,
                -1L,
                10000L,
                "latest",
                System.currentTimeMillis());
    }
}
