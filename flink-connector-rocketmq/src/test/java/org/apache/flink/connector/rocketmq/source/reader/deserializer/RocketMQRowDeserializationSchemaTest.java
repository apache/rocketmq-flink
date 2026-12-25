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

package org.apache.flink.connector.rocketmq.source.reader.deserializer;

import org.apache.flink.connector.rocketmq.source.reader.MessageViewExt;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.catalog.Column;
import org.apache.flink.table.catalog.ResolvedSchema;
import org.apache.flink.table.data.RowData;
import org.apache.flink.util.Collector;

import org.apache.rocketmq.common.message.MessageExt;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/** Test for {@link RocketMQRowDeserializationSchema}. */
class RocketMQRowDeserializationSchemaTest {

    @Test
    void deserializeExposesMessageAttributesTest() throws Exception {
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

        RocketMQRowDeserializationSchema deserializer =
                new RocketMQRowDeserializationSchema(
                        ResolvedSchema.of(Column.physical("body", DataTypes.STRING())),
                        new HashMap<>(),
                        false,
                        new RowDeserializationSchema.MetadataConverter[0]);
        List<RowData> rows = new ArrayList<>();
        deserializer.deserialize(new MessageViewExt(messageExt), rowCollector(rows));

        assertThat(rows).hasSize(1);
        BytesMessage bytesMessage = deserializer.getBytesMessages().get(0);
        assertThat(bytesMessage.getData()).isEqualTo(messageExt.getBody());
        assertThat(bytesMessage.getProperty("__topic__")).isEqualTo("test-topic");
        assertThat(bytesMessage.getProperty("__broker_name__")).isEqualTo("broker-a");
        assertThat(bytesMessage.getProperty("__queue_id__")).isEqualTo("3");
        assertThat(bytesMessage.getProperty("__queue_offset__")).isEqualTo("42");
        assertThat(bytesMessage.getProperty("__msg_id__")).isEqualTo("msg-1");
        assertThat(bytesMessage.getProperty("__store_timestamp__")).isEqualTo("1700000000123");
        assertThat(bytesMessage.getProperty("__born_timestamp__")).isEqualTo("1700000000000");
        assertThat(bytesMessage.getProperty("__keys__")).isEqualTo("k1 k2");
        assertThat(bytesMessage.getProperty("__tags__")).isEqualTo("tagA");
    }

    private static Collector<RowData> rowCollector(List<RowData> rows) {
        return new Collector<RowData>() {
            @Override
            public void collect(RowData record) {
                rows.add(record);
            }

            @Override
            public void close() {}
        };
    }
}
