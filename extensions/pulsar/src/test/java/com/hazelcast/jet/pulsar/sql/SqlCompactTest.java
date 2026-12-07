/*
 * Copyright 2026 Hazelcast Inc.
 *
 * Licensed under the Hazelcast Community License (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://hazelcast.com/hazelcast-community-license
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.hazelcast.jet.pulsar.sql;

import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.internal.serialization.InternalSerializationService;
import com.hazelcast.internal.serialization.impl.HeapData;
import com.hazelcast.jet.pulsar.PulsarDataConnection;
import com.hazelcast.jet.pulsar.PulsarTestSupport;
import com.hazelcast.jet.sql.SqlTestSupport;
import com.hazelcast.jet.sql.SqlTestSupport.Row;
import com.hazelcast.jet.sql.SqlTestSupport.SqlMapping;
import com.hazelcast.nio.serialization.genericrecord.GenericRecordBuilder;
import com.hazelcast.sql.SqlService;
import com.hazelcast.test.SerialTest;
import org.apache.pulsar.client.api.Schema;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import static com.hazelcast.jet.impl.util.Util.getSerializationService;
import static com.hazelcast.jet.sql.SqlTestSupport.assertRowsEventuallyInAnyOrder;
import static org.assertj.core.api.Assertions.assertThat;

@SerialTest
public class SqlCompactTest extends PulsarTestSupport {

    private HazelcastInstance instance;
    private SqlService sql;
    private InternalSerializationService serializationService;
    private String topicName;

    @BeforeEach
    public void setup() {
        var config = smallInstanceConfig();
        config.addDataConnectionConfig(PulsarDataConnection.pulsarDataConnectionConf("testPulsar",
                pulsarContainer.getPulsarBrokerUrl(), pulsarContainer.getHttpServiceUrl(), true));
        addToCompactSerializationAllowList(config, TestBasicUser.class);
        config.getSerializationConfig().getCompactSerializationConfig()
                .addClass(TestBasicUser.class);
        instance = createHazelcastInstances(config, 2)[0];
        sql = instance.getSql();
        serializationService = getSerializationService(instance);
        topicName = SqlTestSupport.randomName();
    }

    private void createMapping(boolean useCompactValueFormat) {
        new SqlMapping("SqlCompactTest", "testPulsar")
                .externalName(topicName)
                .fields("__key varchar", "id int", "name varchar", "favoriteNumber int")
                .options("keyFormat", "varchar", "valueFormat", useCompactValueFormat ? "compact" : "java")
                .optionsIf(!useCompactValueFormat, "valueJavaClass", TestBasicUser.class.getName())
                .optionsIf(useCompactValueFormat, "valueCompactTypeName", TestBasicUser.class.getSimpleName())
                .createOrReplace(instance);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void readsCompactRecordsWithDifferentSchemaVersions(boolean useCompactValueFormat) throws Exception {
        createMapping(useCompactValueFormat);
        var oldRecord = GenericRecordBuilder.compact(TestBasicUser.class.getSimpleName())
                .setInt32("id", 1)
                .setString("name", "Bob")
                .build();
        var newRecord = GenericRecordBuilder.compact(TestBasicUser.class.getSimpleName())
                .setInt32("id", 2)
                .setString("name", "Gary")
                .setNullableInt32("favoriteNumber", 12)
                .build();
        try (var producer = getClient().newProducer(Schema.BYTES).topic(topicName).create()) {
            producer.newMessage().key("user-1").value(serializationService.toData(oldRecord).toByteArray()).send();
            producer.newMessage().key("user-2").value(serializationService.toData(newRecord).toByteArray()).send();

            assertRowsEventuallyInAnyOrder(instance, "SELECT __key, id, name, favoriteNumber FROM SqlCompactTest",
                    List.of(new Row("user-1", 1, "Bob", null), new Row("user-2", 2, "Gary", 12)));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void writesSqlRowsAsCompactData(boolean useCompactValueFormat) throws Exception {
        createMapping(useCompactValueFormat);
        Map<String, byte[]> results = new ConcurrentHashMap<>();
        try (var reader = newReader(topicName, Schema.BYTES, results)) {
            sql.executeUpdate("INSERT INTO SqlCompactTest VALUES ('user-1', 1, 'Bob', 3)");

            assertTrueEventually(() -> assertThat(results).containsKey("user-1"));
            var data = new HeapData(results.get("user-1"));
            assertThat(data.isCompact()).isTrue();
            var record = serializationService.readAsInternalGenericRecord(data);
            assertThat(record.getInt32("id")).isEqualTo(1);
            assertThat(record.getString("name")).isEqualTo("Bob");
            assertThat(record.getNullableInt32("favoriteNumber")).isEqualTo(3);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void roundTrip(boolean useCompactValueFormat) {
        createMapping(useCompactValueFormat);
        sql.executeUpdate("INSERT INTO SqlCompactTest (__key, id, name, favoriteNumber) "
                + "VALUES ('user-1', 1, 'Bob', 3), ('user-2', 2, NULL, NULL)");

        assertRowsEventuallyInAnyOrder(instance, "SELECT __key, id, name FROM SqlCompactTest",
                List.of(new Row("user-1", 1, "Bob"), new Row("user-2", 2, null)));
    }
}
