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
import com.hazelcast.nio.serialization.ClassDefinitionBuilder;
import com.hazelcast.nio.serialization.genericrecord.GenericRecordBuilder;
import com.hazelcast.sql.SqlService;
import com.hazelcast.test.SerialTest;
import org.apache.pulsar.client.api.Schema;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import static com.hazelcast.jet.impl.util.Util.getSerializationService;
import static com.hazelcast.jet.pulsar.sql.TestPortableUser.CLASS_ID;
import static com.hazelcast.jet.pulsar.sql.TestPortableUser.CLASS_VERSION;
import static com.hazelcast.jet.pulsar.sql.TestPortableUser.FACTORY_ID;
import static com.hazelcast.jet.sql.SqlTestSupport.assertRowsEventuallyInAnyOrder;
import static org.assertj.core.api.Assertions.assertThat;

@SerialTest
public class SqlPortableTest extends PulsarTestSupport {

    private HazelcastInstance instance;
    private SqlService sql;
    private InternalSerializationService serializationService;
    private String topicName;

    @BeforeEach
    public void setup() {
        var config = smallInstanceConfig();
        config.addDataConnectionConfig(PulsarDataConnection.pulsarDataConnectionConf("testPulsar",
                pulsarContainer.getPulsarBrokerUrl(), pulsarContainer.getHttpServiceUrl(), true));
        config.getSerializationConfig().addPortableFactory(FACTORY_ID, TestPortableUser::create);
        instance = createHazelcastInstances(config, 2)[0];
        sql = instance.getSql();
        serializationService = getSerializationService(instance);
        topicName = SqlTestSupport.randomName();

        new SqlMapping("SqlPortableTest", "testPulsar")
                .externalName(topicName)
                .fields("__key varchar", "id int", "name varchar", "favoriteNumber int")
                .options("keyFormat", "varchar", "valueFormat", "portable",
                        "valuePortableFactoryId", Integer.toString(FACTORY_ID),
                        "valuePortableClassId", Integer.toString(CLASS_ID),
                        "valuePortableClassVersion", Integer.toString(CLASS_VERSION))
                .createOrReplace(instance);
    }

    @Test
    public void readsPortableRecordsWithDifferentClassVersions() throws Exception {
        var oldDefinition = new ClassDefinitionBuilder(FACTORY_ID, CLASS_ID, 0)
                .addIntField("id")
                .addStringField("name")
                .build();
        var oldUser = GenericRecordBuilder.portable(oldDefinition)
                .setInt32("id", 1)
                .setString("name", "Bob")
                .build();
        var newUser = new TestPortableUser(2, "Gary", 12);
        try (var producer = getClient().newProducer(Schema.BYTES).topic(topicName).create()) {
            producer.newMessage().key("user-1").value(serializationService.toData(oldUser).toByteArray()).send();
            producer.newMessage().key("user-2").value(serializationService.toData(newUser).toByteArray()).send();

            assertRowsEventuallyInAnyOrder(instance, "SELECT __key, id, name, favoriteNumber FROM SqlPortableTest",
                    List.of(new Row("user-1", 1, "Bob", null), new Row("user-2", 2, "Gary", 12)));
        }
    }

    @Test
    public void writesSqlRowsAsPortableData() throws Exception {
        Map<String, byte[]> results = new ConcurrentHashMap<>();
        try (var reader = newReader(topicName, Schema.BYTES, results)) {
            sql.executeUpdate("INSERT INTO SqlPortableTest VALUES ('user-1', 1, 'Bob', 3)");

            assertTrueEventually(() -> assertThat(results).containsKey("user-1"));
            var data = new HeapData(results.get("user-1"));
            assertThat(data.isPortable()).isTrue();
            TestPortableUser user = serializationService.toObject(data);
            assertThat(user).usingRecursiveComparison().isEqualTo(new TestPortableUser(1, "Bob", 3));
        }
    }

    @Test
    public void roundTrip() {
        sql.executeUpdate("INSERT INTO SqlPortableTest (__key, id, name, favoriteNumber) "
                + "VALUES ('user-1', 1, 'Bob', 3), ('user-2', 2, NULL, 12)");

        assertRowsEventuallyInAnyOrder(instance, "SELECT __key, id, name, favoriteNumber FROM SqlPortableTest",
                List.of(new Row("user-1", 1, "Bob", 3), new Row("user-2", 2, null, 12)));
    }
}
