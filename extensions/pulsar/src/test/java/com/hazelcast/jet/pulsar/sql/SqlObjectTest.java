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
import com.hazelcast.internal.serialization.SerializationService;
import com.hazelcast.internal.serialization.impl.HeapData;
import com.hazelcast.jet.pulsar.PulsarDataConnection;
import com.hazelcast.jet.pulsar.PulsarTestSupport;
import com.hazelcast.jet.sql.SqlTestSupport;
import com.hazelcast.nio.serialization.genericrecord.GenericRecordBuilder;
import com.hazelcast.spi.impl.SerializationServiceSupport;
import com.hazelcast.sql.SqlService;
import com.hazelcast.test.SerialTest;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.Schema;
import org.jspecify.annotations.NonNull;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static com.hazelcast.jet.sql.SqlTestSupport.assertRowsEventuallyInAnyOrder;
import static org.assertj.core.api.Assertions.assertThat;

@SerialTest
public class SqlObjectTest extends PulsarTestSupport {

    private HazelcastInstance[] instances;
    private SqlService sql;
    private String topicName;

    @BeforeEach
    public void setup(TestInfo testInfo) {
        var conf = smallInstanceConfig();
        conf.addDataConnectionConfig(PulsarDataConnection.pulsarDataConnectionConf("testPulsar",
                                                                                   pulsarContainer.getPulsarBrokerUrl(),
                                                                                   pulsarContainer.getHttpServiceUrl(),
                                                                                   true));
        instances = createHazelcastInstances(conf, 2);
        sql = instances[0].getSql();
        topicName = "SqlObjectTest_" + sanitizedTestName(testInfo);
    }

    private void createMapping() {
        new SqlTestSupport.SqlMapping("SqlObjectTest", "testPulsar").externalName(topicName)
            .fields("__key varchar", "id int", "name varchar", "favoriteNumber INT", "innerObject OBJECT")
            .options("keyFormat", "varchar", "valueFormat", "java", "valueJavaClass", "com.hazelcast.jet.pulsar.sql.TestUser")
            .createOrReplace(instances[0]);
    }

    @Test
    public void readsSqlDataFromJava() throws Exception {
        createMapping();
        Map<String, byte[]> results = Collections.synchronizedMap(new HashMap<>());
        try (var reader = newReader(topicName, Schema.BYTES, results)) {
            List<TestUser> data = exampleData();

            for (TestUser pojo : data) {
                sql.executeUpdate("INSERT INTO SqlObjectTest (__key, id, name, favoriteNumber, innerObject) VALUES (?, ?, ?, ?, ?)",
                                  String.valueOf(pojo.getId()), pojo.getId(), pojo.getName(), pojo.getFavoriteNumber(),
                                  pojo.getInnerObject());
            }

            SerializationService serializationService = ((SerializationServiceSupport) instances[0]).getSerializationService();
            reader.hasMessageAvailable();
            assertTrueEventually(() -> {
                Map<String, TestUser> resultsMap = new HashMap<>();
                results.forEach((key, pojoBytes) -> resultsMap.put(key, serializationService.toObject(new HeapData(pojoBytes))));
                assertThat(resultsMap).containsAllEntriesOf(Map.of(
                    "1", data.get(0),
                    "2", data.get(1)
                ));
            }, 30);
        }
    }

    private static @NonNull List<TestUser> exampleData() {
        List<TestUser> data = new ArrayList<>();
        data.add(new TestUser(1, "Bob", 3, new TestInnerObject(1, 1)));
        data.add(new TestUser(2, "Gary", 12, new TestInnerObject(2, 2)));
        return data;
    }

    @Test
    public void readsJavaDataFromSql() throws Exception {
        createMapping();
        SerializationService serializationService = ((SerializationServiceSupport) instances[0]).getSerializationService();
        try (Producer<byte[]> producer = getClient()
                    .newProducer(Schema.BYTES)
                    .topic(topicName)
                    .create()) {
            List<TestUser> pojos = exampleData();

            List<SqlTestSupport.Row> expected = new ArrayList<>();
            int i = 1;
            for (TestUser pojo : pojos) {
                int id = i++;
                producer.newMessage().key(String.valueOf(id)).value(serializationService.toData(pojo).toByteArray()).send();
                expected.add(new SqlTestSupport.Row(String.valueOf(pojo.getId()), pojo.getId(), pojo.getName(), pojo.getInnerObject()));
            }
            assertRowsEventuallyInAnyOrder(instances[0], "SELECT __key, id, name, innerObject FROM SqlObjectTest", expected);
        }
    }

    @Test
    public void readsCompactFieldsFromSql() throws Exception {
        createMapping();
        SerializationService serializationService = ((SerializationServiceSupport) instances[0]).getSerializationService();
        var user = GenericRecordBuilder.compact("compactUser")
                .setInt32("id", 42)
                .setString("name", "Bob")
                .build();
        try (Producer<byte[]> producer = getClient().newProducer(Schema.BYTES).topic(topicName).create()) {
            producer.newMessage()
                    .key("user-42")
                    .value(serializationService.toData(user).toByteArray())
                    .send();
            assertRowsEventuallyInAnyOrder(instances[0], "SELECT __key, name FROM SqlObjectTest WHERE id = 42",
                    List.of(new SqlTestSupport.Row("user-42", "Bob")));
        }
    }

    @Test
    public void sendsAndReadsMessages() {
        createMapping();

        List<TestUser> pojos = exampleData();

        for (TestUser pojo : pojos) {
            sql.executeUpdate("INSERT INTO SqlObjectTest (__key, id, name, favoriteNumber, innerObject) VALUES (?, ?, ?, ?, ?)",
                              String.valueOf(pojo.getId()), pojo.getId(), pojo.getName(), pojo.getFavoriteNumber(), pojo.getInnerObject());
        }

        List<SqlTestSupport.Row> expected = new ArrayList<>();
        for (TestUser pojo : pojos) {
            expected.add(new SqlTestSupport.Row(String.valueOf(pojo.getId()), pojo.getId(), pojo.getName(),
                                                pojo.getFavoriteNumber(), pojo.getInnerObject()));
        }
        assertRowsEventuallyInAnyOrder(instances[0], "SELECT * FROM SqlObjectTest", expected);
    }
}
