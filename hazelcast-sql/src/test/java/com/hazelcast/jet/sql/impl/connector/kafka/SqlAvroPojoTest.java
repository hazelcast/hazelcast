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

package com.hazelcast.jet.sql.impl.connector.kafka;

import com.hazelcast.sql.SqlResult;
import com.hazelcast.sql.SqlRow;
import com.hazelcast.sql.impl.ResultIterator;
import com.hazelcast.test.HazelcastParametrizedRunner;
import com.hazelcast.test.HazelcastSerialParametersRunnerFactory;
import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import org.apache.avro.Schema;
import org.apache.avro.reflect.ReflectData;
import org.apache.avro.reflect.ReflectDatumReader;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.IntegerDeserializer;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized.Parameter;
import org.junit.runners.Parameterized.Parameters;
import org.junit.runners.Parameterized.UseParametersRunnerFactory;

import java.io.Serializable;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import static com.hazelcast.jet.avro.impl.AvroSerializerHooks.deserialize;
import static com.hazelcast.jet.sql.impl.connector.SqlConnector.AVRO_FORMAT;
import static com.hazelcast.jet.sql.impl.connector.SqlConnector.OPTION_KEY_FORMAT;
import static com.hazelcast.jet.sql.impl.connector.SqlConnector.OPTION_VALUE_AVRO_RECORD_NAME;
import static com.hazelcast.jet.sql.impl.connector.SqlConnector.OPTION_VALUE_AVRO_SCHEMA;
import static com.hazelcast.jet.sql.impl.connector.SqlConnector.OPTION_VALUE_FORMAT;
import static com.hazelcast.sql.impl.ResultIterator.HasNextResult.YES;
import static io.confluent.kafka.serializers.AbstractKafkaSchemaSerDeConfig.SCHEMA_REFLECTION_CONFIG;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;

@RunWith(HazelcastParametrizedRunner.class)
@UseParametersRunnerFactory(HazelcastSerialParametersRunnerFactory.class)
public class SqlAvroPojoTest extends KafkaSqlTestSupport {
    private static final Schema VALUE_SCHEMA = ReflectData.AllowNull.get().getSchema(Person.class);

    @Parameters(name = "useSchemaRegistry=[{0}]")
    public static Iterable<Object> parameters() {
        return List.of(false, true);
    }

    @Parameter
    public boolean useSchemaRegistry;

    @BeforeClass
    public static void setup() throws Exception {
        setup(1, null);
        createSchemaRegistry();
    }

    @Test
    public void test_nestedPojoRoundTrip() {
        String topic = createRandomTopic(1);
        String organizationType = quoteName(ReflectData.AllowNull.get().getSchema(Organization.class).getFullName());
        new SqlType(organizationType).fields("id INT", "name VARCHAR").create();
        String registryUrl = kafkaTestSupport.getSchemaRegistryURI().toString();
        new SqlMapping(topic, KafkaSqlConnector.class)
                .fields("__key INT", "name VARCHAR", "organization " + organizationType)
                .options(OPTION_KEY_FORMAT, "int",
                         OPTION_VALUE_FORMAT, AVRO_FORMAT,
                         "bootstrap.servers", kafkaTestSupport.getBrokerConnectionString(),
                         "auto.offset.reset", "earliest")
                .optionsIf(useSchemaRegistry,
                           "schema.registry.url", registryUrl,
                           OPTION_VALUE_AVRO_RECORD_NAME, VALUE_SCHEMA.getFullName())
                .optionsIf(!useSchemaRegistry, OPTION_VALUE_AVRO_SCHEMA, VALUE_SCHEMA)
                .create();

        Person expected = new Person("Alice", new Organization(42, "Umbrella Corporation"));
        insertParams(instance(), topic, 1, "Alice", new Organization(42, "Umbrella Corporation"));

        try (KafkaConsumer<Integer, ?> consumer = useSchemaRegistry
                ? kafkaTestSupport.createConsumer(IntegerDeserializer.class, KafkaAvroDeserializer.class,
                        Map.of("schema.registry.url", registryUrl, SCHEMA_REFLECTION_CONFIG, "true"), topic)
                : kafkaTestSupport.createConsumer(IntegerDeserializer.class, ByteArrayDeserializer.class, Map.of(), topic)) {
            List<ConsumerRecord<Integer, ?>> records = new ArrayList<>();
            assertTrueEventually(() -> {
                consumer.poll(Duration.ofMillis(100)).forEach(records::add);
                assertThat(records).isNotEmpty();
            });
            assertThat(records).singleElement().satisfies(record -> {
                assertThat(record.key()).isEqualTo(1);
                Object value = record.value();
                Person person = useSchemaRegistry
                        ? (Person) value : deserialize(new ReflectDatumReader<>(VALUE_SCHEMA), (byte[]) value);
                assertThat(person).isEqualTo(expected);
            });
        }

        try (SqlResult result = sqlService.execute(
                "SELECT __key, name, (organization).id, (organization).name FROM " + topic)) {
            ResultIterator<SqlRow> iterator = (ResultIterator<SqlRow>) result.iterator();
            assertThat(iterator.hasNext(10, SECONDS)).isEqualTo(YES);
            SqlRow row = iterator.next();
            assertThat(row.<Integer>getObject(0)).isEqualTo(1);
            assertThat(new Person(row.getObject(1), new Organization(row.getObject(2), row.getObject(3))))
                    .isEqualTo(expected);
        }
    }

    public static final class Person {
        private String name;
        private Organization organization;

        public Person() {
        }

        Person(String name, Organization organization) {
            this.name = name;
            this.organization = organization;
        }

        @Override
        public boolean equals(Object other) {
            return other instanceof Person person
                    && Objects.equals(name, person.name)
                    && Objects.equals(organization, person.organization);
        }

        @Override
        public int hashCode() {
            return Objects.hash(name, organization);
        }
    }

    public static final class Organization implements Serializable {
        private int id;
        private String name;

        public Organization() {
        }

        Organization(int id, String name) {
            this.id = id;
            this.name = name;
        }

        public int getId() {
            return id;
        }

        public String getName() {
            return name;
        }

        @Override
        public boolean equals(Object other) {
            return other instanceof Organization organization
                    && id == organization.id
                    && Objects.equals(name, organization.name);
        }

        @Override
        public int hashCode() {
            return Objects.hash(id, name);
        }
    }
}
