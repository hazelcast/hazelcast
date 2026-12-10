/*
 * Copyright (c) 2008-2026, Hazelcast, Inc. All Rights Reserved.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.hazelcast.jet;

import org.testcontainers.utility.DockerImageName;

import static org.testcontainers.utility.DockerImageName.parse;

/**
 * Simple placeholder for versions of various Docker images.
 */
public final class TestedVersions {
    private static final String MONGO_VERSION = System.getProperty("test.mongo.version", "7.0.5");
    public static final DockerImageName MONGO_IMAGE = parse("mongo:" + MONGO_VERSION);
    private static final String TOXIPROXY_VERSION = System.getProperty("test.toxiproxy.version", "2.7.0");
    public static final DockerImageName TOXIPROXY_IMAGE = parse("ghcr.io/shopify/toxiproxy:" + TOXIPROXY_VERSION)
            .asCompatibleSubstituteFor("shopify/toxiproxy");

    public static final String DEFAULT_ORACLE_IMAGE_NAME = "gvenzl/oracle-xe:21-slim-faststart";
    public static final String ORACLE_PROPERTY_NAME = "test.oracle.version";
    public static final String TEST_ORACLE_VERSION = System.getProperty(ORACLE_PROPERTY_NAME, DEFAULT_ORACLE_IMAGE_NAME);

    public static final String TEST_AZURE_SQL_EDGE_VERSION = System.getProperty("test.azuresqledge.version", "1.0.7");

    public static final String TEST_MSSQLSERVER_VERSION = System.getProperty("test.mssqlserver.version", "2022-latest");

    private static final String TEST_MYSQL_VERSION = System.getProperty("test.mysql.version", "8.2");
    public static final DockerImageName TEST_MYSQL_IMAGE = DockerImageName.parse("mysql:" + TEST_MYSQL_VERSION);

    private static final String TEST_POSTGRES_VERSION = System.getProperty("test.postgres.version", "11.19-bullseye");
    public static final DockerImageName TEST_POSTGRES_IMAGE = DockerImageName.parse("postgres:" + TEST_POSTGRES_VERSION);

    public static final DockerImageName DEBEZIUM_MYSQL_IMAGE = DockerImageName.parse("debezium/example-mysql:2.7.1.Final")
                                                                              .asCompatibleSubstituteFor("mysql");
    public static final DockerImageName DEBEZIUM_POSTGRES_IMAGE = DockerImageName.parse("debezium/example-postgres:2.7.1.Final")
                                                                              .asCompatibleSubstituteFor("postgres");

    private static final String TEST_NEO4J_VERSION = System.getProperty("test.neo4j.version", "5.5.0");
    public static final DockerImageName TEST_NEO4J_IMAGE = DockerImageName.parse("neo4j:" + TEST_NEO4J_VERSION);

    public static final DockerImageName LOCALSTACK_IMAGE = DockerImageName.parse("localstack/localstack:4");

    public static final DockerImageName KAFKA_IMAGE = DockerImageName.parse("apache/kafka:4.1.1");

    public static final DockerImageName PULSAR_4_IMAGE = DockerImageName.parse("apachepulsar/pulsar:4.2.3");
    public static final DockerImageName PULSAR_5_IMAGE = DockerImageName.parse("apachepulsar/pulsar:5.0.1");
}
