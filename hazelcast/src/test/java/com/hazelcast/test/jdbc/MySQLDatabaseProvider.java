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

package com.hazelcast.test.jdbc;

import com.mysql.cj.jdbc.MysqlDataSource;
import com.mysql.cj.jdbc.MysqlXADataSource;
import org.testcontainers.containers.MySQLContainer;
import org.testcontainers.containers.Network;

import javax.sql.DataSource;
import java.util.Arrays;
import java.util.Map;
import java.util.Objects;

import static com.hazelcast.jet.TestedVersions.TEST_MYSQL_IMAGE;
import static java.util.stream.Collectors.joining;

public class MySQLDatabaseProvider extends JdbcDatabaseProvider<MySQLContainer<?>> {
    private Network network;

    private String networkAlias;

    @Override
    public DataSource createDataSource(boolean xa) {
        if (xa) {
            return createXADataSource();
        } else {
            return createDataSource();
        }
    }

    private MysqlDataSource createDataSource() {
        MysqlDataSource dataSource = new MysqlDataSource();
        dataSource.setUrl(url());
        dataSource.setUser(user());
        dataSource.setPassword(password());
        dataSource.setDatabaseName(getDatabaseName());
        return dataSource;
    }

    private MysqlXADataSource createXADataSource() {
        MysqlXADataSource dataSource = new MysqlXADataSource();
        dataSource.setUrl(url());
        dataSource.setUser(user());
        dataSource.setPassword(password());
        dataSource.setDatabaseName(getDatabaseName());
        return dataSource;
    }

    @SuppressWarnings("resource")
    public static MySQLContainer<?> createContainer() {
        return new MySQLContainer<>(TEST_MYSQL_IMAGE)
                // the default testcontainers my.cnf sets innodb_log_file_size, which stops MySQL 9.x at startup
                .withConfigurationOverride("mysql-conf")
                .withTmpFs(Map.of(
                        "/var/lib/mysql/", "rw",
                        "/tmp/", "rw"
                ));
    }

    @SuppressWarnings("resource")
    @Override
    MySQLContainer<?> createContainer(String dbName) {
        MySQLContainer<?> mySQLContainer = createContainer()
                .withDatabaseName(dbName)
                .withUsername(user())
                .withUrlParam("user", user())
                .withUrlParam("password", password()
                );
        if (network != null) {
            mySQLContainer.withNetwork(network);
            mySQLContainer.withNetworkAliases(networkAlias);
        }
        return mySQLContainer;
    }

    @Override
    public String noAuthJdbcUrl() {
        return container.getJdbcUrl()
                .replaceAll("&?user=" + user(), "")
                .replaceAll("&?password=" + password(), "");
    }


    @Override
    public String quote(String[] parts) {
        return Arrays.stream(parts)
                .map(part -> '`' + part.replaceAll("`", "``") + '`')
                .collect(joining("."));

    }

    public void setNetwork(Network network, String networkAlias) {
        this.network = Objects.requireNonNull(network);
        this.networkAlias = Objects.requireNonNull(networkAlias);
    }
}
