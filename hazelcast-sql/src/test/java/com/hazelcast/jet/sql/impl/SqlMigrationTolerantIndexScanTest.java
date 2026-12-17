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

package com.hazelcast.jet.sql.impl;

import com.hazelcast.config.IndexType;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.map.IMap;
import com.hazelcast.sql.SqlService;
import com.hazelcast.test.HazelcastParallelParametersRunnerFactory;
import com.hazelcast.test.HazelcastParametrizedRunner;
import com.hazelcast.test.HazelcastTestSupport;
import com.hazelcast.test.TestHazelcastInstanceFactory;
import com.hazelcast.test.annotation.ParallelJVMTest;
import com.hazelcast.test.annotation.SlowTest;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import java.util.List;
import java.util.concurrent.ThreadLocalRandom;

import static com.hazelcast.jet.sql.SqlTestSupport.createMapping;
import static org.assertj.core.api.Assertions.assertThat;

@RunWith(HazelcastParametrizedRunner.class)
@Parameterized.UseParametersRunnerFactory(HazelcastParallelParametersRunnerFactory.class)
@Category({SlowTest.class, ParallelJVMTest.class})
public class SqlMigrationTolerantIndexScanTest extends HazelcastTestSupport {

    @Parameterized.Parameters(name = "indexType={0}")
    public static List<?> parameters() {
        // SQL does not support BITMAP indexes
        return List.of(IndexType.SORTED, IndexType.HASH);
    }

    @Parameterized.Parameter
    public IndexType indexType;

    @Test
    public void test_keyQueryDuringMigration() throws Exception {
        test_queryDuringMigration("select __key from mapWithIndex where this = 'value'", 0);
    }

    @Test
    public void test_keyOrderByValueQueryDuringMigration() throws Exception {
        test_queryDuringMigration("select __key from mapWithIndex where this = 'value' order by this", 0);
    }

    @Test
    public void test_keyOrderByKeyQueryDuringMigration() throws Exception {
        // Note: this one could fails like test_keyQueryDuringMigration when MapFetchIndexOperation is slow.
        // Intermediate sorting operator reads all it can until inputs are exhausted before producing results.
        test_queryDuringMigration("select __key from mapWithIndex where this = 'value' order by __key", 0);
    }

    @Test
    public void test_keyValueQueryDuringMigration() throws Exception {
        test_queryDuringMigration("select * from mapWithIndex where this = 'value'", 0);
    }

    @Test
    public void test_valueKeyQueryDuringMigration() throws Exception {
        test_queryDuringMigration("select this, __key from mapWithIndex where this = 'value'", 1);
    }

    @Test
    public void test_keyValueOrderByQueryDuringMigration() throws Exception {
        test_queryDuringMigration("select * from mapWithIndex where this = 'value' order by this", 0);
    }

    @Test
    public void test_keyKeyQueryDuringMigration() throws Exception {
        test_queryDuringMigration("select __key, -__key as mkey from mapWithIndex where this = 'value'", 0);
    }

    private void test_queryDuringMigration(String query, int keyColumnIndex) throws Exception {
        TestHazelcastInstanceFactory factory = createHazelcastInstanceFactory();
        // existingMember will be the one that executes SQL query.
        // members joining during the query will not cause restart but data will be migrated to them
        HazelcastInstance existingMember = factory.newHazelcastInstance(getConfig());
        SqlService sql = existingMember.getSql();
        createMapping(existingMember, "mapWithIndex", Long.class, String.class);

        IMap<Long, String> map = existingMember.getMap("mapWithIndex");
        map.addIndex(indexType, "this");
        final int entryCount = 10000;
        for (long i = 0; i < entryCount; i++) {
            map.put(i, "value");
        }

        try (var result = sql.execute(query)) {
            // start members during query
            sleepMillis(ThreadLocalRandom.current().nextInt(100));
            HazelcastInstance newMember = factory.newHazelcastInstance(getConfig());
            factory.newHazelcastInstance(getConfig());
            // give some time for migrations before reading results
            // backpressure on reading the results should temporarily halt some MapFetchIndexOperation
            // and they will be issued once we start reading.
            // this is an indirect way of introducing slowness of execution
            assertClusterSizeEventually(3, existingMember, newMember);
            waitAllForSafeState(existingMember, newMember);

            var list = result.stream().toList();
            assertThat(list).hasSize(entryCount);
            assertThat(list.stream().map(r -> r.getObject(keyColumnIndex))
                    .mapToLong(i -> (long) i)
                    .distinct().count())
                    .as("must be all unique")
                    .isEqualTo(entryCount);
        }
    }
}
