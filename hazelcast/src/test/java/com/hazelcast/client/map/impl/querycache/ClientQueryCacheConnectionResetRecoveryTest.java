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

package com.hazelcast.client.map.impl.querycache;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.client.impl.clientside.ClientTestUtil;
import com.hazelcast.client.impl.clientside.HazelcastClientInstanceImpl;
import com.hazelcast.client.impl.connection.ClientConnection;
import com.hazelcast.client.impl.connection.ClientConnectionManager;
import com.hazelcast.client.test.TestHazelcastFactory;
import com.hazelcast.config.Config;
import com.hazelcast.config.QueryCacheConfig;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.core.LifecycleEvent.LifecycleState;
import com.hazelcast.core.LifecycleListener;
import com.hazelcast.map.IMap;
import com.hazelcast.map.QueryCache;
import com.hazelcast.map.listener.EventLostListener;
import com.hazelcast.query.Predicates;
import com.hazelcast.test.HazelcastParallelClassRunner;
import com.hazelcast.test.HazelcastTestSupport;
import com.hazelcast.test.annotation.ParallelJVMTest;
import com.hazelcast.test.annotation.QuickTest;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;

import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

@RunWith(HazelcastParallelClassRunner.class)
@Category({QuickTest.class, ParallelJVMTest.class})
public class ClientQueryCacheConnectionResetRecoveryTest extends HazelcastTestSupport {

    private static final int KEY_COUNT = 2_000;
    private static final int FINAL_VALUE = -1;
    private static final int MAX_RESET_ATTEMPTS = 5;

    private final TestHazelcastFactory factory = new TestHazelcastFactory();
    private final Set<Integer> lostPartitions = ConcurrentHashMap.newKeySet();

    private String mapName;
    private HazelcastInstance member1;
    private HazelcastInstance member2;
    private HazelcastInstance client;
    private IMap<Integer, Integer> map;
    private QueryCache<Integer, Integer> queryCache;
    private Map<Integer, Integer> partitionByKey;

    @Override
    protected Config getConfig() {
        return smallInstanceConfig();
    }

    @Before
    public void setUp() {
        mapName = randomMapName("map");
        String cacheName = randomMapName("cache");

        member1 = factory.newHazelcastInstance(getConfig());
        member2 = factory.newHazelcastInstance(getConfig());
        waitAllForSafeState(member1, member2);

        ClientConfig clientConfig = new ClientConfig();
        clientConfig.addQueryCacheConfig(mapName, new QueryCacheConfig(cacheName)
                .setPopulate(true)
                .setIncludeValue(true)
                .setBatchSize(1)
                .setDelaySeconds(0)
                .setBufferSize(4096));
        client = factory.newHazelcastClient(clientConfig);

        map = member1.getMap(mapName);
        partitionByKey = new HashMap<>(KEY_COUNT);
        for (int key = 0; key < KEY_COUNT; key++) {
            map.put(key, 0);
            partitionByKey.put(key, member1.getPartitionService().getPartition(key).getPartitionId());
        }

        AtomicReference<QueryCache<Integer, Integer>> ref = new AtomicReference<>();
        EventLostListener onEventLost = event -> {
            lostPartitions.add(event.getPartitionId());
            ref.get().tryRecover();
        };
        IMap<Integer, Integer> clientMap = client.getMap(mapName);
        ref.set(clientMap.getQueryCache(cacheName, onEventLost, Predicates.alwaysTrue(), true));
        queryCache = ref.get();

        assertTrueEventually(() -> assertEquals(KEY_COUNT, queryCache.size()));
    }

    @After
    public void tearDown() {
        factory.shutdownAll();
    }

    @Test
    public void recoversAfterSingleMemberConnectionResetWhileWriting() throws Exception {
        List<UUID> targets = List.of(uuid(member2));
        for (int attempt = 1; lostPartitions.isEmpty() && attempt <= MAX_RESET_ATTEMPTS; attempt++) {
            resetConnectionsWhileWriting(targets, false);
        }
        assertFalse("Expected at least one EventLost notification during single-member connection reset",
                lostPartitions.isEmpty());

        assertFinalConsistencyWithMap();
    }

    @Test
    public void recoversAfterAllMemberConnectionsResetWhileWriting() throws Exception {
        List<UUID> targets = List.of(uuid(member1), uuid(member2));
        resetConnectionsWhileWriting(targets, true);

        assertFinalConsistencyWithMap();
    }

    private void assertFinalConsistencyWithMap() {
        Map<Integer, Integer> removedKeyByPartition = new HashMap<>();
        for (int key = 0; key < KEY_COUNT; key++) {
            if (removedKeyByPartition.putIfAbsent(partitionByKey.get(key), key) == null) {
                map.remove(key);
            } else {
                map.put(key, FINAL_VALUE);
            }
        }

        assertTrueEventually(() -> {
            assertEquals(map.size(), queryCache.size());
            for (Integer removedKey : removedKeyByPartition.values()) {
                assertFalse("Removed key " + removedKey + " should not remain in QueryCache",
                        queryCache.containsKey(removedKey));
            }
            for (int key = 0; key < KEY_COUNT; key++) {
                assertEquals("Mismatch for key " + key + " in partition " + partitionByKey.get(key),
                        map.get(key), queryCache.get(key));
            }
        });
    }

    private void resetConnectionsWhileWriting(List<UUID> memberUuids, boolean expectFullReconnect)
            throws InterruptedException {
        CountDownLatch reconnectedLatch = new CountDownLatch(1);
        UUID lifecycleListenerId = expectFullReconnect
                ? client.getLifecycleService().addLifecycleListener((LifecycleListener) event -> {
                    if (event.getState() == LifecycleState.CLIENT_CONNECTED) {
                        reconnectedLatch.countDown();
                    }
                })
                : null;

        AtomicBoolean writing = new AtomicBoolean(true);
        Thread writer = new Thread(() -> {
            for (int value = 1; writing.get(); value++) {
                for (int key = 0; key < KEY_COUNT && writing.get(); key++) {
                    map.set(key, value);
                }
            }
        });
        writer.start();
        try {
            sleepMillis(250);
            HazelcastClientInstanceImpl clientImpl = ClientTestUtil.getHazelcastClientInstanceImpl(client);
            ClientConnectionManager connectionManager = clientImpl.getConnectionManager();
            Map<UUID, ClientConnection> closed = new HashMap<>();
            for (UUID memberUuid : memberUuids) {
                ClientConnection active = connectionManager.getActiveConnection(memberUuid);
                if (active != null) {
                    closed.put(memberUuid, active);
                }
            }
            closed.values().forEach(c -> c.close("simulated reset", new IOException("Connection reset")));

            assertTrueEventually(() -> {
                for (Map.Entry<UUID, ClientConnection> entry : closed.entrySet()) {
                    ClientConnection current = connectionManager.getActiveConnection(entry.getKey());
                    assertTrue(current != null && current != entry.getValue() && current.isAlive());
                }
            });
            if (expectFullReconnect) {
                assertOpenEventually(reconnectedLatch);
            }
            sleepMillis(250);
        } finally {
            writing.set(false);
            writer.join();
            if (lifecycleListenerId != null) {
                client.getLifecycleService().removeLifecycleListener(lifecycleListenerId);
            }
        }
    }

    private static UUID uuid(HazelcastInstance member) {
        return member.getCluster().getLocalMember().getUuid();
    }
}
