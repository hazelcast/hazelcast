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

package com.hazelcast.client.cache.impl;

import com.hazelcast.cache.ICache;
import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.client.config.ClientConnectionStrategyConfig.ReconnectMode;
import com.hazelcast.client.properties.ClientProperty;
import com.hazelcast.client.test.ClientTestSupport;
import com.hazelcast.client.test.TestHazelcastFactory;
import com.hazelcast.config.CacheSimpleConfig;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.core.LifecycleEvent.LifecycleState;
import com.hazelcast.test.HazelcastParallelClassRunner;
import com.hazelcast.test.annotation.ParallelJVMTest;
import com.hazelcast.test.annotation.QuickTest;
import example.serialization.EmployeeDTO;
import org.junit.After;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

@RunWith(HazelcastParallelClassRunner.class)
@Category({QuickTest.class, ParallelJVMTest.class})
public class ClientCacheCompactReconnectTest extends ClientTestSupport {

    private final TestHazelcastFactory factory = new TestHazelcastFactory();

    @After
    public void cleanup() {
        factory.terminateAll();
    }

    @Test
    public void testReconnectWithICacheAndCompactSchemas_syncReconnect() throws Exception {
        testReconnectWithICacheAndCompactSchemas(ReconnectMode.ON);
    }

    @Test
    public void testReconnectWithICacheAndCompactSchemas_asyncReconnect() throws Exception {
        testReconnectWithICacheAndCompactSchemas(ReconnectMode.ASYNC);
    }

    @Test
    public void testMultipleReconnectsWithICacheAndCompactSchemas() throws Exception {
        HazelcastInstance member1 = factory.newHazelcastInstance();

        CountDownLatch firstDisconnectLatch = new CountDownLatch(1);
        CountDownLatch firstReconnectLatch = new CountDownLatch(1);
        CountDownLatch secondDisconnectLatch = new CountDownLatch(1);
        CountDownLatch secondReconnectLatch = new CountDownLatch(1);

        ClientConfig clientConfig = new ClientConfig();
        clientConfig.setProperty(ClientProperty.INVOCATION_TIMEOUT_SECONDS.getName(), "5");
        clientConfig.getConnectionStrategyConfig().getConnectionRetryConfig()
                .setClusterConnectTimeoutMillis(Long.MAX_VALUE);

        HazelcastInstance client = factory.newHazelcastClient(clientConfig);
        client.getLifecycleService().addLifecycleListener(event -> {
            if (event.getState() == LifecycleState.CLIENT_DISCONNECTED) {
                if (firstDisconnectLatch.getCount() > 0) {
                    firstDisconnectLatch.countDown();
                } else {
                    secondDisconnectLatch.countDown();
                }
            } else if (event.getState() == LifecycleState.CLIENT_CONNECTED) {
                if (firstDisconnectLatch.getCount() == 0 && firstReconnectLatch.getCount() > 0) {
                    firstReconnectLatch.countDown();
                } else if (secondDisconnectLatch.getCount() == 0) {
                    secondReconnectLatch.countDown();
                }
            }
        });

        client.getConfig().addCacheConfig(new CacheSimpleConfig().setName("chats"));
        ICache<String, Object> cache = client.getCacheManager().getCache("chats");
        cache.put("first", new EmployeeDTO(30, 1L));

        member1.getLifecycleService().terminate();
        assertOpenEventually(firstDisconnectLatch);

        HazelcastInstance member2 = factory.newHazelcastInstance();
        assertTrue("Client should fire CLIENT_CONNECTED on first reconnect",
                firstReconnectLatch.await(15, TimeUnit.SECONDS));

        EmployeeDTO second = new EmployeeDTO(35, 2L);
        cache.put("second", second);
        assertEquals(second, cache.get("second"));

        member2.getLifecycleService().terminate();
        assertOpenEventually(secondDisconnectLatch);

        factory.newHazelcastInstance();
        assertTrue("Client should fire CLIENT_CONNECTED on second reconnect",
                secondReconnectLatch.await(15, TimeUnit.SECONDS));

        EmployeeDTO third = new EmployeeDTO(40, 3L);
        cache.put("third", third);
        assertEquals(third, cache.get("third"));
    }

    private void testReconnectWithICacheAndCompactSchemas(ReconnectMode reconnectMode) throws Exception {
        HazelcastInstance member = factory.newHazelcastInstance();

        CountDownLatch disconnectedLatch = new CountDownLatch(1);
        CountDownLatch reconnectedLatch = new CountDownLatch(1);

        ClientConfig clientConfig = new ClientConfig();
        clientConfig.setProperty(ClientProperty.INVOCATION_TIMEOUT_SECONDS.getName(), "5");
        clientConfig.getConnectionStrategyConfig().setReconnectMode(reconnectMode);
        clientConfig.getConnectionStrategyConfig().getConnectionRetryConfig()
                .setClusterConnectTimeoutMillis(Long.MAX_VALUE);

        HazelcastInstance client = factory.newHazelcastClient(clientConfig);
        client.getLifecycleService().addLifecycleListener(event -> {
            if (event.getState() == LifecycleState.CLIENT_DISCONNECTED) {
                disconnectedLatch.countDown();
            } else if (event.getState() == LifecycleState.CLIENT_CONNECTED && disconnectedLatch.getCount() == 0) {
                reconnectedLatch.countDown();
            }
        });

        client.getConfig().addCacheConfig(new CacheSimpleConfig().setName("chats"));
        ICache<String, Object> cache = client.getCacheManager().getCache("chats");
        cache.put("customer", new EmployeeDTO(30, 1L));

        member.getLifecycleService().terminate();
        assertOpenEventually(disconnectedLatch);

        factory.newHazelcastInstance();

        assertTrue("Client should reconnect and fire CLIENT_CONNECTED", reconnectedLatch.await(15, TimeUnit.SECONDS));

        EmployeeDTO updated = new EmployeeDTO(42, 2L);
        cache.put("another", updated);
        assertEquals(updated, cache.get("another"));
    }
}
