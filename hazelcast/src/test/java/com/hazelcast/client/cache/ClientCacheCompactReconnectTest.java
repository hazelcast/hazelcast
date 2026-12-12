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

package com.hazelcast.client.cache;

import com.hazelcast.cache.ICache;
import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.client.config.ClientConnectionStrategyConfig;
import com.hazelcast.client.test.ClientTestSupport;
import com.hazelcast.client.test.TestHazelcastFactory;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.test.HazelcastParallelClassRunner;
import com.hazelcast.test.annotation.ParallelJVMTest;
import com.hazelcast.test.annotation.QuickTest;
import example.serialization.EmployeeDTO;
import org.junit.After;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;

import javax.cache.Cache;
import javax.cache.CacheManager;
import javax.cache.configuration.MutableConfiguration;
import javax.cache.spi.CachingProvider;

import static com.hazelcast.cache.CacheTestSupport.createClientCachingProvider;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;

/**
 * Verifies that a client holding an {@link ICache} proxy and at least one
 * Compact schema finishes reconnecting after the cluster is restarted.
 * <p>
 * See https://github.com/hazelcast/hazelcast/issues/26668
 */
@RunWith(HazelcastParallelClassRunner.class)
@Category({QuickTest.class, ParallelJVMTest.class})
public class ClientCacheCompactReconnectTest extends ClientTestSupport {

    private final TestHazelcastFactory factory = new TestHazelcastFactory();

    @After
    public void tearDown() {
        factory.shutdownAll();
    }

    @Test
    public void clusterRestart_withCompactCacheValue_clientReconnects() {
        clusterRestart_clientReconnects(false);
    }

    @Test
    public void clusterRestart_withCompactCacheValue_asyncReconnect_clientReconnects() {
        clusterRestart_clientReconnects(true);
    }

    @Test
    public void repeatedClusterRestarts_withCompactCacheValue_clientReconnects() {
        HazelcastInstance member = factory.newHazelcastInstance();
        HazelcastInstance client = newClient(false);

        ICache<String, EmployeeDTO> cache = createCache(client);
        cache.put("employee", new EmployeeDTO(30, 1L));

        for (int i = 0; i < 2; i++) {
            ReconnectListener reconnectListener = new ReconnectListener();
            client.getLifecycleService().addLifecycleListener(reconnectListener);

            member.shutdown();
            member = factory.newHazelcastInstance();

            assertOpenEventually(reconnectListener.reconnectedLatch);
            // Entries put before the restart are gone with the old cluster,
            // but the cache proxy must be usable again after the reconnect.
            assertNull(cache.get("employee"));
            cache.put("employee-" + i, new EmployeeDTO(31 + i, 2L + i));
            assertEquals(new EmployeeDTO(31 + i, 2L + i), cache.get("employee-" + i));
        }
    }

    private void clusterRestart_clientReconnects(boolean asyncReconnect) {
        HazelcastInstance member = factory.newHazelcastInstance();
        HazelcastInstance client = newClient(asyncReconnect);

        ICache<String, EmployeeDTO> cache = createCache(client);
        // Storing a Compact serialized value registers a Compact schema in
        // the client, which is what triggers the reconnect deadlock fixed
        // for https://github.com/hazelcast/hazelcast/issues/26668
        cache.put("employee", new EmployeeDTO(30, 1L));

        ReconnectListener reconnectListener = new ReconnectListener();
        client.getLifecycleService().addLifecycleListener(reconnectListener);

        // restarting cluster
        member.shutdown();
        factory.newHazelcastInstance();

        assertOpenEventually(reconnectListener.reconnectedLatch);

        // expected to work without throwing exception
        // The entry put before the restart is gone with the old cluster,
        // but the cache proxy must be usable again after the reconnect.
        assertNull(cache.get("employee"));
        cache.put("another", new EmployeeDTO(31, 2L));
        assertEquals(new EmployeeDTO(31, 2L), cache.get("another"));
    }

    private HazelcastInstance newClient(boolean asyncReconnect) {
        ClientConfig clientConfig = new ClientConfig();
        clientConfig.getConnectionStrategyConfig().getConnectionRetryConfig()
                .setClusterConnectTimeoutMillis(Long.MAX_VALUE);
        // Short invocation timeout, so the retry loop of a failed reconnect
        // surfaces quickly instead of after the default 120 seconds.
        clientConfig.setProperty("hazelcast.client.invocation.timeout.seconds", "10");
        if (asyncReconnect) {
            clientConfig.getConnectionStrategyConfig().setReconnectMode(ClientConnectionStrategyConfig.ReconnectMode.ASYNC);
        }
        return factory.newHazelcastClient(clientConfig);
    }

    private ICache<String, EmployeeDTO> createCache(HazelcastInstance client) {
        CachingProvider cachingProvider = createClientCachingProvider(client);
        CacheManager cacheManager = cachingProvider.getCacheManager();
        MutableConfiguration<String, EmployeeDTO> config = new MutableConfiguration<String, EmployeeDTO>()
                .setTypes(String.class, EmployeeDTO.class);
        Cache<String, EmployeeDTO> cache = cacheManager
                .<String, EmployeeDTO, MutableConfiguration<String, EmployeeDTO>>createCache("chats", config);
        return (ICache<String, EmployeeDTO>) cache;
    }
}
