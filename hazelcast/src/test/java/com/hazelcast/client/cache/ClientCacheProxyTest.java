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
import com.hazelcast.client.config.ClientConnectionStrategyConfig.ReconnectMode;
import com.hazelcast.client.impl.clientside.HazelcastClientInstanceImpl;
import com.hazelcast.client.impl.connection.ClientConnection;
import com.hazelcast.client.properties.ClientProperty;
import com.hazelcast.client.test.ClientTestSupport;
import com.hazelcast.client.test.TestHazelcastFactory;
import com.hazelcast.config.CacheSimpleConfig;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.nio.serialization.genericrecord.GenericRecord;
import com.hazelcast.nio.serialization.genericrecord.GenericRecordBuilder;
import com.hazelcast.test.HazelcastParallelClassRunner;
import com.hazelcast.test.annotation.ParallelJVMTest;
import com.hazelcast.test.annotation.QuickTest;
import org.junit.After;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;

import javax.cache.CacheManager;
import javax.cache.configuration.CompleteConfiguration;
import javax.cache.configuration.MutableConfiguration;
import javax.cache.spi.CachingProvider;

import static com.hazelcast.cache.CacheTestSupport.createClientCachingProvider;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;

@RunWith(HazelcastParallelClassRunner.class)
@Category({QuickTest.class, ParallelJVMTest.class})
public class ClientCacheProxyTest extends ClientTestSupport {

    private final TestHazelcastFactory factory = new TestHazelcastFactory();

    @After
    public void tearDown() {
        factory.shutdownAll();
    }

    @Test
    public void clusterRestart_proxyRemainsUsableOnClient() {
        HazelcastInstance instance = factory.newHazelcastInstance();
        ClientConfig clientConfig = new ClientConfig();
        clientConfig.getConnectionStrategyConfig().getConnectionRetryConfig().setClusterConnectTimeoutMillis(Long.MAX_VALUE);
        HazelcastInstance client = factory.newHazelcastClient(clientConfig);

        CachingProvider cachingProvider = createClientCachingProvider(client);

        CacheManager cacheManager = cachingProvider.getCacheManager();

        CompleteConfiguration<String, String> config =
                new MutableConfiguration<String, String>()
                        .setTypes(String.class, String.class);

        javax.cache.Cache<String, String> cache = cacheManager.createCache("example", config);
        //restarting cluster
        ReconnectListener reconnectListener = new ReconnectListener();
        client.getLifecycleService().addLifecycleListener(reconnectListener);

        instance.shutdown();
        factory.newHazelcastInstance();

        assertOpenEventually(reconnectListener.reconnectedLatch);

        //expected to work without throwing exception
        assertNull(cache.get("key"));

    }

    @Test
    public void clientRestart_proxyRemainsUsableOnClient() {
        factory.newHazelcastInstance();

        HazelcastInstance client = factory.newHazelcastClient();
        CachingProvider cachingProvider = createClientCachingProvider(client);
        CacheManager cacheManager = cachingProvider.getCacheManager();
        CompleteConfiguration<String, String> config =
                new MutableConfiguration<String, String>()
                        .setTypes(String.class, String.class);
        String cacheName = "example";
        cacheManager.createCache(cacheName, config);

        //restarting client and getting already created cache
        client.shutdown();
        client = factory.newHazelcastClient();
        cachingProvider = createClientCachingProvider(client);
        cacheManager = cachingProvider.getCacheManager();
        javax.cache.Cache<String, String> cache = cacheManager.getCache(cacheName);

        //expected to work without throwing exception
        assertNull(cache.get("key"));
    }

    @Test
    public void clusterRestart_withCompactSchema_proxyRemainsUsableOnClient() {
        assertCacheUsableAfterReconnectWithCompact(ReconnectMode.ON, true);
    }

    @Test
    public void clusterRestart_withCompactSchema_asyncReconnect_proxyRemainsUsableOnClient() {
        assertCacheUsableAfterReconnectWithCompact(ReconnectMode.ASYNC, true);
    }

    @Test
    public void sameClusterReconnect_withCompactSchema_proxyRemainsUsableOnClient() {
        assertCacheUsableAfterReconnectWithCompact(ReconnectMode.ON, false);
    }

    private void assertCacheUsableAfterReconnectWithCompact(ReconnectMode reconnectMode, boolean restartCluster) {
        HazelcastInstance instance = factory.newHazelcastInstance();
        ClientConfig clientConfig = new ClientConfig();
        clientConfig.setProperty(ClientProperty.INVOCATION_TIMEOUT_SECONDS.getName(), "2");
        clientConfig.getConnectionStrategyConfig().setReconnectMode(reconnectMode);
        clientConfig.getConnectionStrategyConfig().getConnectionRetryConfig()
                .setClusterConnectTimeoutMillis(Long.MAX_VALUE);

        HazelcastInstance client = factory.newHazelcastClient(clientConfig);
        client.getConfig().addCacheConfig(new CacheSimpleConfig().setName("compact-cache"));
        ICache<String, GenericRecord> cache = client.getCacheManager().getCache("compact-cache");
        GenericRecord value = GenericRecordBuilder.compact("Person")
                .setString("name", "alice")
                .build();
        cache.put("k1", value);

        ReconnectListener reconnectListener = new ReconnectListener();
        client.getLifecycleService().addLifecycleListener(reconnectListener);

        if (restartCluster) {
            instance.shutdown();
            factory.newHazelcastInstance();
        } else {
            HazelcastClientInstanceImpl clientImpl = getHazelcastClientInstanceImpl(client);
            for (ClientConnection connection : clientImpl.getConnectionManager().getActiveConnections()) {
                connection.close("test disconnect", null);
            }
        }

        assertOpenEventually(reconnectListener.reconnectedLatch, 15);
        cache.put("k2", value);
        assertEquals("alice", cache.get("k2").getString("name"));
    }
}

