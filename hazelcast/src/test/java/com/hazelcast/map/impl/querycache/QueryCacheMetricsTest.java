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

package com.hazelcast.map.impl.querycache;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.client.test.TestHazelcastFactory;
import com.hazelcast.config.Config;
import com.hazelcast.config.InMemoryFormat;
import com.hazelcast.config.QueryCacheConfig;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.internal.metrics.LongGauge;
import com.hazelcast.internal.metrics.MetricDescriptor;
import com.hazelcast.internal.metrics.MetricsRegistry;
import com.hazelcast.internal.metrics.collectors.MetricsCollector;
import com.hazelcast.internal.util.Clock;
import com.hazelcast.map.IMap;
import com.hazelcast.map.QueryCache;
import com.hazelcast.map.listener.EntryAddedListener;
import com.hazelcast.query.Predicates;
import com.hazelcast.test.HazelcastParallelClassRunner;
import com.hazelcast.test.HazelcastTestSupport;
import com.hazelcast.test.annotation.QuickTest;
import org.junit.After;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;

import java.util.HashMap;
import java.util.Map;
import java.util.Set;

import static com.hazelcast.client.impl.clientside.ClientTestUtil.getHazelcastClientInstanceImpl;
import static com.hazelcast.test.Accessors.getNodeEngineImpl;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

@RunWith(HazelcastParallelClassRunner.class)
@Category(QuickTest.class)
public class QueryCacheMetricsTest extends HazelcastTestSupport {

    private static final String MAP_NAME = "map";
    private static final String CACHE_NAME = "cache";

    private final TestHazelcastFactory factory = new TestHazelcastFactory();

    @After
    public void tearDown() {
        factory.shutdownAll();
    }

    @Test
    public void collectsMemberQueryCacheMetrics() {
        HazelcastInstance member = factory.newHazelcastInstance();
        assertQueryCacheMetrics(member, getNodeEngineImpl(member).getMetricsRegistry());
    }

    @Test
    public void collectsClientQueryCacheMetrics() {
        factory.newHazelcastInstance();
        ClientConfig config = new ClientConfig();
        config.getMetricsConfig().setEnabled(true);
        HazelcastInstance client = factory.newHazelcastClient(config);
        assertQueryCacheMetrics(client, getHazelcastClientInstanceImpl(client).getMetricsRegistry());
    }

    @Test
    public void estimatesObjectHeapCostOnReplacementAndRemoval() {
        Config config = new Config();
        config.getMapConfig(MAP_NAME).addQueryCacheConfig(new QueryCacheConfig(CACHE_NAME)
                .setInMemoryFormat(InMemoryFormat.OBJECT));
        HazelcastInstance member = factory.newHazelcastInstance(config);
        MetricsRegistry registry = getNodeEngineImpl(member).getMetricsRegistry();
        IMap<Integer, String> map = member.getMap(MAP_NAME);
        map.put(1, "initial");
        map.getQueryCache(CACHE_NAME, Predicates.alwaysTrue(), true);
        long initialCost = collectMetrics(registry).get("heapCost");

        map.put(1, "a longer replacement value");
        assertTrueEventually(() -> assertTrue(collectMetrics(registry).get("heapCost") > initialCost));

        map.remove(1);
        assertTrueEventually(() -> assertEquals(0, collectMetrics(registry).get("heapCost").longValue()));
    }

    @Test
    public void distinguishesGaugesForSameNamedCaches() {
        HazelcastInstance member = factory.newHazelcastInstance();
        MetricsRegistry registry = getNodeEngineImpl(member).getMetricsRegistry();
        IMap<Integer, String> first = member.getMap(MAP_NAME);
        IMap<Integer, String> second = member.getMap("other-map");
        first.put(1, "one");
        second.putAll(Map.of(1, "one", 2, "two"));
        first.getQueryCache(CACHE_NAME, Predicates.alwaysTrue(), true);
        second.getQueryCache(CACHE_NAME, Predicates.alwaysTrue(), true);

        LongGauge firstCount = registry.newLongGauge("cqc[map].entryCount");
        LongGauge secondCount = registry.newLongGauge("cqc[other-map].entryCount");
        collectMetrics(registry);
        assertEquals(1L, firstCount.read());
        assertEquals(2L, secondCount.read());
    }

    private void assertQueryCacheMetrics(HazelcastInstance instance, MetricsRegistry registry) {
        IMap<Integer, String> map = instance.getMap(MAP_NAME);
        map.put(1, "initial");
        QueryCache<Integer, String> cache = map.getQueryCache(CACHE_NAME, Predicates.alwaysTrue(), true);
        Map<String, Long> initial = collectMetrics(registry);
        assertEquals(7, initial.size());
        assertTrue(initial.get("creationTime") > 0);
        assertTrue(initial.get("lastUpdateTime") >= initial.get("creationTime"));
        assertEquals(0L, initial.get("lastAccessTime").longValue());
        assertEquals(0L, initial.get("getCount").longValue());
        assertEquals(0L, initial.get("numberOfEventsPublished").longValue());
        assertEquals(1L, initial.get("entryCount").longValue());
        assertTrue(initial.get("heapCost") > 0);

        assertNull(cache.get(2));
        assertEquals(Map.of(1, "initial"), cache.getAll(Set.of(1, 2)));
        Map<String, Long> afterReads = collectMetrics(registry);
        assertEquals(2L, afterReads.get("getCount").longValue());
        assertTrue(afterReads.get("lastAccessTime") >= initial.get("creationTime"));
        assertEquals(initial.get("lastUpdateTime"), afterReads.get("lastUpdateTime"));

        EntryAddedListener<Integer, String> listener = event -> { };
        cache.addEntryListener(listener, Predicates.alwaysTrue(), 42, true);
        assertTrueEventually(() -> assertTrue(Clock.currentTimeMillis() > initial.get("lastUpdateTime")));
        map.put(1, "a longer replacement value");
        assertTrueEventually(() -> {
            Map<String, Long> afterUpdate = collectMetrics(registry);
            assertTrue(afterUpdate.get("heapCost") > initial.get("heapCost"));
            assertTrue(afterUpdate.get("lastUpdateTime") > initial.get("lastUpdateTime"));
            assertEquals(0L, afterUpdate.get("numberOfEventsPublished").longValue());
        });

        cache.addEntryListener(listener, Predicates.alwaysTrue(), 2, true);
        cache.addEntryListener(listener, Predicates.alwaysTrue(), 2, true);
        map.put(2, "new");
        assertTrueEventually(() -> {
            Map<String, Long> afterAdd = collectMetrics(registry);
            assertEquals(2L, afterAdd.get("entryCount").longValue());
            assertEquals(1L, afterAdd.get("numberOfEventsPublished").longValue());
            assertTrue(afterAdd.get("heapCost") > initial.get("heapCost"));
        });

        map.clear();
        assertTrueEventually(() -> {
            Map<String, Long> afterClear = collectMetrics(registry);
            assertEquals(0L, afterClear.get("entryCount").longValue());
            assertEquals(0L, afterClear.get("heapCost").longValue());
        });

        cache.destroy();
        assertTrue(collectMetrics(registry).isEmpty());
    }

    private Map<String, Long> collectMetrics(MetricsRegistry registry) {
        Map<String, Long> metrics = new HashMap<>();
        registry.collect(new MetricsCollector() {
            @Override
            public void collectLong(MetricDescriptor descriptor, long value) {
                if ("cqc".equals(descriptor.prefix())) {
                    assertEquals(CACHE_NAME, descriptor.tagValue("cache"));
                    metrics.put(descriptor.metric(), value);
                }
            }

            @Override
            public void collectDouble(MetricDescriptor descriptor, double value) {
            }

            @Override
            public void collectException(MetricDescriptor descriptor, Exception exception) {
                if ("cqc".equals(descriptor.prefix())) {
                    throw new AssertionError(exception);
                }
            }

            @Override
            public void collectNoValue(MetricDescriptor descriptor) {
            }
        });
        return metrics;
    }
}
