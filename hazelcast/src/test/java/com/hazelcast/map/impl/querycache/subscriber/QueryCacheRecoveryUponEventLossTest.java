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

package com.hazelcast.map.impl.querycache.subscriber;

import com.hazelcast.config.Config;
import com.hazelcast.config.MapConfig;
import com.hazelcast.config.QueryCacheConfig;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.instance.impl.Node;
import com.hazelcast.map.IMap;
import com.hazelcast.map.QueryCache;
import com.hazelcast.map.impl.MapService;
import com.hazelcast.map.impl.MapServiceContext;
import com.hazelcast.map.impl.querycache.QueryCacheContext;
import com.hazelcast.map.impl.querycache.accumulator.Accumulator;
import com.hazelcast.map.impl.querycache.accumulator.AccumulatorInfo;
import com.hazelcast.map.impl.querycache.event.DefaultQueryCacheEventData;
import com.hazelcast.map.impl.querycache.event.QueryCacheEventData;
import com.hazelcast.map.listener.EventLostListener;
import com.hazelcast.query.Predicates;
import com.hazelcast.spi.properties.ClusterProperty;
import com.hazelcast.test.HazelcastParallelClassRunner;
import com.hazelcast.test.HazelcastTestSupport;
import com.hazelcast.test.TestHazelcastInstanceFactory;
import com.hazelcast.test.annotation.ParallelJVMTest;
import com.hazelcast.test.annotation.QuickTest;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;

import java.util.Collections;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;

import static com.hazelcast.map.impl.querycache.AbstractQueryCacheTestSupport.getMap;
import static com.hazelcast.test.Accessors.getNode;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

@RunWith(HazelcastParallelClassRunner.class)
@Category({QuickTest.class, ParallelJVMTest.class})
public class QueryCacheRecoveryUponEventLossTest extends HazelcastTestSupport {

    @Test
    public void testForceConsistency() {
        TestHazelcastInstanceFactory instanceFactory = createHazelcastInstanceFactory(3);

        final String mapName = randomString();
        String queryCacheName = randomString();

        Config config = new Config();
        config.setProperty(ClusterProperty.PARTITION_COUNT.getName(), "1");

        QueryCacheConfig queryCacheConfig = new QueryCacheConfig(queryCacheName);
        queryCacheConfig.setBatchSize(1111);
        queryCacheConfig.setDelaySeconds(3);

        MapConfig mapConfig = config.getMapConfig(mapName);
        mapConfig.addQueryCacheConfig(queryCacheConfig);
        mapConfig.setBackupCount(0);

        final HazelcastInstance node = instanceFactory.newHazelcastInstance(config);
        HazelcastInstance node2 = instanceFactory.newHazelcastInstance(config);
        setTestSequencer(node, 9);
        setTestSequencer(node2, 9);

        IMap<Integer, Integer> map = getMap(node, mapName);
        node2.getMap(mapName);

        final CountDownLatch waitEventLossNotification = new CountDownLatch(1);
        final QueryCache queryCache = map.getQueryCache(queryCacheName, Predicates.sql("this > 20"), true);
        queryCache.addEntryListener((EventLostListener) event -> {
            queryCache.tryRecover();

            waitEventLossNotification.countDown();
        }, false);

        int count = 30;
        for (int i = 0; i < count; i++) {
            map.put(i, i);
        }

        assertOpenEventually(waitEventLossNotification);

        assertTrueEventually(() -> assertEquals(9, queryCache.size()));

        // re-put entries and check if broken-sequences holder map will be empty
        for (int i = 0; i < count; i++) {
            map.put(i, i);
        }

        assertTrueEventually(() -> {
            Map<Integer, Long> brokenSequences = getBrokenSequences(node, mapName, queryCache);
            assertTrue("After recovery, there should be no broken sequences left",
                    brokenSequences.isEmpty());
        });
    }

    @Test
    public void testForceConsistencyWithRealGap() {
        TestHazelcastInstanceFactory instanceFactory = createHazelcastInstanceFactory(3);

        String mapName = randomString();
        String queryCacheName = randomString();
        Config config = createQueryCacheConfig(mapName, queryCacheName, 1111, 3, -1);

        HazelcastInstance node = instanceFactory.newHazelcastInstance(config);
        HazelcastInstance node2 = instanceFactory.newHazelcastInstance(config);
        setGapSubscriberContext(node, 3L, 4L);
        setGapSubscriberContext(node2, 3L, 4L);

        IMap<Integer, Integer> map = getMap(node, mapName);
        node2.getMap(mapName);

        CountDownLatch waitEventLossNotification = new CountDownLatch(1);
        QueryCache<Integer, Integer> queryCache = map.getQueryCache(queryCacheName, Predicates.sql("this > 20"), true);
        queryCache.addEntryListener((EventLostListener) event -> {
            queryCache.tryRecover();
            waitEventLossNotification.countDown();
        }, false);

        int count = 30;
        for (int i = 0; i < count; i++) {
            map.put(i, i);
        }

        assertOpenEventually(waitEventLossNotification);

        assertTrueEventually(() -> {
            assertEquals(9, queryCache.size());
            for (int i = 21; i < count; i++) {
                assertEquals(Integer.valueOf(i), queryCache.get(i));
            }
        });

        assertTrueEventually(() -> {
            Map<Integer, Long> brokenSequences = getBrokenSequences(node, mapName, queryCache);
            assertTrue("After recovery, there should be no broken sequences left",
                    brokenSequences.isEmpty());
        });
    }

    @Test
    public void testTryRecoverReturnsFalseWhenExpectedSequenceEvicted() {
        TestHazelcastInstanceFactory instanceFactory = createHazelcastInstanceFactory(1);

        String mapName = randomString();
        String queryCacheName = randomString();
        Config config = createQueryCacheConfig(mapName, queryCacheName, 1, 0, 4);

        HazelcastInstance node = instanceFactory.newHazelcastInstance(config);
        setGapSubscriberContext(node, 1L, 2L, 3L, 4L, 5L);

        IMap<Integer, Integer> map = getMap(node, mapName);
        CountDownLatch eventLostLatch = new CountDownLatch(1);
        QueryCache<Integer, Integer> queryCache = map.getQueryCache(queryCacheName, Predicates.alwaysTrue(), true);
        queryCache.addEntryListener((EventLostListener) event -> eventLostLatch.countDown(), false);

        for (int i = 0; i < 6; i++) {
            map.put(i, i);
        }

        assertOpenEventually(eventLostLatch);
        assertFalse("tryRecover() must return false when the first missing sequence is no longer in the buffer",
                queryCache.tryRecover());
    }

    @Test
    public void testPublisherRestartLowerSequenceRaisesEventLost() {
        TestHazelcastInstanceFactory instanceFactory = createHazelcastInstanceFactory(1);

        String mapName = randomString();
        String queryCacheName = randomString();
        Config config = createQueryCacheConfig(mapName, queryCacheName, 1, 0, -1);

        HazelcastInstance node = instanceFactory.newHazelcastInstance(config);
        IMap<Integer, Integer> map = getMap(node, mapName);

        AtomicInteger eventLostCount = new AtomicInteger();
        QueryCache<Integer, Integer> queryCache = map.getQueryCache(queryCacheName, Predicates.alwaysTrue(), true);
        queryCache.addEntryListener((EventLostListener) event -> eventLostCount.incrementAndGet(), false);

        for (int i = 0; i < 5; i++) {
            map.put(i, i);
        }

        assertTrueEventually(() -> assertEquals(5, queryCache.size()));

        SubscriberAccumulator accumulator = getSubscriberAccumulator(node, mapName, queryCache);
        DefaultQueryCacheEventData restartedEvent = new DefaultQueryCacheEventData();
        restartedEvent.setPartitionId(0);
        restartedEvent.setSequence(1L);
        accumulator.accumulate(restartedEvent);

        assertTrueEventually(() -> assertEquals(1, eventLostCount.get()));
        assertEquals(Long.valueOf(6L), accumulator.getBrokenSequences().get(0));
    }

    private Config createQueryCacheConfig(String mapName, String queryCacheName,
                                          int batchSize, int delaySeconds, int bufferSize) {
        Config config = new Config();
        config.setProperty(ClusterProperty.PARTITION_COUNT.getName(), "1");

        QueryCacheConfig queryCacheConfig = new QueryCacheConfig(queryCacheName);
        queryCacheConfig.setBatchSize(batchSize);
        queryCacheConfig.setDelaySeconds(delaySeconds);
        if (bufferSize > 0) {
            queryCacheConfig.setBufferSize(bufferSize);
        }

        MapConfig mapConfig = config.getMapConfig(mapName);
        mapConfig.addQueryCacheConfig(queryCacheConfig);
        mapConfig.setBackupCount(0);
        return config;
    }

    private void setGapSubscriberContext(HazelcastInstance instance, long... droppedSequences) {
        Node node = getNode(instance);
        MapService service = node.getNodeEngine().getService(MapService.SERVICE_NAME);
        QueryCacheContext queryCacheContext = service.getMapServiceContext().getQueryCacheContext();
        queryCacheContext.setSubscriberContext(new GapSubscriberContext(queryCacheContext, droppedSequences));
    }

    private void setTestSequencer(HazelcastInstance instance, int eventCount) {
        Node node = getNode(instance);
        MapService service = node.getNodeEngine().getService(MapService.SERVICE_NAME);
        MapServiceContext mapServiceContext = service.getMapServiceContext();
        QueryCacheContext queryCacheContext = mapServiceContext.getQueryCacheContext();
        queryCacheContext.setSubscriberContext(new TestSubscriberContext(queryCacheContext, eventCount, true));
    }

    private Map<Integer, Long> getBrokenSequences(HazelcastInstance instance, String mapName, QueryCache queryCache) {
        SubscriberAccumulator subscriberAccumulator = getSubscriberAccumulator(instance, mapName, queryCache);
        if (subscriberAccumulator == null) {
            return Collections.emptyMap();
        }
        return subscriberAccumulator.getBrokenSequences();
    }

    private SubscriberAccumulator getSubscriberAccumulator(HazelcastInstance instance, String mapName, QueryCache queryCache) {
        Node node = getNode(instance);
        MapService service = node.getNodeEngine().getService(MapService.SERVICE_NAME);
        MapServiceContext mapServiceContext = service.getMapServiceContext();
        QueryCacheContext context = mapServiceContext.getQueryCacheContext();

        SubscriberContext subscriberContext = context.getSubscriberContext();
        MapSubscriberRegistry mapSubscriberRegistry = subscriberContext.getMapSubscriberRegistry();

        SubscriberRegistry subscriberRegistry = mapSubscriberRegistry.getOrNull(mapName);
        if (subscriberRegistry == null) {
            return null;
        }

        String cacheId = ((InternalQueryCache) queryCache).getCacheId();
        Accumulator accumulator = subscriberRegistry.getOrNull(cacheId);
        if (accumulator == null) {
            return null;
        }

        return (SubscriberAccumulator) accumulator;
    }

    private static class GapSubscriberContext extends NodeSubscriberContext {

        private final MapSubscriberRegistry mapSubscriberRegistry;

        GapSubscriberContext(QueryCacheContext context, long... droppedSequences) {
            super(context);
            this.mapSubscriberRegistry = new MapSubscriberRegistry(context) {
                @Override
                protected SubscriberRegistry createSubscriberRegistry(String mapName) {
                    return new SubscriberRegistry(getContext(), mapName) {
                        @Override
                        protected SubscriberAccumulatorFactory createSubscriberAccumulatorFactory() {
                            return new SubscriberAccumulatorFactory(getContext()) {
                                @Override
                                public Accumulator createAccumulator(AccumulatorInfo info) {
                                    return new GapSubscriberAccumulator(getContext(), info, droppedSequences);
                                }
                            };
                        }
                    };
                }
            };
        }

        @Override
        public MapSubscriberRegistry getMapSubscriberRegistry() {
            return mapSubscriberRegistry;
        }
    }

    private static class GapSubscriberAccumulator extends SubscriberAccumulator {

        private final Set<Long> toDrop = ConcurrentHashMap.newKeySet();

        GapSubscriberAccumulator(QueryCacheContext context, AccumulatorInfo info, long... droppedSequences) {
            super(context, info);
            for (long seq : droppedSequences) {
                toDrop.add(seq);
            }
        }

        @Override
        public void accumulate(QueryCacheEventData event) {
            if (toDrop.remove(event.getSequence())) {
                return;
            }
            super.accumulate(event);
        }
    }
}
