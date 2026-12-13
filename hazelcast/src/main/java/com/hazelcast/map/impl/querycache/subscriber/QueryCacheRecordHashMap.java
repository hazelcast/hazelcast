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

import com.hazelcast.internal.eviction.Evictable;
import com.hazelcast.internal.eviction.EvictionCandidate;
import com.hazelcast.internal.eviction.EvictionListener;
import com.hazelcast.internal.eviction.impl.strategy.sampling.SampleableEvictableStore;
import com.hazelcast.internal.serialization.Data;
import com.hazelcast.internal.serialization.SerializableByConvention;
import com.hazelcast.internal.serialization.SerializationService;
import com.hazelcast.internal.util.Clock;
import com.hazelcast.internal.util.SampleableConcurrentHashMap;
import com.hazelcast.map.impl.querycache.subscriber.record.QueryCacheRecord;

import java.lang.invoke.VarHandle;
import java.util.concurrent.atomic.LongAdder;

import static com.hazelcast.internal.tpcengine.util.ReflectionUtil.findVarHandle;
import static com.hazelcast.internal.util.ConcurrencyUtil.setMax;

/**
 * Evictable concurrent hash map implementation.
 *
 * @see SampleableConcurrentHashMap
 * @see SampleableEvictableStore
 */
@SerializableByConvention
public class QueryCacheRecordHashMap extends SampleableConcurrentHashMap<Object, QueryCacheRecord>
        implements SampleableEvictableStore<Object, QueryCacheRecord> {

    private static final VarHandle LAST_UPDATE_TIME = findVarHandle("lastUpdateTime", long.class);

    private final SerializationService serializationService;
    private final LongAdder heapCost = new LongAdder();
    private volatile long lastUpdateTime;

    public QueryCacheRecordHashMap(SerializationService serializationService, int initialCapacity) {
        super(initialCapacity);
        this.serializationService = serializationService;
    }

    @Override
    public QueryCacheRecord put(Object key, QueryCacheRecord record) {
        QueryCacheRecord oldRecord = super.put(key, record);
        long costDelta = oldRecord == null ? keyHeapCost(key) : -oldRecord.getHeapCost();
        heapCost.add(record.getHeapCost() + costDelta);
        recordUpdate();
        return oldRecord;
    }

    @Override
    public QueryCacheRecord remove(Object key) {
        QueryCacheRecord oldRecord = super.remove(key);
        if (oldRecord != null) {
            heapCost.add(-oldRecord.getHeapCost() - keyHeapCost(key));
            recordUpdate();
        }
        return oldRecord;
    }

    /**
     * Removes entries one by one, so each removal subtracts its own heap cost. An entry put concurrently is
     * either removed together with its cost or kept with it, so no locking against puts is needed.
     */
    @Override
    public void clear() {
        for (Object key : keySet()) {
            remove(key);
        }
        recordUpdate();
    }

    long getLastUpdateTime() {
        return lastUpdateTime;
    }

    /**
     * Estimates stored records, serialized keys and values. Object values use their serialized length as an estimate.
     */
    long getHeapCost() {
        // A concurrent removal's delta can be applied before its corresponding insertion's delta.
        return Math.max(0, heapCost.sum());
    }

    private static long keyHeapCost(Object key) {
        return key instanceof Data data ? data.getHeapCost() : 0;
    }

    private void recordUpdate() {
        setMax(this, LAST_UPDATE_TIME, Clock.currentTimeMillis());
    }

    /**
     * @see com.hazelcast.internal.util.SampleableConcurrentHashMap.SamplingEntry
     * @see EvictionCandidate
     */
    class QueryCacheEvictableSamplingEntry
            extends SamplingEntry<Object, QueryCacheRecord>
            implements EvictionCandidate {

        QueryCacheEvictableSamplingEntry(Object queryCacheKey, QueryCacheRecord value) {
            super(queryCacheKey, value);
        }

        @Override
        public Object getAccessor() {
            return key;
        }

        @Override
        public Evictable getEvictable() {
            return value;
        }

        @Override
        public Object getKey() {
            return serializationService.toObject(key);
        }

        @Override
        public Object getValue() {
            return serializationService.toObject(value.getValue());
        }

        @Override
        public long getCreationTime() {
            return value.getCreationTime();
        }

        @Override
        public long getLastAccessTime() {
            return value.getLastAccessTime();
        }

        @Override
        public long getHits() {
            return value.getHits();
        }
    }

    @Override
    protected QueryCacheEvictableSamplingEntry createSamplingEntry(Object queryCacheKey, QueryCacheRecord value) {
        return new QueryCacheEvictableSamplingEntry(queryCacheKey, value);
    }

    @Override
    public <C extends EvictionCandidate<Object, QueryCacheRecord>>
    boolean tryEvict(C evictionCandidate, EvictionListener<Object, QueryCacheRecord> evictionListener) {
        if (evictionCandidate == null) {
            return false;
        }
        if (remove(evictionCandidate.getAccessor()) == null) {
            return false;
        }
        if (evictionListener != null) {
            evictionListener.onEvict(evictionCandidate.getAccessor(), evictionCandidate.getEvictable(), false);
        }
        return true;
    }

    @Override
    public Iterable<QueryCacheEvictableSamplingEntry> sample(int sampleCount) {
        return super.getRandomSamples(sampleCount);
    }
}
