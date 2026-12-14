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

import com.hazelcast.cluster.Member;
import com.hazelcast.core.EntryEventType;
import com.hazelcast.internal.serialization.Data;
import com.hazelcast.internal.serialization.SerializationService;
import com.hazelcast.map.EventLostEvent;
import com.hazelcast.map.IMapEvent;
import com.hazelcast.map.MapEvent;
import com.hazelcast.map.QueryCache;
import com.hazelcast.map.impl.DataAwareEntryEvent;
import com.hazelcast.map.impl.EntryEventFilter;
import com.hazelcast.map.impl.event.EventData;
import com.hazelcast.map.impl.querycache.QueryCacheContext;
import com.hazelcast.map.impl.querycache.QueryCacheEventService;
import com.hazelcast.map.impl.querycache.event.LocalCacheWideEventData;
import com.hazelcast.map.impl.querycache.event.LocalEntryEventData;
import com.hazelcast.map.impl.querycache.subscriber.record.QueryCacheRecord;
import com.hazelcast.spi.impl.eventservice.EventFilter;

/**
 * Helper class for publishing events to {@code QueryCache} listeners.
 */
public final class EventPublisherHelper {

    private EventPublisherHelper() {
    }

    /**
     * Publishes event upon a change on a key in {@code QueryCache}.
     *
     * @param cache         the cache that owns the entry
     * @param queryCacheKey the entry's key
     * @param dataNewValue  the value in {@code Data} format
     * @param oldRecord     the previous record
     * @param eventType     the type of event
     */
    static void publishEntryEvent(AbstractInternalQueryCache cache, Object queryCacheKey, Data dataNewValue,
                                  QueryCacheRecord oldRecord, EntryEventType eventType) {
        if (!hasListener(cache)) {
            return;
        }

        Data dataKey = cache.context.getSerializationService().toData(queryCacheKey);
        Object oldValue = getOldValue(oldRecord);
        LocalEntryEventData eventData = createLocalEntryEventData(cache.cacheId, dataKey, dataNewValue, oldValue,
                eventType.getType(), -1, cache.context, cache.mapName);
        publish(cache, eventData, dataKey.hashCode());
    }

    public static boolean hasListener(QueryCache queryCache) {
        AbstractInternalQueryCache cache = (AbstractInternalQueryCache) queryCache;
        return cache.getEventService().hasListener(cache.mapName, cache.cacheId);
    }

    /**
     * As a result of map-wide events like {@link EntryEventType#CLEAR_ALL} or {@link EntryEventType#EVICT_ALL}
     * we also publish a matching event for query-cache listeners.
     */
    static void publishCacheWideEvent(InternalQueryCache queryCache,
                                      int numberOfEntriesAffected,
                                      EntryEventType eventType) {
        if (!hasListener(queryCache)) {
            return;
        }

        AbstractInternalQueryCache cache = (AbstractInternalQueryCache) queryCache;
        LocalCacheWideEventData eventData = new LocalCacheWideEventData(
                cache.cacheId, eventType.getType(), numberOfEntriesAffected, cache.mapName);
        publish(cache, eventData, cache.cacheId.hashCode());
    }

    private static Object getOldValue(QueryCacheRecord oldRecord) {
        return oldRecord == null ? null : oldRecord.getValue();
    }

    private static LocalEntryEventData createLocalEntryEventData(String cacheId, Data dataKey, Data dataNewValue,
                                                                 Object oldValue, int eventType,
                                                                 int partitionId, QueryCacheContext context, String mapName) {
        SerializationService serializationService = context.getSerializationService();
        return new LocalEntryEventData(serializationService, cacheId, eventType, dataKey, oldValue, dataNewValue,
                partitionId, mapName);
    }

    static void publishEventLost(InternalQueryCache queryCache, int partitionId) {
        AbstractInternalQueryCache cache = (AbstractInternalQueryCache) queryCache;
        LocalEntryEventData eventData = createLocalEntryEventData(cache.cacheId, null, null, null,
                EventLostEvent.EVENT_TYPE, partitionId, cache.context, cache.mapName);
        publish(cache, eventData, cache.cacheId.hashCode());
    }

    private static void publish(AbstractInternalQueryCache cache, EventData eventData, int orderKey) {
        QueryCacheEventService eventService = cache.getEventService();
        if (eventService.publish(cache.mapName, cache.cacheId, eventData, orderKey, cache.extractors)) {
            cache.recordEventPublication();
        }
    }

    public static IMapEvent createIMapEvent(EventData eventData, EventFilter filter, Member member,
                                            SerializationService serializationService) {
        String source = eventData.getSource();
        int eventType = eventData.getEventType();

        if (eventType == EventLostEvent.EVENT_TYPE) {
            LocalEntryEventData localEventData = (LocalEntryEventData) eventData;
            int partitionId = localEventData.getPartitionId();
            return new EventLostEvent(source, null, partitionId);
        }

        if (eventType == EntryEventType.CLEAR_ALL.getType() || eventType == EntryEventType.EVICT_ALL.getType()) {
            LocalCacheWideEventData localCacheWideEventData = (LocalCacheWideEventData) eventData;
            int numberOfEntriesAffected = localCacheWideEventData.getNumberOfEntriesAffected();
            return new MapEvent(source, null, eventType, numberOfEntriesAffected);
        }

        LocalEntryEventData localEntryEventData = (LocalEntryEventData) eventData;
        Data dataKey = localEntryEventData.getKeyData();
        Data dataNewValue = localEntryEventData.getValueData();
        Data dataOldValue = localEntryEventData.getOldValueData();
        boolean includeValue = isIncludeValue(filter);
        return new DataAwareEntryEvent(member, eventType, source, dataKey,
                (includeValue ? dataNewValue : null),
                (includeValue ? dataOldValue : null),
                null,
                serializationService);
    }

    private static boolean isIncludeValue(EventFilter filter) {
        if (filter instanceof EntryEventFilter eventFilter) {
            return eventFilter.isIncludeValue();
        }
        return true;
    }
}
