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

package com.hazelcast.map.impl.querycache.subscriber.record;

import com.hazelcast.internal.serialization.Data;
import com.hazelcast.internal.serialization.SerializationService;

import static com.hazelcast.internal.util.JVMUtil.REFERENCE_COST_IN_BYTES;

/**
 * Represents a record with {@link Data} key and value.
 */
class DataQueryCacheRecord extends AbstractQueryCacheRecord {

    private final Data valueData;

    private final SerializationService serializationService;

    DataQueryCacheRecord(Data valueData, SerializationService serializationService) {
        this.valueData = valueData;
        this.serializationService = serializationService;
    }

    @Override
    public Object getValue() {
        return serializationService.toObject(valueData);
    }

    @Override
    public long getHeapCost() {
        return RECORD_HEAP_COST + REFERENCE_COST_IN_BYTES + (valueData == null ? 0 : valueData.getHeapCost());
    }

    @Override
    public Object getRawValue() {
        return valueData;
    }
}
