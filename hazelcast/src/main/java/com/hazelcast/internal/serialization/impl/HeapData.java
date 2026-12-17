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

package com.hazelcast.internal.serialization.impl;

import com.hazelcast.internal.memory.impl.MemoryCompareUtil;
import com.hazelcast.internal.nio.Bits;
import com.hazelcast.internal.serialization.Data;
import com.hazelcast.internal.util.HashUtil;

import java.util.Arrays;

import static com.hazelcast.internal.memory.GlobalMemoryAccessorRegistry.MEM_AVAILABLE;
import static com.hazelcast.internal.memory.HeapMemoryAccessor.ARRAY_BYTE_BASE_OFFSET;
import static com.hazelcast.internal.memory.impl.MemoryCompareUtil.UNALIGNED_ACCESS_ALLOWED;
import static com.hazelcast.internal.memory.impl.MemoryCompareUtil.arrayEqualsReverse;
import static com.hazelcast.internal.serialization.impl.SerializationConstants.CONSTANT_TYPE_NULL;
import static com.hazelcast.internal.util.JVMUtil.OBJECT_HEADER_SIZE;
import static com.hazelcast.internal.util.JVMUtil.REFERENCE_COST_IN_BYTES;

/**
 * A {@link Data} implementation where the content lives on the heap.
 */
public class HeapData implements Data {
    // type and partition_hash are always written with BIG_ENDIAN byte-order
    public static final int PARTITION_HASH_OFFSET = 0;
    public static final int TYPE_OFFSET = 4;
    public static final int DATA_OFFSET = 8;

    public static final int HEAP_DATA_OVERHEAD = DATA_OFFSET;

    // fallback value assumes 8 or 12B object header and 4B length
    private static final int ARRAY_HEADER_SIZE_IN_BYTES = ARRAY_BYTE_BASE_OFFSET > 0
             ? ARRAY_BYTE_BASE_OFFSET : OBJECT_HEADER_SIZE + 4;

    private static final HashUtil.LoadStrategy<byte[]> BYTE_ARRAY_LOADER = new HashUtil.WideByteArrayLoadStrategy();

    protected byte[] payload;

    public HeapData() {
    }

    public HeapData(byte[] payload) {
        if (payload != null && payload.length > 0 && payload.length < HEAP_DATA_OVERHEAD) {
            throw new IllegalArgumentException(
                    "Data should be either empty or should contain more than " + HeapData.HEAP_DATA_OVERHEAD + " bytes! -> "
                            + Arrays.toString(payload));
        }
        this.payload = payload;
    }

    @Override
    public int dataSize() {
        return Math.max(totalSize() - HEAP_DATA_OVERHEAD, 0);
    }

    @Override
    public int totalSize() {
        return payload != null ? payload.length : 0;
    }

    @Override
    public void copyTo(byte[] dest, int destPos) {
        if (totalSize() > 0) {
            System.arraycopy(payload, 0, dest, destPos, payload.length);
        }
    }

    @Override
    public int getPartitionHash() {
        if (hasPartitionHash()) {
            return Bits.readIntB(payload, PARTITION_HASH_OFFSET);
        }
        return hashCode();
    }

    @Override
    public boolean hasPartitionHash() {
        return payload != null && payload.length >= HEAP_DATA_OVERHEAD && Bits.readIntB(payload, PARTITION_HASH_OFFSET) != 0;
    }

    @Override
    public byte[] toByteArray() {
        return payload;
    }

    @Override
    public int getType() {
        if (totalSize() == 0) {
            return CONSTANT_TYPE_NULL;
        }
        return Bits.readIntB(payload, TYPE_OFFSET);
    }

    @Override
    public int getHeapCost() {
        return OBJECT_HEADER_SIZE
                + REFERENCE_COST_IN_BYTES
                + (payload != null ? ARRAY_HEADER_SIZE_IN_BYTES + payload.length : 0);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof Data data)) {
            return false;
        }

        return equals(this, data);
    }

    private static boolean equals(HeapData data1, Data data2) {
        int totalSize1 = data1.totalSize();
        int totalSize2 = data2.totalSize();

        if (totalSize1 == 0) {
            // LHS is "short null"
            // should be equal to short and canonical null
            if (data2 instanceof HeapData heapData2) {
                return totalSize2 == 0 || (totalSize2 == HEAP_DATA_OVERHEAD && heapData2.isNullType());
            } else {
                return totalSize2 == 0 || (totalSize2 == HEAP_DATA_OVERHEAD && data2.getType() == CONSTANT_TYPE_NULL);
            }
        }
        if (totalSize2 == 0) {
            // RHS is "short null"
            // LHS may be canonical or non-canonical null, but cannot be short null
            return totalSize1 == HEAP_DATA_OVERHEAD && data1.isNullType();
        }

        if (totalSize1 != totalSize2) {
            return false;
        }

        // Note: if data2 represents off-heap data this implementation is inefficient,
        // comparison order should be reversed or dedicated off-heap comparison method used.
        return equals(data1.payload, data2.toByteArray(), totalSize1);
    }

    private static boolean equals(byte[] data1, byte[] data2, int length) {
        if (MEM_AVAILABLE && UNALIGNED_ACCESS_ALLOWED) {
            return MemoryCompareUtil.memEquals(
                    BYTE_ARRAY_LOADER, data1, TYPE_OFFSET,
                    BYTE_ARRAY_LOADER, data2, TYPE_OFFSET,
                    // include type in comparison
                    length - TYPE_OFFSET);
        }
        return arrayEqualsReverse(data1, data2, TYPE_OFFSET, length - TYPE_OFFSET);
    }

    @Override
    public int hashCode() {
        return HashUtil.MurmurHash3_x86_32(payload, DATA_OFFSET, dataSize());
    }

    @Override
    public long hash64() {
        return HashUtil.MurmurHash3_x64_64(payload, DATA_OFFSET, dataSize());
    }

    @Override
    public boolean isPortable() {
        return SerializationConstants.CONSTANT_TYPE_PORTABLE == getType();
    }

    @Override
    public boolean isJson() {
        return SerializationConstants.JAVASCRIPT_JSON_SERIALIZATION_TYPE == getType();
    }

    @Override
    public boolean isCompact() {
        return SerializationConstants.TYPE_COMPACT == getType();
    }

    private boolean isNullType() {
        assert payload.length >= HeapData.HEAP_DATA_OVERHEAD : "data is too short";

        // assumes that CONSTANT_TYPE_NULL is 0 which is the same regardless of endianness
        if (MEM_AVAILABLE) {
            return CONSTANT_TYPE_NULL == BYTE_ARRAY_LOADER.getInt(payload, HeapData.TYPE_OFFSET);
        } else {
            return payload[TYPE_OFFSET] == 0
                    && payload[TYPE_OFFSET + 1] == 0
                    && payload[TYPE_OFFSET + 2] == 0
                    && payload[TYPE_OFFSET + 3] == 0;
        }
    }

    @Override
    public String toString() {
        return "HeapData{"
                + "type=" + getType()
                + ", hashCode=" + hashCode()
                + ", partitionHash=" + getPartitionHash()
                + ", totalSize=" + totalSize()
                + ", dataSize=" + dataSize()
                + ", heapCost=" + getHeapCost()
                + '}';
    }
}
