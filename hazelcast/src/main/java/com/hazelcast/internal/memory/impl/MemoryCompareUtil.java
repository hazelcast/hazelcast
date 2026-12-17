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

package com.hazelcast.internal.memory.impl;

import com.hazelcast.internal.nio.Bits;
import com.hazelcast.internal.util.HashUtil;

import javax.annotation.Nonnull;

import static com.hazelcast.internal.memory.GlobalMemoryAccessorRegistry.AMEM;
import static com.hazelcast.internal.memory.GlobalMemoryAccessorRegistry.MEM;
import static com.hazelcast.internal.memory.impl.AlignmentUtil.IS_PLATFORM_BIG_ENDIAN;
import static com.hazelcast.internal.nio.Bits.INT_SIZE_IN_BYTES;
import static com.hazelcast.internal.nio.Bits.LONG_SIZE_IN_BYTES;

public class MemoryCompareUtil {
    public static final boolean UNALIGNED_ACCESS_ALLOWED = AlignmentUtil.isUnalignedAccessAllowed();
    private static final int TYPE_SIZE = INT_SIZE_IN_BYTES;

    private MemoryCompareUtil() {
    }

    /**
     * Compare native or heap resource1/address1 to native or heap resource2/address2.
     * Does not validate parameters, it is the callers responsibility to validate them.
     * Assumes that:
     * <ol>
     *     <li>both objects exist, zero address or null byte array is not supported</li>
     *     <li>it compares at least 4 bytes</li>
     *     <li>4 bytes before addresses must be readable</li>
     * </ol>
     *
     * @param <R>        type of first object resource
     * @param <S>        type of second object resource
     * @param loader1    strategy to load data of first object
     * @param resource1  resource containing first object
     * @param address1   address of first object inside resource. For byte[] it is relative to element 0.
     * @param loader2    strategy to load data of second object
     * @param resource2  resource containing second object
     * @param address2   address of second object inside resource. For byte[] it is relative to element 0.
     * @param bufferSize number of bytes to compare
     * @return if both objects are equal
     */
    public static <R, S> boolean memEquals(@Nonnull HashUtil.LoadStrategy<R> loader1, @Nonnull R resource1, long address1,
                                           @Nonnull HashUtil.LoadStrategy<S> loader2, @Nonnull S resource2, long address2,
                                           int bufferSize) {
        // For optimal performance memEquals* methods must be inlined to avoid explicit calls to LoadStrategy.

        assert bufferSize >= TYPE_SIZE : "data must be in NativeMemoryData/HeapData format";

        if (UNALIGNED_ACCESS_ALLOWED) {
            return memEqualsUnaligned(loader1, resource1, address1, loader2, resource2, address2, bufferSize);
        }

        assert resource1 == MEM : "optimized aligned path is not implemented for heap-heap comparison";
        return memEqualsAligned(address1, loader2, resource2, address2, bufferSize);
    }

    /**
     * A flavor of {@link #memEquals(HashUtil.LoadStrategy, Object, long, HashUtil.LoadStrategy, Object, long, int)}
     * optimized for architectures which allow unaligned access.
     */
    // visible for testing
    public static <R, S> boolean memEqualsUnaligned(HashUtil.LoadStrategy<R> loader1, R resource1, long address1,
                                                    HashUtil.LoadStrategy<S> loader2, S resource2, long address2,
                                                    int bufferSize) {
        // Note: we do not read past allocated memory to avoid any risk of crash.
        // This however might be safe in practice due to allocation alignment, padding and NativeMemoryData/HeapData format.

        final int lastLongOffset = bufferSize - LONG_SIZE_IN_BYTES;

        if (lastLongOffset < 0) {
            // Special case for short values. This is a rare case as we also compare type (4 bytes),
            // so the data must be less than 4 bytes: only `byte`, `short`, `char` might fit.
            // This optimization makes sense only if unaligned access is allowed - with Data layout
            // the `long` read should always be unaligned.

            // mask bytes that should not be compared
            // layout in memory (ph - partition hash):
            //
            // ... ph | ph | ph | ph | type | type | type | type | b0 | b1 ...
            //                       ^
            //                     address1/2
            // in little endian `long` lower bytes come from partition hash area which should be ignored
            long mask = IS_PLATFORM_BIG_ENDIAN
                    ? -1L >>> (-lastLongOffset * Byte.SIZE)
                    : -1L << (-lastLongOffset * Byte.SIZE);
            long k1 = loader1.getLong(resource1, address1 + lastLongOffset);
            long k2 = loader2.getLong(resource2, address2 + lastLongOffset);
            return (k1 & mask) == (k2 & mask);
        }

        // This implementation compares data backwards (except tail which in backward order is at the beginning), assuming that:
        // - Data comparison is used mostly for Map keys. It is used in onheap/offheap hashmaps, queries etc.
        // - Map keys are expected to be relatively short and be more variable at the end rather than at the beginning.
        //   For example there can be fixed headers/prefixes in values and serialization format headers.
        // - Backward comparison was already used for HeapData before.
        // - Backward comparison has similar performance in micro-benchmarks to forward comparison when the data is equal.


        // Handle tail first
        // It should be in L1 cache anyway due to length fetching and non-canonical null checks,
        // and it seems to be somewhat faster for equal data when it is compared unconditionally.
        // type+data length may be divisible by LONG_SIZE_IN_BYTES or not,
        // read tail long unconditionally, may overlap with the loop.
        // We should not read partition hash (bytes before address1/address2) which is not compared.
        // Very short buffers are handled earlier.
        long t1 = loader1.getLong(resource1, address1);
        long t2 = loader2.getLong(resource2, address2);
        if (t1 != t2) {
            return false;
        }

        // Compare backwards, using unaligned reads
        // Read longs, do not read out of bounds.
        for (int i = lastLongOffset; i > 0; i -= LONG_SIZE_IN_BYTES) {
            long k1 = loader1.getLong(resource1, address1 + i);
            long k2 = loader2.getLong(resource2, address2 + i);
            if (k1 != k2) {
                return false;
            }
        }

        return true;
    }

    /**
     * A flavor of {@link #memEquals(HashUtil.LoadStrategy, Object, long, HashUtil.LoadStrategy, Object, long, int)}
     * optimized for architectures which require aligned access.
     */
    // visible for testing
    public static <R> boolean memEqualsAligned(long address1,
                                               @Nonnull HashUtil.LoadStrategy<R> loader, @Nonnull R resource, long address2,
                                               int bufferSize) {
        int i = 0;

        // Compare head.
        // Note: in order to calculate alignment of `resource/address2` it is necessary to know its type
        // and Java object header size which would break nice abstraction here.
        long head1 = (-address1) & (Bits.LONG_SIZE_IN_BYTES - 1);
        for (; i < Math.min(head1, bufferSize); i++) {
            byte k1 = MEM.getByte(address1 + i);
            byte k2 = loader.getByte(resource, address2 + i);
            if (k1 != k2) {
                return false;
            }
        }

        // Compare main part.
        // NOTE: unlike memEqualsUnaligned, this method iterates forward.
        // Use wide loads for both sides, which should use long reads in native-native comparison.
        // The same alignment is expected when comparing NativeMemoryData allocated by our allocator.
        //
        // For native-heap case, HeapData may be aligned in a different way (e.g. only 4-byte aligned,
        // depending on Java object header size).
        // This should be handled transparently, although with some overhead, by MEM in loader.
        // Comparing ints in such cases is left as future improvement if needed.
        int lastLongOffset = bufferSize - LONG_SIZE_IN_BYTES;
        for (; i <= lastLongOffset; i += LONG_SIZE_IN_BYTES) {
            long k1 = AMEM.getLong(address1 + i);
            long k2 = loader.getLong(resource, address2 + i);
            if (k1 != k2) {
                return false;
            }
        }

        // Compare tail
        for (; i < bufferSize; i++) {
            byte k1 = MEM.getByte(address1 + i);
            byte k2 = loader.getByte(resource, address2 + i);
            if (k1 != k2) {
                return false;
            }
        }
        return true;
    }

    /**
     * Compares byte arrays backwards
     * @param data1 first array
     * @param data2 second array
     * @param startOffset start offset of range to compare
     * @param bufferLength number of bytes to compare
     */
    public static boolean arrayEqualsReverse(byte[] data1, byte[] data2, int startOffset, int bufferLength) {
        // deliberately reversed loop order
        for (int i = startOffset + bufferLength - 1; i >= startOffset; i--) {
            if (data1[i] != data2[i]) {
                return false;
            }
        }
        return true;
    }
}
