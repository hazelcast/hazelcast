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

import com.hazelcast.internal.serialization.Data;
import com.hazelcast.internal.serialization.impl.HeapData;
import com.hazelcast.test.annotation.ParallelJVMTest;
import com.hazelcast.test.annotation.QuickTest;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.Arrays;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.BiFunction;

import static com.hazelcast.internal.nio.Bits.INT_SIZE_IN_BYTES;
import static com.hazelcast.internal.serialization.impl.HeapData.TYPE_OFFSET;
import static org.assertj.core.api.Assertions.assertThat;

@QuickTest
@ParallelJVMTest
class MemoryCompareUtilTest {
    enum EqualityFunction implements BiFunction<Data, Data, Boolean> {
        HEAP_DATA_EQUALS {
            @Override
            public Boolean apply(Data data1, Data data2) {
                return data1.equals(data2);
            }
        },
        FALLBACK_ARRAY_EQUALS {
            @Override
            public Boolean apply(Data data1, Data data2) {
                // sanity check - this method is correct only for equal-length data
                assertThat(data1.totalSize()).isEqualTo(data2.totalSize());
                var length = data1.totalSize();
                return MemoryCompareUtil.arrayEqualsReverse(
                        data1.toByteArray(), data2.toByteArray(),
                        TYPE_OFFSET, length - TYPE_OFFSET);
            }
        }
    }

    @ParameterizedTest
    @EnumSource(EqualityFunction.class)
    public void testEquals_heapHeap(EqualityFunction equalsFunction) {
        // this test checks that:
        // - difference can be detected at each position (data and type)
        final int maxSize = 1024;

        // `size` is data size, there is always +4 for type
        for (int size = 0; size <= maxSize; size++) {
            var leftArray = new byte[size + HeapData.HEAP_DATA_OVERHEAD];
            ThreadLocalRandom.current().nextBytes(leftArray);
            var left = new HeapData(leftArray);

            var rightArray = Arrays.copyOf(leftArray, leftArray.length);
            // assume partition hash can be random
            for (int i = 0; i < INT_SIZE_IN_BYTES; i++) {
                rightArray[i]++;
            }
            var right = new HeapData(rightArray);

            // equal
            assertThat(equalsFunction.apply(left, right))
                    .as("left should be equal to right, size=%s", size).isTrue();
            assertThat(equalsFunction.apply(right, left))
                    .as("right should be equal to left, size=%s", size).isTrue();

            // non-equal, both type and data, check each byte
            for (int diff = 0; diff < size + INT_SIZE_IN_BYTES; diff++) {
                var diffIndex = TYPE_OFFSET + diff;
                var original = rightArray[diffIndex];
                rightArray[diffIndex] = (byte) (original + 1);
                assertThat(equalsFunction.apply(left, right))
                        .as("should not be equal, size=%d, differing offset relative to DATA_OFFSET=%d",
                                size, diff - 4).isFalse();
                assertThat(equalsFunction.apply(right, left))
                        .as("should not be equal, size=%d, differing offset relative to DATA_OFFSET=%d",
                                size, diff - 4).isFalse();
                rightArray[diffIndex] = original;
            }
        }
    }
}
