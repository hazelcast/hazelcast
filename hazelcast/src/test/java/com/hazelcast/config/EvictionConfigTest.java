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

package com.hazelcast.config;

import com.hazelcast.internal.cluster.Versions;
import com.hazelcast.internal.eviction.impl.comparator.LFUEvictionPolicyComparator;
import com.hazelcast.internal.eviction.impl.comparator.LRUEvictionPolicyComparator;
import com.hazelcast.internal.nio.BufferObjectDataInput;
import com.hazelcast.internal.nio.BufferObjectDataOutput;
import com.hazelcast.internal.serialization.Data;
import com.hazelcast.internal.serialization.InternalSerializationService;
import com.hazelcast.internal.serialization.SerializationService;
import com.hazelcast.internal.serialization.impl.DefaultSerializationServiceBuilder;
import com.hazelcast.spi.eviction.EvictionPolicyComparator;
import com.hazelcast.test.HazelcastParallelClassRunner;
import com.hazelcast.test.annotation.ParallelJVMTest;
import com.hazelcast.test.annotation.QuickTest;
import com.hazelcast.version.Version;
import nl.jqno.equalsverifier.EqualsVerifier;
import nl.jqno.equalsverifier.Warning;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;

import java.io.IOException;

import static com.hazelcast.config.EvictionPolicy.LFU;
import static com.hazelcast.config.EvictionPolicy.LRU;
import static com.hazelcast.config.MaxSizePolicy.ENTRY_COUNT;
import static com.hazelcast.config.MaxSizePolicy.USED_NATIVE_MEMORY_PERCENTAGE;
import static com.hazelcast.test.HazelcastTestSupport.assumeDifferentHashCodes;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

@RunWith(HazelcastParallelClassRunner.class)
@Category({QuickTest.class, ParallelJVMTest.class})
public class EvictionConfigTest {

    @Test
    public void testEqualsAndHashCode() {
        assumeDifferentHashCodes();
        EqualsVerifier.forClass(EvictionConfig.class)
                .withIgnoredFields("sizeConfigured")
                .suppress(Warning.NONFINAL_FIELDS)
                .withPrefabValues(EvictionConfig.class,
                        new EvictionConfig().setSize(1000).setMaxSizePolicy(ENTRY_COUNT).setEvictionPolicy(LFU),
                        new EvictionConfig().setSize(300).setMaxSizePolicy(USED_NATIVE_MEMORY_PERCENTAGE).setEvictionPolicy(LRU))
                .withPrefabValues(EvictionPolicyComparator.class,
                        new LFUEvictionPolicyComparator(), new LRUEvictionPolicyComparator())
                .verify();
    }

    @Test
    public void testSerialization_preservesSizeConfigured() {
        SerializationService serializationService = new DefaultSerializationServiceBuilder().build();

        EvictionConfig configured = new EvictionConfig().setSize(1000);
        Data configuredData = serializationService.toData(configured);
        EvictionConfig deserializedConfigured = serializationService.toObject(configuredData);
        assertEquals(1000, deserializedConfigured.getSize());
        assertTrue(deserializedConfigured.sizeConfigured);

        EvictionConfig defaultConfig = new EvictionConfig();
        Data defaultData = serializationService.toData(defaultConfig);
        EvictionConfig deserializedDefault = serializationService.toObject(defaultData);
        assertEquals(EvictionConfig.DEFAULT_MAX_ENTRY_COUNT, deserializedDefault.getSize());
        assertFalse(deserializedDefault.sizeConfigured);

        EvictionConfig defaultSizeConfigured = new EvictionConfig().setSize(EvictionConfig.DEFAULT_MAX_ENTRY_COUNT);
        EvictionConfig deserializedDefaultSizeConfigured =
                serializationService.toObject(serializationService.toData(defaultSizeConfigured));
        assertEquals(EvictionConfig.DEFAULT_MAX_ENTRY_COUNT, deserializedDefaultSizeConfigured.getSize());
        assertTrue(deserializedDefaultSizeConfigured.sizeConfigured);

        NearCacheConfig nearCacheConfig = new NearCacheConfig().setEvictionConfig(configured);
        NearCacheConfig deserializedNearCache = serializationService.toObject(serializationService.toData(nearCacheConfig));
        NearCacheConfig copy = NearCacheConfigAccessor.copyWithInitializedDefaultMaxSizeForOnHeapMaps(deserializedNearCache);
        assertSame(deserializedNearCache, copy);
        assertEquals(1000, copy.getEvictionConfig().getSize());
    }

    @Test
    public void testSerialization_preV6_0_wireCompatibility() throws IOException {
        InternalSerializationService iss = (InternalSerializationService)
                new DefaultSerializationServiceBuilder().build();

        EvictionConfig custom = new EvictionConfig().setSize(1000);
        EvictionConfig deserializedCustom = roundTripWithVersion(iss, custom, Versions.V5_7);
        assertEquals(1000, deserializedCustom.getSize());
        assertTrue(deserializedCustom.sizeConfigured);

        EvictionConfig defaultConfig = new EvictionConfig();
        EvictionConfig deserializedDefault = roundTripWithVersion(iss, defaultConfig, Versions.V5_7);
        assertEquals(EvictionConfig.DEFAULT_MAX_ENTRY_COUNT, deserializedDefault.getSize());
        assertFalse(deserializedDefault.sizeConfigured);
    }

    private static EvictionConfig roundTripWithVersion(InternalSerializationService iss,
                                                       EvictionConfig config,
                                                       Version version) throws IOException {
        try (BufferObjectDataOutput out = iss.createObjectDataOutput()) {
            out.setVersion(version);
            config.writeData(out);
            BufferObjectDataInput in = iss.createObjectDataInput(out.toByteArray());
            in.setVersion(version);
            EvictionConfig read = new EvictionConfig();
            read.readData(in);
            return read;
        }
    }

}
