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

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.client.properties.ClientProperty;
import com.hazelcast.client.test.TestHazelcastFactory;
import com.hazelcast.config.Config;
import com.hazelcast.config.MapConfig;
import com.hazelcast.config.PartitioningAttributeConfig;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.internal.serialization.Data;
import com.hazelcast.internal.serialization.InternalSerializationService;
import com.hazelcast.internal.util.HashUtil;
import com.hazelcast.internal.util.PartitioningStrategyUtil;
import com.hazelcast.map.IMap;
import com.hazelcast.partition.PartitionAware;
import com.hazelcast.partition.strategy.AttributePartitioningStrategy;
import com.hazelcast.partition.strategy.DefaultPartitioningStrategy;
import com.hazelcast.partition.strategy.StringPartitioningStrategy;
import com.hazelcast.spi.impl.NodeEngine;
import com.hazelcast.spi.properties.ClusterProperty;
import com.hazelcast.spi.properties.HazelcastProperties;
import com.hazelcast.test.Accessors;
import com.hazelcast.test.HazelcastParallelClassRunner;
import com.hazelcast.test.HazelcastTestSupport;
import com.hazelcast.test.annotation.ParallelJVMTest;
import com.hazelcast.test.annotation.QuickTest;
import org.junit.After;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;

import java.io.Serializable;
import java.util.List;
import java.util.Properties;

import static com.hazelcast.internal.serialization.impl.SerializationUtil.EMPTY_PARTITIONING_STRATEGY;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertTrue;

@RunWith(HazelcastParallelClassRunner.class)
@Category({QuickTest.class, ParallelJVMTest.class})
public class ZeroPartitionHashTest extends HazelcastTestSupport {

    private static final String ZERO_HASH_STRING_PARTITION_KEY = "2428118562";
    private static final long ZERO_HASH_LONG_PARTITION_KEY = 4920339795L;

    private final TestHazelcastFactory factory = new TestHazelcastFactory();

    @After
    public void tearDown() {
        factory.terminateAll();
    }

    @Test
    public void testSanityCheckZeroMurmurHashKeys() {
        InternalSerializationService ss = new DefaultSerializationServiceBuilder().build();
        assertEquals(0, ss.toData(ZERO_HASH_STRING_PARTITION_KEY, EMPTY_PARTITIONING_STRATEGY).getPartitionHash());
        assertEquals(0, ss.toData(ZERO_HASH_LONG_PARTITION_KEY, EMPTY_PARTITIONING_STRATEGY).getPartitionHash());
    }

    @Test
    public void testDefaultBehaviorPreservesLegacyZeroHeader() {
        InternalSerializationService ss = createSerializationService(false);

        Data k1 = ss.toData("k1@" + ZERO_HASH_STRING_PARTITION_KEY, StringPartitioningStrategy.INSTANCE);
        Data k3 = ss.toData("k3@" + ZERO_HASH_STRING_PARTITION_KEY, StringPartitioningStrategy.INSTANCE);
        Data k4 = ss.toData("k4@" + ZERO_HASH_STRING_PARTITION_KEY, StringPartitioningStrategy.INSTANCE);

        assertFalse(k1.hasPartitionHash());
        assertFalse(k3.hasPartitionHash());
        assertFalse(k4.hasPartitionHash());
        assertNotEquals(k1.getPartitionHash(), k3.getPartitionHash());
        assertNotEquals(k3.getPartitionHash(), k4.getPartitionHash());

        Data aware = ss.toData(new TestPartitionAwareKey("a", ZERO_HASH_LONG_PARTITION_KEY));
        assertFalse(aware.hasPartitionHash());
    }

    @Test
    public void testAvoidZeroReplacesZeroHashWithMinValueForStringPartitioningStrategy() {
        InternalSerializationService ss = createSerializationService(true);

        Data k1 = ss.toData("k1@" + ZERO_HASH_STRING_PARTITION_KEY, StringPartitioningStrategy.INSTANCE);
        Data k3 = ss.toData("k3@" + ZERO_HASH_STRING_PARTITION_KEY, StringPartitioningStrategy.INSTANCE);
        Data k4 = ss.toData("k4@" + ZERO_HASH_STRING_PARTITION_KEY, StringPartitioningStrategy.INSTANCE);

        assertTrue(k1.hasPartitionHash());
        assertTrue(k3.hasPartitionHash());
        assertTrue(k4.hasPartitionHash());
        assertEquals(Integer.MIN_VALUE, k1.getPartitionHash());
        assertEquals(Integer.MIN_VALUE, k3.getPartitionHash());
        assertEquals(Integer.MIN_VALUE, k4.getPartitionHash());
    }

    @Test
    public void testAvoidZeroReplacesZeroHashWithMinValueForPartitionAware() {
        InternalSerializationService ss = createSerializationService(true);

        Data k1 = ss.toData(new TestPartitionAwareKey("first", ZERO_HASH_LONG_PARTITION_KEY));
        Data k2 = ss.toData(new TestPartitionAwareKey("second", ZERO_HASH_LONG_PARTITION_KEY));

        assertTrue(k1.hasPartitionHash());
        assertTrue(k2.hasPartitionHash());
        assertEquals(Integer.MIN_VALUE, k1.getPartitionHash());
        assertEquals(Integer.MIN_VALUE, k2.getPartitionHash());
    }

    @Test
    public void testAvoidZeroDoesNotAffectKeysWithoutPartitionKeyOrNonZeroPartitionKeys() {
        InternalSerializationService legacySs = createSerializationService(false);
        InternalSerializationService avoidZeroSs = createSerializationService(true);

        // No separate partition key: header must stay 0 (hasPartitionHash == false)
        Data plainKey = avoidZeroSs.toData(ZERO_HASH_STRING_PARTITION_KEY, StringPartitioningStrategy.INSTANCE);
        assertFalse(plainKey.hasPartitionHash());
        assertEquals(0, plainKey.getPartitionHash());

        Data noStrategyKey = avoidZeroSs.toData(ZERO_HASH_LONG_PARTITION_KEY, EMPTY_PARTITIONING_STRATEGY);
        assertFalse(noStrategyKey.hasPartitionHash());
        assertEquals(0, noStrategyKey.getPartitionHash());

        // Non-zero partition key: serialized bytes must be identical
        Data legacyNormal = legacySs.toData("k1@normalPartitionKey", StringPartitioningStrategy.INSTANCE);
        Data avoidZeroNormal = avoidZeroSs.toData("k1@normalPartitionKey", StringPartitioningStrategy.INSTANCE);
        assertArrayEquals(legacyNormal.toByteArray(), avoidZeroNormal.toByteArray());
    }

    @Test
    public void testClientAndMemberCoLocateZeroHashKeysWhenEnabled() {
        Config memberConfig = smallInstanceConfig();
        memberConfig.setProperty(ClusterProperty.PARTITION_HASH_AVOID_ZERO.getName(), "true");
        memberConfig.setProperty(ClusterProperty.PARTITIONING_STRATEGY_CLASS.getName(),
                StringPartitioningStrategy.class.getName());

        HazelcastInstance member = factory.newHazelcastInstance(memberConfig);

        ClientConfig clientConfig = new ClientConfig();
        clientConfig.setProperty(ClientProperty.PARTITION_HASH_AVOID_ZERO.getName(), "true");
        clientConfig.setProperty(ClientProperty.PARTITIONING_STRATEGY_CLASS.getName(),
                StringPartitioningStrategy.class.getName());

        HazelcastInstance client = factory.newHazelcastClient(clientConfig);

        String key1 = "k1@" + ZERO_HASH_STRING_PARTITION_KEY;
        String key3 = "k3@" + ZERO_HASH_STRING_PARTITION_KEY;
        String key4 = "k4@" + ZERO_HASH_STRING_PARTITION_KEY;

        IMap<String, String> clientMap = client.getMap("test-map");
        clientMap.put(key1, "v1");
        clientMap.put(key3, "v3");
        clientMap.put(key4, "v4");

        int partitionCount = member.getPartitionService().getPartitions().size();
        int expectedPartition = HashUtil.hashToIndex(Integer.MIN_VALUE, partitionCount);
        assertEquals(0, expectedPartition);

        // Main key and composite keys must all co-locate in partition 0
        assertEquals(expectedPartition, client.getPartitionService().getPartition(ZERO_HASH_STRING_PARTITION_KEY).getPartitionId());
        assertEquals(expectedPartition, client.getPartitionService().getPartition(key1).getPartitionId());
        assertEquals(expectedPartition, client.getPartitionService().getPartition(key3).getPartitionId());
        assertEquals(expectedPartition, client.getPartitionService().getPartition(key4).getPartitionId());

        assertEquals(expectedPartition, member.getPartitionService().getPartition(ZERO_HASH_STRING_PARTITION_KEY).getPartitionId());
        assertEquals(expectedPartition, member.getPartitionService().getPartition(key1).getPartitionId());
        assertEquals(expectedPartition, member.getPartitionService().getPartition(key3).getPartitionId());
        assertEquals(expectedPartition, member.getPartitionService().getPartition(key4).getPartitionId());

        IMap<String, String> memberMap = member.getMap("test-map");
        assertEquals("v1", memberMap.get(key1));
        assertEquals("v3", memberMap.get(key3));
        assertEquals("v4", memberMap.get(key4));
        assertEquals("v1", clientMap.get(key1));
        assertEquals("v3", clientMap.get(key3));
        assertEquals("v4", clientMap.get(key4));
    }

    @Test
    public void testClientAndMemberCoLocatePartitionAwareAndAttributeZeroHashKeysWhenEnabled() {
        Config memberConfig = smallInstanceConfig();
        memberConfig.setProperty(ClusterProperty.PARTITION_HASH_AVOID_ZERO.getName(), "true");
        MapConfig attrMapConfig = new MapConfig("attr-map");
        attrMapConfig.setPartitioningAttributeConfigs(List.of(new PartitioningAttributeConfig("partitionKey")));
        memberConfig.addMapConfig(attrMapConfig);

        HazelcastInstance member = factory.newHazelcastInstance(memberConfig);

        ClientConfig clientConfig = new ClientConfig();
        clientConfig.setProperty(ClientProperty.PARTITION_HASH_AVOID_ZERO.getName(), "true");
        HazelcastInstance client = factory.newHazelcastClient(clientConfig);

        // PartitionAware keys sharing zero-hash Long partition key co-locate with the main Long key in partition 0
        TestPartitionAwareKey aware1 = new TestPartitionAwareKey("first", ZERO_HASH_LONG_PARTITION_KEY);
        TestPartitionAwareKey aware2 = new TestPartitionAwareKey("second", ZERO_HASH_LONG_PARTITION_KEY);

        IMap<Object, String> awareClientMap = client.getMap("aware-map");
        awareClientMap.put(ZERO_HASH_LONG_PARTITION_KEY, "main");
        awareClientMap.put(aware1, "v1");
        awareClientMap.put(aware2, "v2");

        assertEquals(0, client.getPartitionService().getPartition(ZERO_HASH_LONG_PARTITION_KEY).getPartitionId());
        assertEquals(0, client.getPartitionService().getPartition(aware1).getPartitionId());
        assertEquals(0, client.getPartitionService().getPartition(aware2).getPartitionId());
        assertEquals(0, member.getPartitionService().getPartition(ZERO_HASH_LONG_PARTITION_KEY).getPartitionId());
        assertEquals(0, member.getPartitionService().getPartition(aware1).getPartitionId());
        assertEquals(0, member.getPartitionService().getPartition(aware2).getPartitionId());

        IMap<Object, String> awareMemberMap = member.getMap("aware-map");
        assertEquals("main", awareMemberMap.get(ZERO_HASH_LONG_PARTITION_KEY));
        assertEquals("v1", awareMemberMap.get(aware1));
        assertEquals("v2", awareMemberMap.get(aware2));

        // AttributePartitioningStrategy entries with zero-hash attribute also land in partition 0
        TestAttributeKey attr1 = new TestAttributeKey("a1", ZERO_HASH_STRING_PARTITION_KEY);
        TestAttributeKey attr2 = new TestAttributeKey("a2", ZERO_HASH_STRING_PARTITION_KEY);
        IMap<TestAttributeKey, String> attrMap = member.getMap("attr-map");
        attrMap.put(attr1, "va1");
        attrMap.put(attr2, "va2");

        NodeEngine nodeEngine = Accessors.getNodeEngineImpl(member);
        AttributePartitioningStrategy strategy = new AttributePartitioningStrategy("partitionKey");
        assertEquals(0, nodeEngine.getPartitionService().getPartitionId(
                nodeEngine.getSerializationService().toData(attr1, strategy)));
        assertEquals(0, nodeEngine.getPartitionService().getPartitionId(
                nodeEngine.getSerializationService().toData(attr2, strategy)));
        assertEquals("va1", attrMap.get(attr1));
        assertEquals("va2", attrMap.get(attr2));
    }

    @Test
    public void testPartitioningStrategyUtilMatchesAttributePartitioningWhenEnabled() {
        Config enabledConfig = smallInstanceConfig();
        enabledConfig.setProperty(ClusterProperty.PARTITION_HASH_AVOID_ZERO.getName(), "true");
        HazelcastInstance enabledMember = factory.newHazelcastInstance(enabledConfig);

        NodeEngine enabledNodeEngine = Accessors.getNodeEngineImpl(enabledMember);
        AttributePartitioningStrategy strategy = new AttributePartitioningStrategy("partitionKey");

        Integer prunedPartition = PartitioningStrategyUtil.getPartitionIdFromKeyComponents(
                enabledNodeEngine, strategy, new Object[]{ZERO_HASH_STRING_PARTITION_KEY});

        int expectedPartition = HashUtil.hashToIndex(Integer.MIN_VALUE,
                enabledNodeEngine.getPartitionService().getPartitionCount());
        assertEquals(0, expectedPartition);
        assertEquals(Integer.valueOf(expectedPartition), prunedPartition);

        // Verify default-off still computes partition 0 for AttributePartitioningStrategy pruning
        Config defaultConfig = smallInstanceConfig();
        HazelcastInstance defaultMember = factory.newHazelcastInstance(defaultConfig);
        NodeEngine defaultNodeEngine = Accessors.getNodeEngineImpl(defaultMember);

        Integer legacyPrunedPartition = PartitioningStrategyUtil.getPartitionIdFromKeyComponents(
                defaultNodeEngine, strategy, new Object[]{ZERO_HASH_STRING_PARTITION_KEY});

        int legacyExpectedPartition = HashUtil.hashToIndex(0, defaultNodeEngine.getPartitionService().getPartitionCount());
        assertEquals(Integer.valueOf(legacyExpectedPartition), legacyPrunedPartition);
    }

    private static InternalSerializationService createSerializationService(boolean avoidZero) {
        Properties props = new Properties();
        props.setProperty(ClusterProperty.PARTITION_HASH_AVOID_ZERO.getName(), String.valueOf(avoidZero));
        return new DefaultSerializationServiceBuilder()
                .setPartitioningStrategy(new DefaultPartitioningStrategy())
                .setProperties(new HazelcastProperties(props))
                .build();
    }

    public static final class TestPartitionAwareKey implements PartitionAware<Object>, Serializable {
        private final String key;
        private final Object partitionKey;

        private TestPartitionAwareKey(String key, Object partitionKey) {
            this.key = key;
            this.partitionKey = partitionKey;
        }

        @Override
        public Object getPartitionKey() {
            return partitionKey;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof TestPartitionAwareKey that)) {
                return false;
            }
            return key.equals(that.key) && partitionKey.equals(that.partitionKey);
        }

        @Override
        public int hashCode() {
            return 31 * key.hashCode() + partitionKey.hashCode();
        }
    }

    public static final class TestAttributeKey implements Serializable {
        private final String id;
        private final String partitionKey;

        private TestAttributeKey(String id, String partitionKey) {
            this.id = id;
            this.partitionKey = partitionKey;
        }

        public String getPartitionKey() {
            return partitionKey;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof TestAttributeKey that)) {
                return false;
            }
            return id.equals(that.id) && partitionKey.equals(that.partitionKey);
        }

        @Override
        public int hashCode() {
            return 31 * id.hashCode() + partitionKey.hashCode();
        }
    }
}
