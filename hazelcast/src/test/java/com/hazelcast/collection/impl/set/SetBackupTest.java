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

package com.hazelcast.collection.impl.set;

import com.hazelcast.collection.ISet;
import com.hazelcast.collection.impl.AbstractCollectionBackupTest;
import com.hazelcast.collection.impl.collection.CollectionContainer;
import com.hazelcast.collection.impl.collection.CollectionService;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.test.HazelcastParallelClassRunner;
import com.hazelcast.test.annotation.ParallelJVMTest;
import com.hazelcast.test.annotation.QuickTest;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;

import java.util.Arrays;
import java.util.Collection;

import static com.hazelcast.collection.impl.CollectionTestUtil.getBackupSet;
import static com.hazelcast.instance.impl.TestUtil.terminateInstance;
import static com.hazelcast.test.Accessors.getBackupInstance;
import static com.hazelcast.test.Accessors.getNodeEngineImpl;
import static com.hazelcast.test.Accessors.getPartitionIdViaReflection;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

@RunWith(HazelcastParallelClassRunner.class)
@Category({QuickTest.class, ParallelJVMTest.class})
public class SetBackupTest extends AbstractCollectionBackupTest {

    @Test
    public void testBackupPromotion() {
        config.getSetConfig("default")
                .setBackupCount(1)
                .setAsyncBackupCount(0);

        testBackupPromotionInternal();
    }

    @Test
    public void testBackupMigration() {
        config.getSetConfig("default")
                .setBackupCount(BACKUP_COUNT)
                .setAsyncBackupCount(0);

        testBackupMigrationInternal();
    }

    @Test
    public void testAddAllWithDuplicates_doesNotResurrectAfterRemoveAndFailover() {
        config.getSetConfig("default")
                .setBackupCount(1)
                .setAsyncBackupCount(0);

        HazelcastInstance[] instances = factory.newInstances(config, 2);
        HazelcastInstance ownerInstance = instances[0];
        String collectionName = generateKeyOwnedBy(ownerInstance);
        ISet<Integer> set = ownerInstance.getSet(collectionName);

        assertTrue(set.addAll(Arrays.asList(1, 1)));
        assertEquals(1, set.size());

        int partitionId = getPartitionIdViaReflection(set);
        HazelcastInstance backupInstance = getBackupInstance(instances, partitionId, 1);
        CollectionService backupService = getNodeEngineImpl(backupInstance).getService(SetService.SERVICE_NAME);
        CollectionContainer backupContainer = backupService.getContainerMap().get(collectionName);
        assertEquals(1, backupContainer.getMap().size());

        assertTrue(set.remove(1));
        assertTrue(set.isEmpty());
        assertTrue(getBackupSet(backupInstance, collectionName).isEmpty());

        terminateInstance(ownerInstance);
        waitAllForSafeState(factory.getAllHazelcastInstances());

        ISet<Integer> promotedSet = backupInstance.getSet(collectionName);
        assertTrue(promotedSet.isEmpty());
        assertFalse(promotedSet.contains(1));
    }

    @Test
    public void testAddAllWithDuplicates_doesNotResurrectAfterClearAndFailover() {
        config.getSetConfig("default")
                .setBackupCount(1)
                .setAsyncBackupCount(0);

        HazelcastInstance[] instances = factory.newInstances(config, 2);
        HazelcastInstance ownerInstance = instances[0];
        String collectionName = generateKeyOwnedBy(ownerInstance);
        ISet<Integer> set = ownerInstance.getSet(collectionName);

        assertTrue(set.addAll(Arrays.asList(1, 1, 2, 2, 1)));
        assertEquals(2, set.size());

        int partitionId = getPartitionIdViaReflection(set);
        HazelcastInstance backupInstance = getBackupInstance(instances, partitionId, 1);
        CollectionService backupService = getNodeEngineImpl(backupInstance).getService(SetService.SERVICE_NAME);
        CollectionContainer backupContainer = backupService.getContainerMap().get(collectionName);
        assertEquals(2, backupContainer.getMap().size());

        set.clear();
        assertTrue(set.isEmpty());

        terminateInstance(ownerInstance);
        waitAllForSafeState(factory.getAllHazelcastInstances());

        ISet<Integer> promotedSet = backupInstance.getSet(collectionName);
        assertTrue(promotedSet.isEmpty());
    }

    @Override
    protected Collection<Integer> getHazelcastCollection(HazelcastInstance instance, String name) {
        return instance.getSet(name);
    }

    @Override
    protected Collection<Integer> getBackupCollection(HazelcastInstance instance, String name) {
        return getBackupSet(instance, name);
    }
}
