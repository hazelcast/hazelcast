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

package com.hazelcast.collection.impl.collection;

import com.hazelcast.collection.impl.list.ListContainer;
import com.hazelcast.collection.impl.set.SetContainer;
import com.hazelcast.internal.serialization.Data;
import com.hazelcast.internal.serialization.SerializationService;
import com.hazelcast.internal.serialization.impl.DefaultSerializationServiceBuilder;
import com.hazelcast.test.HazelcastParallelClassRunner;
import com.hazelcast.test.HazelcastTestSupport;
import com.hazelcast.test.annotation.ParallelJVMTest;
import com.hazelcast.test.annotation.QuickTest;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;

import java.util.UUID;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

@RunWith(HazelcastParallelClassRunner.class)
@Category({QuickTest.class, ParallelJVMTest.class})
public class CollectionContainerRollbackBackupTest extends HazelcastTestSupport {

    @Test
    public void rollbackRemoveBackup_restoresItemOnListBackup() {
        ListContainer backup = new ListContainer();
        Data value = data("x");
        backup.addBackup(1L, value);
        backup.reserveRemoveBackup(1L, UUID.randomUUID());
        assertTrue(backup.getMap().isEmpty());

        backup.rollbackRemoveBackup(1L);

        assertEquals(1, backup.getMap().size());
        assertEquals(value, backup.getMap().get(1L).getValue());
    }

    @Test
    public void rollbackRemoveBackup_restoresItemOnSetBackup() {
        SetContainer backup = new SetContainer();
        Data value = data("x");
        backup.addBackup(1L, value);
        backup.reserveRemoveBackup(1L, UUID.randomUUID());
        assertTrue(backup.getMap().isEmpty());

        backup.rollbackRemoveBackup(1L);

        assertEquals(1, backup.getMap().size());
        assertEquals(value, backup.getMap().get(1L).getValue());
    }

    @Test
    public void rollbackTransaction_restoresItemOnBackup() {
        ListContainer backup = new ListContainer();
        UUID transactionId = UUID.randomUUID();
        backup.addBackup(1L, data("x"));
        backup.reserveRemoveBackup(1L, transactionId);

        backup.rollbackTransaction(transactionId);

        assertEquals(1, backup.size());
    }

    private Data data(String value) {
        SerializationService serializationService = new DefaultSerializationServiceBuilder().build();
        return serializationService.toData(value);
    }
}
