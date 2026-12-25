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

package com.hazelcast.collection.impl.txnlist;

import com.hazelcast.cluster.Member;
import com.hazelcast.collection.IList;
import com.hazelcast.config.Config;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.internal.cluster.Versions;
import com.hazelcast.transaction.TransactionalList;
import com.hazelcast.test.HazelcastParallelClassRunner;
import com.hazelcast.test.HazelcastTestSupport;
import com.hazelcast.test.TestHazelcastInstanceFactory;
import com.hazelcast.test.annotation.ParallelJVMTest;
import com.hazelcast.test.annotation.QuickTest;
import com.hazelcast.transaction.TransactionContext;
import com.hazelcast.transaction.TransactionOptions;
import com.hazelcast.version.Version;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;

import java.util.ArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;

import static com.hazelcast.test.Accessors.getNode;
import static java.util.Arrays.asList;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

@RunWith(HazelcastParallelClassRunner.class)
@Category({QuickTest.class, ParallelJVMTest.class})
public class TransactionListTest extends HazelcastTestSupport {

    @Test
    public void testSingleListAtomicity() throws ExecutionException, InterruptedException {
        final int itemCount = 200;
        final HazelcastInstance instance = createHazelcastInstance();
        final String name = randomString();

        Future<Integer> f = spawn(() -> {
            IList<Object> set = instance.getList(name);
            while (!set.remove("item-1")) {
            }
            return set.size();
        });

        TransactionContext context = instance.newTransactionContext();
        context.beginTransaction();

        TransactionalList<Object> set = context.getList(name);
        for (int i = 0; i < itemCount; i++) {
            set.add("item-" + i);
        }
        context.commitTransaction();

        int size = f.get();
        assertEquals(itemCount - 1, size);
    }

    @Test
    public void testOrder_WhenMultipleConcurrentTransactionRollback() throws InterruptedException {
        final HazelcastInstance instance = createHazelcastInstance();
        final String name = randomString();
        IList<Integer> list = instance.getList(name);
        list.add(1);
        list.add(2);
        list.add(3);

        TransactionContext firstContext = instance.newTransactionContext();
        firstContext.beginTransaction();
        firstContext.getList(name).remove(1);

        final CountDownLatch latch = new CountDownLatch(1);
        Thread thread = new Thread(() -> {
            TransactionContext secondContext = instance.newTransactionContext();
            secondContext.beginTransaction();
            secondContext.getList(name).remove(2);
            try {
                latch.await();
            } catch (InterruptedException e) {
                e.printStackTrace();
            }
            secondContext.rollbackTransaction();
        });
        thread.start();
        firstContext.rollbackTransaction();
        latch.countDown();
        thread.join();

        assertEquals(1, list.get(0).intValue());
        assertEquals(2, list.get(1).intValue());
        assertEquals(3, list.get(2).intValue());

    }

    @Test
    public void testAdd() {
        HazelcastInstance instance = createHazelcastInstance();
        String name = randomString();
        String item = randomString();
        IList<Object> list = instance.getList(name);
        TransactionContext context = instance.newTransactionContext();
        try {
            context.beginTransaction();
            TransactionalList<Object> txnList = context.getList(name);
            assertTrue(txnList.add(item));
            context.commitTransaction();
        } catch (Exception e) {
            fail(e.getMessage());
            context.rollbackTransaction();
        }
        assertEquals(1, list.size());
        assertEquals(item, list.get(0));
    }

    @Test
    public void testRemove() {
        HazelcastInstance instance = createHazelcastInstance();
        String name = randomString();
        String item = randomString();
        IList<Object> list = instance.getList(name);
        list.add(item);
        TransactionContext context = instance.newTransactionContext();
        try {
            context.beginTransaction();
            TransactionalList<Object> txnList = context.getList(name);
            assertTrue(txnList.remove(item));
            context.commitTransaction();
        } catch (Exception e) {
            fail(e.getMessage());
            context.rollbackTransaction();
        }
        assertEquals(0, list.size());
    }

    @Test
    public void testRemove_withNotContainedItem() {
        HazelcastInstance instance = createHazelcastInstance();
        String name = randomString();
        String item = randomString();
        String notContainedItem = randomString();
        IList<Object> list = instance.getList(name);
        list.add(item);
        TransactionContext context = instance.newTransactionContext();
        try {
            context.beginTransaction();
            TransactionalList<Object> txnList = context.getList(name);
            assertFalse(txnList.remove(notContainedItem));
            context.commitTransaction();
        } catch (Exception e) {
            fail(e.getMessage());
            context.rollbackTransaction();
        }
        assertEquals(1, list.size());
    }

    @Test
    public void testMigrationSerializationNotFails_whenTransactionsAreUsed() {
        Config config = new Config();
        config.setProperty("hazelcast.partition.count", "2");
        TestHazelcastInstanceFactory factory = createHazelcastInstanceFactory(2);
        HazelcastInstance instance1 = factory.newHazelcastInstance(config);
        String listName = randomString();
        TransactionContext tr = instance1.newTransactionContext();
        tr.beginTransaction();
        TransactionalList<Object> list = tr.getList(listName);
        for (int i = 0; i < 10; i++) {
            list.add(i);
        }
        tr.commitTransaction();
        HazelcastInstance instance2 = factory.newHazelcastInstance(config);
        Member owner = instance1.getPartitionService().getPartition(listName).getOwner();
        HazelcastInstance aliveInstance;
        if (instance1.getCluster().getLocalMember().equals(owner)) {
            instance1.shutdown();
            aliveInstance = instance2;
        } else {
            instance2.shutdown();
            aliveInstance = instance1;
        }
        IList<Object> l = aliveInstance.getList(listName);

        for (int i = 0; i < 10; i++) {
            assertEquals(i, l.get(i));
        }
    }
    @Test
    public void transactionShouldBeRolledBack_whenInitiatorTerminatesBeforeCommit() {
        TestHazelcastInstanceFactory factory = createHazelcastInstanceFactory();
        HazelcastInstance master = factory.newHazelcastInstance();
        HazelcastInstance instance = factory.newHazelcastInstance();
        warmUpPartitions(instance);

        String name = generateKeyOwnedBy(master);
        IList<Integer> list = master.getList(name);
        list.add(1);

        waitAllForSafeState(master, instance);

        TransactionOptions options =
                new TransactionOptions().setTransactionType(TransactionOptions.TransactionType.TWO_PHASE);

        TransactionContext context = master.newTransactionContext(options);
        context.beginTransaction();
        TransactionalList<Integer> txList = context.getList(name);
        txList.remove(1);

        master.getLifecycleService().terminate();

        final IList<Integer> list2 = instance.getList(name);

        assertTrueEventually(() -> assertEquals(1, list2.size()));

        assertTrueAllTheTime(() -> assertEquals(1, list2.size()), 3);
    }

    // -------------------------------------------------------------------------
    // Tests for issue #26472: since cluster version 6.0, TransactionalList.remove()
    // must not affect the backing IList before commitTransaction() is called.
    // -------------------------------------------------------------------------

    @Test
    public void testRemove_sizeOfBackingListIsNotChangedBeforeCommit() {
        HazelcastInstance instance = createHazelcastInstance();
        String name = randomString();
        String item = randomString();
        IList<Object> list = instance.getList(name);
        list.add(item);

        TransactionContext context = instance.newTransactionContext();
        context.beginTransaction();
        context.getList(name).remove(item);

        assertEquals("backing list size must be 1 before commit", 1, list.size());

        context.commitTransaction();
        assertEquals("backing list size must be 0 after commit", 0, list.size());
    }

    @Test
    public void testRemove_sizeOfBackingListIsRestoredAfterRollback() {
        HazelcastInstance instance = createHazelcastInstance();
        String name = randomString();
        String item = randomString();
        IList<Object> list = instance.getList(name);
        list.add(item);

        TransactionContext context = instance.newTransactionContext();
        context.beginTransaction();
        context.getList(name).remove(item);
        context.rollbackTransaction();

        assertEquals("backing list size must be 1 after rollback", 1, list.size());
    }

    @Test
    public void testRemove_containsOnBackingListReturnsTrueBeforeCommit() {
        HazelcastInstance instance = createHazelcastInstance();
        String name = randomString();
        String item = randomString();
        IList<Object> list = instance.getList(name);
        list.add(item);

        TransactionContext context = instance.newTransactionContext();
        context.beginTransaction();
        context.getList(name).remove(item);

        assertTrue("backing list must still contain item before commit", list.contains(item));

        context.commitTransaction();
        assertFalse("backing list must not contain item after commit", list.contains(item));
    }

    @Test
    public void testRemove_getByIndexOnBackingListReturnsItemBeforeCommit() {
        HazelcastInstance instance = createHazelcastInstance();
        String name = randomString();
        String item = randomString();
        IList<Object> list = instance.getList(name);
        list.add(item);

        TransactionContext context = instance.newTransactionContext();
        context.beginTransaction();
        context.getList(name).remove(item);

        assertEquals("backing list must still return item at index 0 before commit", item, list.get(0));

        context.commitTransaction();
        assertEquals("backing list must be empty after commit", 0, list.size());
    }

    @Test
    public void testRemove_indexOfOnBackingListFindsItemBeforeCommit() {
        HazelcastInstance instance = createHazelcastInstance();
        String name = randomString();
        String item = randomString();
        IList<Object> list = instance.getList(name);
        list.add(item);

        TransactionContext context = instance.newTransactionContext();
        context.beginTransaction();
        context.getList(name).remove(item);

        assertEquals("backing list must find item at index 0 before commit", 0, list.indexOf(item));

        context.commitTransaction();
        assertEquals("backing list must not find item after commit", -1, list.indexOf(item));
    }

    @Test
    public void testRemove_subListOnBackingListIncludesItemBeforeCommit() {
        HazelcastInstance instance = createHazelcastInstance();
        String name = randomString();
        IList<Object> list = instance.getList(name);
        list.add("A");
        list.add("B");
        list.add("C");

        TransactionContext context = instance.newTransactionContext();
        context.beginTransaction();
        context.getList(name).remove("B");

        assertEquals("backing list must still have 3 items before commit", 3, list.size());
        assertEquals("subList before commit must contain all 3 items", 3, list.subList(0, 3).size());
        assertTrue("subList before commit must contain 'B'", list.subList(0, 3).contains("B"));

        context.commitTransaction();
        assertEquals("backing list must have 2 items after commit", 2, list.size());
        assertFalse("subList after commit must not contain 'B'", list.subList(0, 2).contains("B"));
    }

    @Test
    public void testRemove_twoPhaseTransaction_sizeNotChangedBeforeCommit() {
        HazelcastInstance instance = createHazelcastInstance();
        String name = randomString();
        String item = randomString();
        IList<Object> list = instance.getList(name);
        list.add(item);

        TransactionOptions options = new TransactionOptions()
                .setTransactionType(TransactionOptions.TransactionType.TWO_PHASE);
        TransactionContext context = instance.newTransactionContext(options);
        context.beginTransaction();
        context.getList(name).remove(item);

        assertEquals("backing list size must be 1 before commit (TWO_PHASE)", 1, list.size());

        context.commitTransaction();
        assertEquals("backing list size must be 0 after commit (TWO_PHASE)", 0, list.size());
    }

    // Reproduces the exact scenario from https://github.com/hazelcast/hazelcast/issues/26472:
    // add + remove in the same TWO_PHASE transaction must not affect the backing IList before commit.
    @Test
    public void testAddAndRemove_backingListIsNotAffectedBeforeCommit() {
        HazelcastInstance instance = createHazelcastInstance();
        String name = randomString();
        IList<String> list = instance.getList(name);
        list.add("initial");

        TransactionOptions options = new TransactionOptions()
                .setTransactionType(TransactionOptions.TransactionType.TWO_PHASE);
        TransactionContext context = instance.newTransactionContext(options);
        context.beginTransaction();

        TransactionalList<String> transactionalList = context.getList(name);
        transactionalList.add("transactionalAdd");
        transactionalList.remove("initial");

        assertEquals("backing list size must be 1 before commit", 1, list.size());
        assertTrue("backing list must still contain 'initial' before commit", list.contains("initial"));
        assertFalse("backing list must not contain 'transactionalAdd' before commit", list.contains("transactionalAdd"));

        context.commitTransaction();

        assertEquals("backing list size must be 1 after commit", 1, list.size());
        assertFalse("backing list must not contain 'initial' after commit", list.contains("initial"));
        assertTrue("backing list must contain 'transactionalAdd' after commit", list.contains("transactionalAdd"));
    }

    @Test
    public void testSize_whenSoleItemRemoved() {
        HazelcastInstance instance = createHazelcastInstance();
        String name = randomString();
        IList<String> list = instance.getList(name);
        list.add("A");

        TransactionContext context = instance.newTransactionContext();
        context.beginTransaction();
        TransactionalList<String> txList = context.getList(name);
        assertTrue(txList.remove("A"));

        assertEquals(0, txList.size());
        assertEquals(1, list.size());
        context.commitTransaction();
        assertEquals(0, list.size());
    }

    @Test
    public void testSize_whenBackingItemRemovedAndNewItemAdded() {
        HazelcastInstance instance = createHazelcastInstance();
        String name = randomString();
        IList<String> list = instance.getList(name);
        list.add("initial");

        TransactionContext context = instance.newTransactionContext();
        context.beginTransaction();
        TransactionalList<String> txList = context.getList(name);
        txList.add("new");
        assertEquals(2, txList.size());
        txList.remove("initial");

        assertEquals(1, txList.size());
        context.commitTransaction();
        assertEquals(asList("new"), new ArrayList<>(list));
    }

    @Test
    public void testSize_whenItemAddedAndRemovedInSameTransaction() {
        HazelcastInstance instance = createHazelcastInstance();
        String name = randomString();
        IList<String> list = instance.getList(name);
        list.add("initial");

        TransactionContext context = instance.newTransactionContext();
        context.beginTransaction();
        TransactionalList<String> txList = context.getList(name);
        assertTrue(txList.add("new"));
        assertTrue(txList.remove("new"));

        assertEquals(1, txList.size());
        context.commitTransaction();
        assertEquals(asList("initial"), new ArrayList<>(list));
    }

    @Test
    public void testSize_notDoubleSubtracted_whenReservedItemRemovedNonTransactionally() {
        HazelcastInstance instance = createHazelcastInstance();
        String name = randomString();
        IList<String> list = instance.getList(name);
        list.add("A");
        list.add("B");

        TransactionContext context = instance.newTransactionContext();
        context.beginTransaction();
        TransactionalList<String> txList = context.getList(name);
        txList.remove("A");
        assertEquals(1, txList.size());

        assertTrue(list.remove("A"));

        assertEquals(1, txList.size());
        context.commitTransaction();
        assertEquals(asList("B"), new ArrayList<>(list));
    }

    @Test
    public void testOnePhase_commit() {
        HazelcastInstance instance = createHazelcastInstance();
        String name = randomString();
        IList<String> list = instance.getList(name);
        list.add("A");
        list.add("B");

        TransactionContext context = instance.newTransactionContext(onePhaseOptions());
        context.beginTransaction();
        TransactionalList<String> txList = context.getList(name);
        txList.remove("A");
        txList.add("C");

        assertEquals(2, txList.size());
        assertEquals(asList("A", "B"), new ArrayList<>(list));
        context.commitTransaction();
        assertEquals(asList("B", "C"), new ArrayList<>(list));
    }

    @Test
    public void testOnePhase_rollback() {
        HazelcastInstance instance = createHazelcastInstance();
        String name = randomString();
        IList<String> list = instance.getList(name);
        list.add("A");
        list.add("B");

        TransactionContext context = instance.newTransactionContext(onePhaseOptions());
        context.beginTransaction();
        TransactionalList<String> txList = context.getList(name);
        txList.remove("A");
        txList.add("C");

        assertEquals(2, txList.size());
        assertEquals(asList("A", "B"), new ArrayList<>(list));
        context.rollbackTransaction();
        assertEquals(asList("A", "B"), new ArrayList<>(list));
    }

    @Test
    public void testRemoveDuplicate_rollbackPreservesOrder() {
        HazelcastInstance instance = createHazelcastInstance();
        String name = randomString();
        IList<String> list = instance.getList(name);
        list.addAll(asList("A", "B", "A", "C"));

        TransactionContext context = instance.newTransactionContext();
        context.beginTransaction();
        TransactionalList<String> txList = context.getList(name);
        assertTrue(txList.remove("A"));

        assertEquals(3, txList.size());
        assertEquals(asList("A", "B", "A", "C"), new ArrayList<>(list));
        context.rollbackTransaction();
        assertEquals(asList("A", "B", "A", "C"), new ArrayList<>(list));
    }

    @Test
    public void testRemoveDuplicate_commitRemovesFirstOccurrence() {
        HazelcastInstance instance = createHazelcastInstance();
        String name = randomString();
        IList<String> list = instance.getList(name);
        list.addAll(asList("A", "B", "A", "C"));

        TransactionContext context = instance.newTransactionContext();
        context.beginTransaction();
        assertTrue(context.<String>getList(name).remove("A"));
        context.commitTransaction();

        assertEquals(asList("B", "A", "C"), new ArrayList<>(list));
    }

    /**
     * Known limitation: non-transactional {@code IList.remove(Object)} does not skip items reserved
     * for removal by a transaction. When it removes the reserved copy of a duplicate, the commit
     * finds nothing left to remove, so only one of the two copies ends up removed.
     */
    @Test
    public void testRemoveDuplicate_nonTransactionalRemoveOfReservedCopy_knownLimitation() {
        HazelcastInstance instance = createHazelcastInstance();
        String name = randomString();
        IList<String> list = instance.getList(name);
        list.addAll(asList("X", "X"));

        TransactionContext context = instance.newTransactionContext();
        context.beginTransaction();
        TransactionalList<String> txList = context.getList(name);
        assertTrue(txList.remove("X"));
        assertTrue(list.remove("X"));

        assertEquals(1, txList.size());
        context.commitTransaction();
        assertEquals(asList("X"), new ArrayList<>(list));
    }

    @Test
    public void testRemove_commitAfterPartitionOwnerTerminated() {
        testRemove_whenPartitionOwnerTerminated(true);
    }

    @Test
    public void testRemove_rollbackAfterPartitionOwnerTerminated() {
        testRemove_whenPartitionOwnerTerminated(false);
    }

    private void testRemove_whenPartitionOwnerTerminated(boolean commit) {
        TestHazelcastInstanceFactory factory = createHazelcastInstanceFactory(2);
        HazelcastInstance coordinator = factory.newHazelcastInstance();
        HazelcastInstance owner = factory.newHazelcastInstance();
        warmUpPartitions(coordinator, owner);

        String name = generateKeyOwnedBy(owner);
        IList<String> list = coordinator.getList(name);
        list.add("A");
        waitAllForSafeState(coordinator, owner);

        TransactionContext context = coordinator.newTransactionContext();
        context.beginTransaction();
        TransactionalList<String> txList = context.getList(name);
        assertTrue(txList.remove("A"));
        assertEquals(0, txList.size());

        owner.getLifecycleService().terminate();

        assertEquals(asList("A"), new ArrayList<>(list));
        if (commit) {
            context.commitTransaction();
            assertEquals(0, list.size());
        } else {
            context.rollbackTransaction();
            assertEquals(asList("A"), new ArrayList<>(list));
        }
    }

    @Test
    public void testRemove_commitAfterPartitionMigration() {
        testRemove_whenPartitionsMigrated(true);
    }

    @Test
    public void testRemove_rollbackAfterPartitionMigration() {
        testRemove_whenPartitionsMigrated(false);
    }

    private void testRemove_whenPartitionsMigrated(boolean commit) {
        // several lists, so that at least some of them migrate to the new member
        int listCount = 20;
        TestHazelcastInstanceFactory factory = createHazelcastInstanceFactory(2);
        HazelcastInstance instance1 = factory.newHazelcastInstance();
        warmUpPartitions(instance1);
        String[] names = new String[listCount];
        for (int i = 0; i < listCount; i++) {
            names[i] = randomString();
            instance1.getList(names[i]).add("A");
        }

        TransactionContext context = instance1.newTransactionContext();
        context.beginTransaction();
        for (String name : names) {
            assertTrue(context.getList(name).remove("A"));
        }

        HazelcastInstance instance2 = factory.newHazelcastInstance();
        warmUpPartitions(instance1, instance2);
        waitAllForSafeState(instance1, instance2);

        Member member2 = instance2.getCluster().getLocalMember();
        boolean anyMigrated = false;
        for (String name : names) {
            anyMigrated |= member2.equals(instance1.getPartitionService().getPartition(name).getOwner());
            assertEquals(1, instance1.getList(name).size());
            assertEquals(0, context.getList(name).size());
        }
        assertTrue("expected at least one list to migrate to the new member", anyMigrated);

        if (commit) {
            context.commitTransaction();
        } else {
            context.rollbackTransaction();
        }
        for (String name : names) {
            assertEquals(commit ? 0 : 1, instance2.getList(name).size());
        }
    }

    @Test
    public void testRemove_preparedCommitIsAppliedOnBackup() {
        TestHazelcastInstanceFactory factory = createHazelcastInstanceFactory(2);
        HazelcastInstance coordinator = factory.newHazelcastInstance();
        HazelcastInstance owner = factory.newHazelcastInstance();
        warmUpPartitions(coordinator, owner);

        String name1 = generateKeyOwnedBy(owner);
        String name2 = generateKeyOwnedBy(owner);
        IList<String> list1 = coordinator.getList(name1);
        IList<String> list2 = coordinator.getList(name2);
        list1.add("A");
        list2.add("A");
        waitAllForSafeState(coordinator, owner);

        // two transaction log records force prepare(), which reserves the removals on the backup replica
        TransactionOptions options = new TransactionOptions()
                .setTransactionType(TransactionOptions.TransactionType.TWO_PHASE);
        TransactionContext context = coordinator.newTransactionContext(options);
        context.beginTransaction();
        assertTrue(context.getList(name1).remove("A"));
        assertTrue(context.getList(name2).remove("A"));
        assertEquals(1, list1.size());
        assertEquals(1, list2.size());
        context.commitTransaction();

        owner.getLifecycleService().terminate();

        assertEquals(0, list1.size());
        assertEquals(0, list2.size());
    }

    @Test
    public void testLegacyReservation_rollbackAfterPartitionMigration_restoresOrder() {
        // several lists, so that at least some of them migrate to the new member
        int listCount = 20;
        TestHazelcastInstanceFactory factory = createHazelcastInstanceFactory(2);
        HazelcastInstance instance1 = factory.newHazelcastInstance();
        warmUpPartitions(instance1);
        String[] names = new String[listCount];
        for (int i = 0; i < listCount; i++) {
            names[i] = randomString();
            instance1.getList(names[i]).addAll(asList("A", "B", "C"));
        }
        setClusterVersion(instance1, Versions.V5_7);

        TransactionContext context = instance1.newTransactionContext();
        context.beginTransaction();
        for (String name : names) {
            assertTrue(context.getList(name).remove("B"));
            // legacy (5.7) semantics: item is removed from the backing list immediately
            assertEquals(asList("A", "C"), new ArrayList<>(instance1.getList(name)));
        }

        // A 6.0 member cannot join a 5.7 cluster in the open-source build, so the upgrade completes
        // before the new member joins; the reservations above must keep their legacy mode across migration.
        setClusterVersion(instance1, Versions.V6_0);
        HazelcastInstance instance2 = factory.newHazelcastInstance();
        warmUpPartitions(instance1, instance2);
        waitAllForSafeState(instance1, instance2);

        Member member2 = instance2.getCluster().getLocalMember();
        boolean anyMigrated = false;
        for (String name : names) {
            anyMigrated |= member2.equals(instance1.getPartitionService().getPartition(name).getOwner());
            assertEquals(asList("A", "C"), new ArrayList<>(instance2.getList(name)));
        }
        assertTrue("expected at least one list to migrate to the new member", anyMigrated);

        context.rollbackTransaction();
        for (String name : names) {
            assertEquals(asList("A", "B", "C"), new ArrayList<>(instance2.getList(name)));
        }
    }

    @Test
    public void testLegacyReservation_rollbackAfterClusterUpgrade_restoresOrder() {
        HazelcastInstance instance = createHazelcastInstance();
        String name = randomString();
        IList<String> list = instance.getList(name);
        list.addAll(asList("A", "B", "C"));
        setClusterVersion(instance, Versions.V5_7);

        TransactionContext context = instance.newTransactionContext();
        context.beginTransaction();
        TransactionalList<String> txList = context.getList(name);
        assertTrue(txList.remove("B"));
        // legacy (5.7) semantics: item is removed from the backing list immediately
        assertEquals(asList("A", "C"), new ArrayList<>(list));
        assertEquals(2, txList.size());

        setClusterVersion(instance, Versions.V6_0);

        assertEquals(2, txList.size());
        context.rollbackTransaction();
        assertEquals(asList("A", "B", "C"), new ArrayList<>(list));
    }

    @Test
    public void testLegacyReservation_commitAfterClusterUpgrade_thenDeferredRemove() {
        HazelcastInstance instance = createHazelcastInstance();
        String name = randomString();
        IList<String> list = instance.getList(name);
        list.addAll(asList("A", "B", "C"));
        setClusterVersion(instance, Versions.V5_7);

        TransactionContext legacyContext = instance.newTransactionContext();
        legacyContext.beginTransaction();
        assertTrue(legacyContext.<String>getList(name).remove("B"));
        assertEquals(asList("A", "C"), new ArrayList<>(list));

        setClusterVersion(instance, Versions.V6_0);
        legacyContext.commitTransaction();
        assertEquals(asList("A", "C"), new ArrayList<>(list));

        TransactionContext context = instance.newTransactionContext();
        context.beginTransaction();
        TransactionalList<String> txList = context.getList(name);
        assertTrue(txList.remove("A"));
        // 6.0 semantics: item stays in the backing list until commit
        assertEquals(asList("A", "C"), new ArrayList<>(list));
        assertEquals(1, txList.size());
        context.commitTransaction();
        assertEquals(asList("C"), new ArrayList<>(list));
    }

    private static TransactionOptions onePhaseOptions() {
        return new TransactionOptions().setTransactionType(TransactionOptions.TransactionType.ONE_PHASE);
    }

    // Changes only the local member's view of the cluster version, simulating a rolling upgrade
    // without starting members of different codebase versions.
    private static void setClusterVersion(HazelcastInstance instance, Version version) {
        getNode(instance).getClusterService().getClusterStateManager().setClusterVersion(version);
    }

}
