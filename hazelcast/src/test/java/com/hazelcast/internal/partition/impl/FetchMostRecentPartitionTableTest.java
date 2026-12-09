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

package com.hazelcast.internal.partition.impl;

import com.hazelcast.cluster.ClusterState;
import com.hazelcast.config.Config;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.internal.partition.InternalPartition;
import com.hazelcast.internal.partition.MigrationInfo;
import com.hazelcast.spi.properties.ClusterProperty;
import com.hazelcast.test.HazelcastParallelClassRunner;
import com.hazelcast.test.HazelcastTestSupport;
import com.hazelcast.test.TestHazelcastInstanceFactory;
import com.hazelcast.test.annotation.ParallelJVMTest;
import com.hazelcast.test.annotation.QuickTest;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;

import java.util.List;

import static com.hazelcast.internal.partition.MigrationInfo.MigrationStatus.FAILED;
import static com.hazelcast.test.Accessors.getNode;
import static com.hazelcast.test.Accessors.getPartitionService;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

@RunWith(HazelcastParallelClassRunner.class)
@Category({QuickTest.class, ParallelJVMTest.class})
public class FetchMostRecentPartitionTableTest extends HazelcastTestSupport {

    @Test
    public void newMasterAdoptsNewestPartitionVersion_whenOlderFailedMigrationIsStillCompleted() {
        Config config = smallInstanceConfigWithoutJetAndMetrics()
                // keep the old master from republishing and evicting the planted completed migration
                .setProperty(ClusterProperty.PARTITION_TABLE_SEND_INTERVAL.getName(), "3600");
        TestHazelcastInstanceFactory factory = createHazelcastInstanceFactory(3);
        HazelcastInstance master = factory.newHazelcastInstance(config);
        HazelcastInstance newMaster = factory.newHazelcastInstance(config);
        HazelcastInstance member = factory.newHazelcastInstance(config);
        assertClusterSizeEventually(3, master, newMaster, member);
        warmUpPartitions(master, newMaster, member);
        waitAllForSafeState(master, newMaster, member);
        // promotions only: the fetch task still runs, but no rebalancing changes partition versions afterwards
        master.getCluster().changeClusterState(ClusterState.NO_MIGRATION);

        InternalPartitionServiceImpl newMasterService = (InternalPartitionServiceImpl) getPartitionService(newMaster);
        InternalPartitionServiceImpl memberService = (InternalPartitionServiceImpl) getPartitionService(member);
        // a partition the old master does not own, so its removal does not need a promotion
        int partitionId = randomPartitionOwnedBy(newMaster).getPartitionId();
        InternalPartition partition = newMasterService.getPartitionStateManager().getPartitionImpl(partitionId);
        int version = partition.version();
        assertEquals(version, memberService.getPartitionStateManager().getPartitionVersion(partitionId));

        // An earlier failed migration (version -> version + 1) is still in the new master's completed list,
        // while later failed migrations (-> version + 5) reached only the other member.
        MigrationInfo staleFailedMigration = new MigrationInfo(partitionId, partition.getReplica(0), partition.getReplica(1),
                0, -1, 1, -1)
                .setInitialPartitionVersion(version)
                .setPartitionVersionIncrement(1)
                .setStatus(FAILED);
        newMasterService.getMigrationManager().addCompletedMigration(staleFailedMigration);
        memberService.getPartitionStateManager().incrementPartitionVersion(partitionId, 5);
        assertTrue(newMasterService.getMigrationManager().getCompletedMigrationsCopy().contains(staleFailedMigration));

        master.getLifecycleService().terminate();
        assertClusterSizeEventually(2, newMaster, member);
        assertTrue(getNode(newMaster).isMaster());

        // The member ignores any partition version lower than its own, so the tables converge
        // only if the new master starts from the newest version.
        assertTrueEventually(() -> assertEquals(
                newMasterService.getPartitionStateManager().getPartitionImpl(partitionId),
                memberService.getPartitionStateManager().getPartitionImpl(partitionId)), 30);
    }

    @Test
    public void applyFailedMigrationVersions_raisesVersion_whenFinalVersionIsHigher() {
        InternalPartitionServiceImpl service = (InternalPartitionServiceImpl) getPartitionService(createSingleMember());
        InternalPartition[] partitions = service.getPartitionStateManager().getPartitionsCopy(true);
        InternalPartition partition = partitions[0];
        int version = partition.version();

        service.applyFailedMigrationVersions(partitions, List.of(failedMigration(partition, version, 2)));

        assertEquals(version + 2, partitions[0].version());
        assertArrayEquals(partition.getReplicasCopy(), partitions[0].getReplicasCopy());
    }

    @Test
    public void applyFailedMigrationVersions_keepsVersion_whenFinalVersionIsNotHigher() {
        InternalPartitionServiceImpl service = (InternalPartitionServiceImpl) getPartitionService(createSingleMember());
        // initial versions must stay positive
        service.getPartitionStateManager().incrementPartitionVersion(0, 5);
        InternalPartition[] partitions = service.getPartitionStateManager().getPartitionsCopy(true);
        InternalPartition partition = partitions[0];
        int version = partition.version();

        service.applyFailedMigrationVersions(partitions, List.of(
                failedMigration(partition, version - 3, 1),
                failedMigration(partition, version - 1, 1)));

        assertSame(partition, partitions[0]);
    }

    private HazelcastInstance createSingleMember() {
        HazelcastInstance hz = createHazelcastInstance(smallInstanceConfigWithoutJetAndMetrics());
        warmUpPartitions(hz);
        return hz;
    }

    private static MigrationInfo failedMigration(InternalPartition partition, int initialVersion, int increment) {
        return new MigrationInfo(partition.getPartitionId(), partition.getReplica(0), partition.getReplica(0), 0, -1, 0, -1)
                .setInitialPartitionVersion(initialVersion)
                .setPartitionVersionIncrement(increment)
                .setStatus(FAILED);
    }
}
