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

package com.hazelcast.jet.impl;

import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.jet.Job;
import com.hazelcast.jet.core.AbstractProcessor;
import com.hazelcast.jet.core.DAG;
import com.hazelcast.jet.core.JobAssertions;
import com.hazelcast.jet.core.Processor;
import com.hazelcast.jet.core.ProcessorSupplier;
import com.hazelcast.test.HazelcastParallelClassRunner;
import com.hazelcast.test.HazelcastTestSupport;
import com.hazelcast.test.TestHazelcastInstanceFactory;
import com.hazelcast.test.annotation.ParallelJVMTest;
import com.hazelcast.test.annotation.QuickTest;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.io.Serial;
import java.util.Collection;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CountDownLatch;

import static com.hazelcast.jet.core.JetTestSupport.getJetServiceBackend;
import static org.assertj.core.api.Assertions.assertThat;

@RunWith(HazelcastParallelClassRunner.class)
@Category({QuickTest.class, ParallelJVMTest.class})
public class ExecutionInitializationTest extends HazelcastTestSupport {

    private static final ConcurrentMap<UUID, Lifecycle> LIFECYCLES = new ConcurrentHashMap<>();

    @Test
    public void whenMemberLeavesDuringProcessorCreation_thenProcessorClosesBeforeSupplier_lightJob() {
        test(true, false);
    }

    @Test
    public void whenMemberLeavesDuringProcessorCreation_thenNormalJobCleansUpAndRestarts() {
        test(false, false);
    }

    @Test
    public void whenProcessorCreationFailsAfterMemberLeaves_thenNormalJobRestarts() {
        test(false, true);
    }

    private void test(boolean useLightJob, boolean failFirstGet) {
        TestHazelcastInstanceFactory factory = createHazelcastInstanceFactory(2);
        String clusterName = randomName();
        HazelcastInstance survivingMember = factory.newHazelcastInstance(smallInstanceConfig().setClusterName(clusterName));
        HazelcastInstance departingMember = factory.newHazelcastInstance(smallInstanceConfig().setClusterName(clusterName));
        assertClusterSizeEventually(2, survivingMember, departingMember);

        UUID survivingMemberId = survivingMember.getCluster().getLocalMember().getUuid();
        Lifecycle lifecycle = new Lifecycle();
        LIFECYCLES.put(survivingMemberId, lifecycle);
        try {
            DAG dag = new DAG();
            dag.newVertex("source", new BlockingSupplier(failFirstGet)).localParallelism(1);
            Job job = useLightJob
                      ? survivingMember.getJet().newLightJob(dag)
                      : survivingMember.getJet().newJob(dag);
            assertOpenEventually("Supplier.get() did not start on the surviving member", lifecycle.getStarted, 30);

            JobExecutionService executions = getJetServiceBackend(survivingMember).getJobExecutionService();
            Long executionId = executions.getExecutionIdForJobId(job.getId());
            assertThat(executionId).isNotNull();
            departingMember.getLifecycleService().terminate();
            assertTrueEventually(() -> assertThat(executions.getExecutionContext(executionId)).isNull(), 15);
            assertThat(lifecycle.events).isEmpty();

            lifecycle.finishGet.countDown();
            assertOpenEventually("Supplier.close() did not finish", lifecycle.supplierClosed, 15);
            if (failFirstGet) {
                assertThat(lifecycle.events).containsExactly("supplier closed");
            } else {
                assertThat(lifecycle.events).containsExactly("processor created", "processor closed", "supplier closed");
            }
            if (!useLightJob) {
                JobAssertions.assertThat(job).eventuallyJobRunning(survivingMember, executionId);
            }
        } finally {
            lifecycle.finishGet.countDown();
            LIFECYCLES.remove(survivingMemberId);
        }
    }

    private static final class Lifecycle {
        private final CountDownLatch getStarted = new CountDownLatch(1);
        private final CountDownLatch finishGet = new CountDownLatch(1);
        private final CountDownLatch supplierClosed = new CountDownLatch(1);
        private final ConcurrentLinkedQueue<String> events = new ConcurrentLinkedQueue<>();
    }

    // This test needs to block get() and record both close calls for one supplier instance.
    private static final class BlockingSupplier implements ProcessorSupplier {
        @Serial
        private static final long serialVersionUID = 1L;

        private final boolean failFirstGet;
        private transient Lifecycle lifecycle;

        private BlockingSupplier(boolean failFirstGet) {
            this.failFirstGet = failFirstGet;
        }

        @Override
        public void init(@Nonnull Context context) {
            UUID memberId = context.hazelcastInstance().getCluster().getLocalMember().getUuid();
            lifecycle = LIFECYCLES.remove(memberId);
        }

        @Nonnull
        @Override
        public Collection<? extends Processor> get(int count) {
            if (lifecycle != null) {
                lifecycle.getStarted.countDown();
                assertOpenEventually("The test did not release Supplier.get()", lifecycle.finishGet, 60);
                if (failFirstGet) {
                    throw new IllegalStateException("Processor creation failed");
                }
                lifecycle.events.add("processor created");
            }
            return List.of(new AbstractProcessor() {
                @Override
                public boolean complete() {
                    return false;
                }

                @Override
                public void close() {
                    if (lifecycle != null) {
                        lifecycle.events.add("processor closed");
                    }
                }
            });
        }

        @Override
        public void close(@Nullable Throwable error) {
            if (lifecycle != null) {
                lifecycle.events.add("supplier closed");
                lifecycle.supplierClosed.countDown();
            }
        }
    }
}
