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

package com.hazelcast.spi.impl.operationservice.impl;

import com.hazelcast.config.Config;
import com.hazelcast.core.HazelcastException;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.nio.ObjectDataInput;
import com.hazelcast.nio.ObjectDataOutput;
import com.hazelcast.nio.serialization.DataSerializableFactory;
import com.hazelcast.nio.serialization.IdentifiedDataSerializable;
import com.hazelcast.spi.impl.operationexecutor.impl.PartitionOperationThread;
import com.hazelcast.spi.impl.operationservice.Operation;
import com.hazelcast.spi.impl.operationservice.OperationFactory;
import com.hazelcast.spi.impl.operationservice.impl.operations.PartitionAwareOperationFactory;
import com.hazelcast.test.ExpectedRuntimeException;
import com.hazelcast.test.HazelcastParallelClassRunner;
import com.hazelcast.test.HazelcastTestSupport;
import com.hazelcast.test.TestHazelcastInstanceFactory;
import com.hazelcast.test.annotation.ParallelJVMTest;
import com.hazelcast.test.annotation.QuickTest;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;

import java.io.IOException;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedList;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static com.hazelcast.spi.properties.ClusterProperty.OPERATION_CALL_TIMEOUT_MILLIS;
import static com.hazelcast.spi.properties.ClusterProperty.PARTITION_COUNT;
import static com.hazelcast.spi.properties.ClusterProperty.PARTITION_OPERATION_THREAD_COUNT;
import static com.hazelcast.test.Accessors.getOperationService;
import static java.util.Collections.emptyList;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;

@RunWith(HazelcastParallelClassRunner.class)
@Category({QuickTest.class, ParallelJVMTest.class})
public class OperationServiceImpl_invokeOnPartitionsTest extends HazelcastTestSupport {

    private static final int UNREADABLE_RESULT_FACTORY_ID = 456;
    private static final int UNREADABLE_RESULT_OPERATION_FACTORY_CLASS_ID = 1;
    private static final int UNREADABLE_RESULT_CLASS_ID = 2;
    private static volatile boolean unreadableResultThrowsError;

    @Test
    public void test_onAllPartitions() throws Exception {
        Config config = new Config().setProperty(PARTITION_COUNT.getName(), "100");
        HazelcastInstance hz = createHazelcastInstance(config);
        OperationServiceImpl opService = getOperationService(hz);

        Map<Integer, Object> result = opService.invokeOnAllPartitions(null, new OperationFactoryImpl());

        assertEquals(100, result.size());
        for (Map.Entry<Integer, Object> entry : result.entrySet()) {
            int partitionId = entry.getKey();
            assertEquals(partitionId * 2, entry.getValue());
        }
    }

    @Test
    public void test_onSelectedPartitions() throws Exception {
        Config config = new Config().setProperty(PARTITION_COUNT.getName(), "100");
        HazelcastInstance hz = createHazelcastInstance(config);
        OperationServiceImpl opService = getOperationService(hz);

        Collection<Integer> partitions = new LinkedList<>();
        Collections.addAll(partitions, 1, 2, 3);
        Map<Integer, Object> result = opService.invokeOnPartitions(null, new OperationFactoryImpl(), partitions);

        assertEquals(3, result.size());
        for (Map.Entry<Integer, Object> entry : result.entrySet()) {
            int partitionId = entry.getKey();
            assertEquals(partitionId * 2, entry.getValue());
        }
    }

    @Test
    public void test_onEmptyPartitionLIst() throws Exception {
        Config config = new Config().setProperty(PARTITION_COUNT.getName(), "100");
        HazelcastInstance hz = createHazelcastInstance(config);
        OperationServiceImpl opService = getOperationService(hz);

        Map<Integer, Object> result = opService.invokeOnPartitions(null, new OperationFactoryImpl(), emptyList());

        assertEquals(0, result.size());
    }

    @Test
    public void testAsync_onAllPartitions_getResponeViaFuture() throws Exception {
        Config config = new Config().setProperty(PARTITION_COUNT.getName(), "100");
        HazelcastInstance hz = createHazelcastInstance(config);
        OperationServiceImpl opService = getOperationService(hz);

        Future<Map<Integer, Object>> future = opService.invokeOnAllPartitionsAsync(null, new OperationFactoryImpl());

        Map<Integer, Object> result = future.get();
        assertEquals(100, result.size());
        for (Map.Entry<Integer, Object> entry : result.entrySet()) {
            int partitionId = entry.getKey();
            assertEquals(partitionId * 2, entry.getValue());
        }
    }

    @Test
    public void testAsync_onSelectedPartitions_getResponeViaFuture() throws Exception {
        Config config = new Config().setProperty(PARTITION_COUNT.getName(), "100");
        HazelcastInstance hz = createHazelcastInstance(config);
        OperationServiceImpl opService = getOperationService(hz);

        Collection<Integer> partitions = new LinkedList<>();
        Collections.addAll(partitions, 1, 2, 3);
        Future<Map<Integer, Object>> future = opService.invokeOnPartitionsAsync(null, new OperationFactoryImpl(), partitions);

        Map<Integer, Object> result = future.get();
        assertEquals(3, result.size());
        for (Map.Entry<Integer, Object> entry : result.entrySet()) {
            int partitionId = entry.getKey();
            assertEquals(partitionId * 2, entry.getValue());
        }
    }

    @Test
    public void testAsync_onEmptyPartitionList_getResponeViaFuture() throws Exception {
        Config config = new Config().setProperty(PARTITION_COUNT.getName(), "100");
        HazelcastInstance hz = createHazelcastInstance(config);
        OperationServiceImpl opService = getOperationService(hz);

        Future<Map<Integer, Object>> future = opService.invokeOnPartitionsAsync(null, new OperationFactoryImpl(), emptyList());

        Map<Integer, Object> result = future.get();
        assertEquals(0, result.size());
    }

    @Test
    public void testAsync_onAllPartitions_getResponseViaCallback() {
        Config config = new Config().setProperty(PARTITION_COUNT.getName(), "100");
        HazelcastInstance hz = createHazelcastInstance(config);
        OperationServiceImpl opService = getOperationService(hz);

        final AtomicReference<Map<Integer, Object>> resultReference = new AtomicReference<>();
        final CountDownLatch responseLatch = new CountDownLatch(1);
        opService.invokeOnAllPartitionsAsync(null, new OperationFactoryImpl()).whenComplete((v, t) -> {
            if (t == null) {
                resultReference.set(v);
                responseLatch.countDown();
            }
        });

        assertOpenEventually(responseLatch);
        Map<Integer, Object> result = resultReference.get();
        assertEquals(100, result.size());
        for (Map.Entry<Integer, Object> entry : result.entrySet()) {
            int partitionId = entry.getKey();
            assertEquals(partitionId * 2, entry.getValue());
        }
    }

    @Test
    public void testAsync_onSelectedPartitions_getResponseViaCallback() {
        Config config = new Config().setProperty(PARTITION_COUNT.getName(), "100");
        HazelcastInstance hz = createHazelcastInstance(config);
        OperationServiceImpl opService = getOperationService(hz);

        Collection<Integer> partitions = new LinkedList<>();
        Collections.addAll(partitions, 1, 2, 3);

        final AtomicReference<Map<Integer, Object>> resultReference = new AtomicReference<>();
        final CountDownLatch responseLatch = new CountDownLatch(1);
        opService.invokeOnPartitionsAsync(null, new OperationFactoryImpl(), partitions).whenComplete((v, t) -> {
            if (t == null) {
                resultReference.set(v);
                responseLatch.countDown();
            }
        });

        assertOpenEventually(responseLatch);
        Map<Integer, Object> result = resultReference.get();
        assertEquals(3, result.size());
        for (Map.Entry<Integer, Object> entry : result.entrySet()) {
            int partitionId = entry.getKey();
            assertEquals(partitionId * 2, entry.getValue());
        }
    }

    @Test
    public void testAsync_onEmptyPartitionList_getResponseViaCallback() {
        Config config = new Config().setProperty(PARTITION_COUNT.getName(), "100");
        HazelcastInstance hz = createHazelcastInstance(config);
        OperationServiceImpl opService = getOperationService(hz);

        final AtomicReference<Map<Integer, Object>> resultReference = new AtomicReference<>();
        final CountDownLatch responseLatch = new CountDownLatch(1);
        opService.invokeOnPartitionsAsync(null, new OperationFactoryImpl(), emptyList()).whenComplete((v, t) -> {
            if (t == null) {
                resultReference.set(v);
                responseLatch.countDown();
            }
        });

        assertOpenEventually(responseLatch);
        Map<Integer, Object> result = resultReference.get();
        assertEquals(0, result.size());
    }

    @Test
    public void testLongRunning() throws Exception {
        Config config = new Config()
                .setProperty(OPERATION_CALL_TIMEOUT_MILLIS.getName(), "10000")
                .setProperty(PARTITION_COUNT.getName(), "10");
        config.getSerializationConfig().addDataSerializableFactory(123, new SlowOperationSerializationFactory());
        TestHazelcastInstanceFactory hzFactory = createHazelcastInstanceFactory(2);
        HazelcastInstance hz1 = hzFactory.newHazelcastInstance(config);
        HazelcastInstance hz2 = hzFactory.newHazelcastInstance(config);
        warmUpPartitions(hz1, hz2);
        OperationServiceImpl opService = getOperationService(hz1);

        Map<Integer, Object> result = opService.invokeOnAllPartitions(null, new SlowOperationFactoryImpl());

        assertEquals(10, result.size());
        for (Map.Entry<Integer, Object> entry : result.entrySet()) {
            int partitionId = entry.getKey();
            assertEquals(partitionId * 2, entry.getValue());
        }
    }

    @Test
    public void testPartitionScopeIsRespectedForPartitionAwareFactories() throws Exception {
        Config config = new Config().setProperty(PARTITION_COUNT.getName(), "100");
        config.getSerializationConfig()
                .addDataSerializableFactory(321, new PartitionAwareOperationFactoryDataSerializableFactory());
        HazelcastInstance hz = createHazelcastInstance(config);
        OperationServiceImpl opService = getOperationService(hz);

        Map<Integer, Object> result = opService
                .invokeOnPartitions(null, new PartitionAwareOperationFactoryImpl(new int[]{0, 1, 2}), new int[]{1});

        assertEquals(1, result.size());
        assertEquals(2, result.values().iterator().next());
    }

    @Test
    public void testFailureInCompletionCallback_completesFutureExceptionally() {
        Config config = new Config().setProperty(PARTITION_COUNT.getName(), "1");
        HazelcastInstance hz = createHazelcastInstance(config);
        OperationServiceImpl opService = getOperationService(hz);

        CompletableFuture<Map<Integer, Object>> future =
                opService.invokeOnAllPartitionsAsync(null, new FailingRetryOperationFactory());

        assertThatThrownBy(() -> future.get(ASSERT_TRUE_EVENTUALLY_TIMEOUT, SECONDS))
                .isInstanceOf(ExecutionException.class)
                .hasCauseInstanceOf(IllegalStateException.class)
                .hasRootCauseMessage("Cannot create retry operation");
    }

    @Test
    public void testUnreadableResultFromRemoteMember_completesFutureExceptionally() {
        Config config = new Config().setProperty(PARTITION_COUNT.getName(), "10");
        config.getSerializationConfig()
                .addDataSerializableFactory(UNREADABLE_RESULT_FACTORY_ID, new UnreadableResultSerializationFactory());
        TestHazelcastInstanceFactory hzFactory = createHazelcastInstanceFactory(2);
        HazelcastInstance hz1 = hzFactory.newHazelcastInstance(config);
        HazelcastInstance hz2 = hzFactory.newHazelcastInstance(config);
        warmUpPartitions(hz1, hz2);
        OperationServiceImpl opService = getOperationService(hz1);

        for (boolean throwsError : new boolean[]{false, true}) {
            unreadableResultThrowsError = throwsError;

            CompletableFuture<Map<Integer, Object>> future =
                    opService.invokeOnAllPartitionsAsync(null, new UnreadableResultOperationFactory());

            assertThatThrownBy(() -> future.get(ASSERT_TRUE_EVENTUALLY_TIMEOUT, SECONDS))
                    .isInstanceOf(ExecutionException.class)
                    .hasRootCauseMessage("Cannot read partition result");
        }
    }

    @Test
    public void testFailureInFactoryOnPartitionThread_partitionsAreRetried() throws Exception {
        HazelcastInstance hz = createHazelcastInstance(tenPartitionsOnTwoThreads());
        OperationServiceImpl opService = getOperationService(hz);

        FailingOnPartitionThreadOperationFactory factory = new FailingOnPartitionThreadOperationFactory();
        Future<Map<Integer, Object>> future = opService.invokeOnAllPartitionsAsync(null, factory);

        Map<Integer, Object> result = future.get(ASSERT_TRUE_EVENTUALLY_TIMEOUT, SECONDS);
        assertEquals(10, factory.failures.get());
        assertEquals(10, result.size());
        for (Map.Entry<Integer, Object> entry : result.entrySet()) {
            int partitionId = entry.getKey();
            assertEquals(partitionId * 2, entry.getValue());
        }
    }

    @Test
    public void testFailureInPartitionAwareFactoryOnPartitionThread_partitionsAreRetried() throws Exception {
        HazelcastInstance hz = createHazelcastInstance(tenPartitionsOnTwoThreads());
        OperationServiceImpl opService = getOperationService(hz);

        FailingOnPartitionThreadPartitionAwareFactory factory = new FailingOnPartitionThreadPartitionAwareFactory();
        Future<Map<Integer, Object>> future = opService.invokeOnAllPartitionsAsync(null, factory);

        Map<Integer, Object> result = future.get(ASSERT_TRUE_EVENTUALLY_TIMEOUT, SECONDS);
        assertEquals(10, factory.failures.get());
        assertEquals(10, result.size());
        for (Map.Entry<Integer, Object> entry : result.entrySet()) {
            int partitionId = entry.getKey();
            assertEquals(partitionId * 2, entry.getValue());
        }
    }

    @Test
    public void testFailureInFactoryOnEveryThread_completesFutureExceptionally() {
        HazelcastInstance hz = createHazelcastInstance(tenPartitionsOnTwoThreads());
        OperationServiceImpl opService = getOperationService(hz);

        CompletableFuture<Map<Integer, Object>> future =
                opService.invokeOnAllPartitionsAsync(null, new AlwaysFailingOperationFactory());

        assertThatThrownBy(() -> future.get(ASSERT_TRUE_EVENTUALLY_TIMEOUT, SECONDS))
                .isInstanceOf(ExecutionException.class)
                .hasCauseInstanceOf(IllegalStateException.class)
                .hasRootCauseMessage("Cannot create operation");
    }

    @Test
    public void testFailureInFactoryOnLocalPartitionThreads_completesFutureExceptionally() {
        HazelcastInstance hz = createHazelcastInstance(tenPartitionsOnTwoThreads());
        warmUpPartitions(hz);
        OperationServiceImpl opService = getOperationService(hz);

        assertThatThrownBy(() -> opService.invokeOnRelevantLocalPartitions(null, new AlwaysFailingOperationFactory(), 0,
                SECONDS.toMillis(ASSERT_TRUE_EVENTUALLY_TIMEOUT)))
                .isInstanceOf(ExecutionException.class)
                .hasCauseInstanceOf(HazelcastException.class)
                .hasMessageContaining("after 10 retries");
    }

    // Two partition threads for ten partitions, so a factory failure is followed by more partitions in the same batch.
    private static Config tenPartitionsOnTwoThreads() {
        return new Config()
                .setProperty(PARTITION_COUNT.getName(), "10")
                .setProperty(PARTITION_OPERATION_THREAD_COUNT.getName(), "2");
    }

    /**
     * Fails the first operation it creates and throws on every later creation.
     */
    private static class FailingRetryOperationFactory extends AbstractOperationFactory {
        private final AtomicBoolean created = new AtomicBoolean();

        @Override
        public Operation createOperation() {
            if (created.compareAndSet(false, true)) {
                return new FailingOperation();
            }
            throw new IllegalStateException("Cannot create retry operation");
        }

        @Override
        public int getFactoryId() {
            return 0;
        }

        @Override
        public int getClassId() {
            return 0;
        }
    }

    private static class FailingOperation extends Operation {
        @Override
        public void run() {
            throw new ExpectedRuntimeException();
        }
    }

    private static class UnreadableResultOperationFactory extends AbstractOperationFactory {
        @Override
        public Operation createOperation() {
            return new UnreadableResultOperation();
        }

        @Override
        public int getFactoryId() {
            return UNREADABLE_RESULT_FACTORY_ID;
        }

        @Override
        public int getClassId() {
            return UNREADABLE_RESULT_OPERATION_FACTORY_CLASS_ID;
        }
    }

    private static class UnreadableResultOperation extends Operation {
        @Override
        public void run() {
        }

        @Override
        public Object getResponse() {
            return new UnreadableResult();
        }
    }

    // writes normally, so only the member reading the response fails
    private static class UnreadableResult implements IdentifiedDataSerializable {
        @Override
        public void writeData(ObjectDataOutput out) {
        }

        @Override
        public void readData(ObjectDataInput in) throws IOException {
            if (unreadableResultThrowsError) {
                throw new NoClassDefFoundError("Cannot read partition result");
            }
            throw new IOException("Cannot read partition result");
        }

        @Override
        public int getFactoryId() {
            return UNREADABLE_RESULT_FACTORY_ID;
        }

        @Override
        public int getClassId() {
            return UNREADABLE_RESULT_CLASS_ID;
        }
    }

    private static class UnreadableResultSerializationFactory implements DataSerializableFactory {
        @Override
        public IdentifiedDataSerializable create(int typeId) {
            return typeId == UNREADABLE_RESULT_CLASS_ID ? new UnreadableResult() : new UnreadableResultOperationFactory();
        }
    }

    private static class OperationFactoryImpl extends AbstractOperationFactory {
        @Override
        public Operation createOperation() {
            return new OperationImpl();
        }

        @Override
        public int getFactoryId() {
            return 0;
        }

        @Override
        public int getClassId() {
            return 0;
        }
    }

    // Fails inside PartitionIteratingOperation on the partition threads, but succeeds when the caller retries the partitions.
    private static class FailingOnPartitionThreadOperationFactory extends OperationFactoryImpl {
        private final AtomicInteger failures = new AtomicInteger();

        @Override
        public Operation createOperation() {
            if (Thread.currentThread() instanceof PartitionOperationThread) {
                failures.incrementAndGet();
                throw new IllegalStateException("Expected failure on a partition thread");
            }
            return super.createOperation();
        }
    }

    private static class AlwaysFailingOperationFactory extends OperationFactoryImpl {
        @Override
        public Operation createOperation() {
            throw new IllegalStateException("Cannot create operation");
        }
    }

    private static class SlowOperationFactoryImpl extends AbstractOperationFactory {
        @Override
        public Operation createOperation() {
            return new SlowOperation();
        }

        @Override
        public int getFactoryId() {
            return 123;
        }

        @Override
        public int getClassId() {
            return 145;
        }
    }

    private static class SlowOperationSerializationFactory implements DataSerializableFactory {
        @Override
        public IdentifiedDataSerializable create(int typeId) {
            return new SlowOperationFactoryImpl();
        }
    }

    private abstract static class AbstractOperationFactory implements OperationFactory {
        @Override
        public void writeData(ObjectDataOutput out) throws IOException {
        }

        @Override
        public void readData(ObjectDataInput in) throws IOException {
        }
    }

    private static class OperationImpl extends Operation {
        private int response;

        @Override
        public void run() {
            response = getPartitionId() * 2;
        }

        @Override
        public Object getResponse() {
            return response;
        }
    }

    private static class SlowOperation extends Operation {
        private int response;

        @Override
        public void run() {
            sleepSeconds(20);
            response = getPartitionId() * 2;
        }

        @Override
        public Object getResponse() {
            return response;
        }
    }

    private static class PartitionAwareOperationFactoryImpl extends PartitionAwareOperationFactory {
        PartitionAwareOperationFactoryImpl(int[] partitions) {
            this.partitions = partitions;
        }

         PartitionAwareOperationFactoryImpl() {
        }

        @Override
        public Operation createPartitionOperation(int partition) {
            return new OperationImpl();
        }

        @Override
        public int getFactoryId() {
            return 321;
        }

        @Override
        public int getClassId() {
            return 654;
        }

        @Override
        public void writeData(ObjectDataOutput out) throws IOException {
            out.writeIntArray(partitions);
        }

        @Override
        public void readData(ObjectDataInput in) throws IOException {
            this.partitions = in.readIntArray();
        }
    }

    private static class FailingOnPartitionThreadPartitionAwareFactory extends PartitionAwareOperationFactoryImpl {
        private final AtomicInteger failures = new AtomicInteger();

        @Override
        public Operation createPartitionOperation(int partition) {
            if (Thread.currentThread() instanceof PartitionOperationThread) {
                failures.incrementAndGet();
                throw new IllegalStateException("Expected failure on a partition thread");
            }
            return super.createPartitionOperation(partition);
        }
    }

    private static class PartitionAwareOperationFactoryDataSerializableFactory implements DataSerializableFactory {
        @Override
        public IdentifiedDataSerializable create(int typeId) {
            return new PartitionAwareOperationFactoryImpl();
        }
    }

}
