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

package com.hazelcast.spi.impl;

import com.hazelcast.test.HazelcastParallelClassRunner;
import com.hazelcast.test.annotation.ParallelJVMTest;
import com.hazelcast.test.annotation.QuickTest;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;

import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/**
 * A dependent whose executor throws while the future completes must not stop
 * the waiters registered before it from being woken.
 */
@RunWith(HazelcastParallelClassRunner.class)
@Category({QuickTest.class, ParallelJVMTest.class})
public class AbstractInvocationFuture_ThrowingExecutorTest extends AbstractInvocationFuture_AbstractTest {

    @Test
    public void whenExecutorThrowsError_thenEarlierWaiterIsWoken() throws Exception {
        assertEarlierWaiterIsWoken(new OutOfMemoryError("unable to create native thread"));
    }

    @Test
    public void whenExecutorRejects_thenEarlierWaiterIsWoken() throws Exception {
        assertEarlierWaiterIsWoken(new RejectedExecutionException());
    }

    private void assertEarlierWaiterIsWoken(Throwable executorFailure) throws Exception {
        Future<Object> waiter = spawn(() -> future.get());
        // the parked thread is the only waiter, so it is stored as the state itself
        assertTrueEventually(() -> assertTrue(future.state instanceof Thread thread
                && thread.getState() == Thread.State.WAITING));
        future.handleAsync((v, t) -> v, command -> {
            if (executorFailure instanceof Error error) {
                throw error;
            }
            throw (RuntimeException) executorFailure;
        });

        Throwable thrown = assertThrows(Throwable.class, () -> future.complete(value));
        assertSame(executorFailure, thrown);

        assertCompletesEventually(waiter, 10);
        assertEquals(value, waiter.get());
    }
}
