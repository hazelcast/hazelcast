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

import com.hazelcast.core.HazelcastInstanceNotActiveException;
import com.hazelcast.test.HazelcastParallelClassRunner;
import com.hazelcast.test.annotation.ParallelJVMTest;
import com.hazelcast.test.annotation.QuickTest;
import org.junit.Assert;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;

import static java.util.concurrent.CompletableFuture.completedFuture;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

/**
 * A dependent whose executor throws must fail exceptionally and must not stop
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

    @Test
    public void whenExecutorThrowsError_thenDependentsRegisteredBeforeCompletionFail() {
        assertDependentsBeforeCompletionFail(new OutOfMemoryError("unable to create native thread"));
    }

    @Test
    public void whenExecutorThrowsRuntimeException_thenDependentsRegisteredBeforeCompletionFail() {
        assertDependentsBeforeCompletionFail(new IllegalStateException("executor broken"));
    }

    @Test
    public void whenExecutorRejects_thenDependentsRegisteredBeforeCompletionFail() {
        assertDependentsBeforeCompletionFail(new RejectedExecutionException("executor shut down"));
    }

    @Test
    public void whenExecutorThrowsError_thenDependentsRegisteredAfterCompletionFail() {
        assertDependentsAfterCompletionFail(new OutOfMemoryError("unable to create native thread"));
    }

    @Test
    public void whenExecutorThrowsRuntimeException_thenDependentsRegisteredAfterCompletionFail() {
        assertDependentsAfterCompletionFail(new IllegalStateException("executor broken"));
    }

    @Test
    public void whenExecutorRejects_thenDependentsRegisteredAfterCompletionFail() {
        assertDependentsAfterCompletionFail(new RejectedExecutionException("executor shut down"));
    }

    @Test
    public void whenExecutorThrowsError_thenBiDependentsFailWhenOtherCompletesLast() {
        assertBiDependentsFailWhenOtherCompletesLast(new OutOfMemoryError("unable to create native thread"), false);
        future = new TestFuture();
        assertBiDependentsFailWhenOtherCompletesLast(new OutOfMemoryError("unable to create native thread"), true);
    }

    @Test
    public void whenExecutorThrowsRuntimeException_thenBiDependentsFailWhenOtherCompletesLast() {
        assertBiDependentsFailWhenOtherCompletesLast(new IllegalStateException("executor broken"), false);
        future = new TestFuture();
        assertBiDependentsFailWhenOtherCompletesLast(new IllegalStateException("executor broken"), true);
    }

    @Test
    public void whenExecutorRejects_thenBiDependentsFailWhenOtherCompletesLast() {
        assertBiDependentsFailWhenOtherCompletesLast(new RejectedExecutionException("executor shut down"), false);
        future = new TestFuture();
        assertBiDependentsFailWhenOtherCompletesLast(new RejectedExecutionException("executor shut down"), true);
    }

    @Test
    public void whenExecutorThrowsError_thenEitherDependentsFailWhenOtherCompletesFirst() {
        assertEitherDependentsFailWhenOtherCompletesFirst(new OutOfMemoryError("unable to create native thread"));
    }

    @Test
    public void whenExecutorThrowsRuntimeException_thenEitherDependentsFailWhenOtherCompletesFirst() {
        assertEitherDependentsFailWhenOtherCompletesFirst(new IllegalStateException("executor broken"));
    }

    @Test
    public void whenExecutorRejects_thenEitherDependentsFailWhenOtherCompletesFirst() {
        assertEitherDependentsFailWhenOtherCompletesFirst(new RejectedExecutionException("executor shut down"));
    }

    private void assertDependentsBeforeCompletionFail(Throwable executorFailure) {
        Executor failingExecutor = throwingExecutor(executorFailure);
        Map<String, CompletableFuture<?>> dependents = registerDependents(failingExecutor);

        Throwable thrown = assertThrows(Throwable.class, () -> future.complete(value));
        assertSame(executorFailure, thrown);

        assertDependentsFailed(dependents, executorFailure);
    }

    private void assertDependentsAfterCompletionFail(Throwable executorFailure) {
        assertTrue(future.complete(value));
        Executor failingExecutor = throwingExecutor(executorFailure);
        Map<String, CompletableFuture<?>> dependents = registerDependents(failingExecutor);

        assertDependentsFailed(dependents, executorFailure);
    }

    private void assertBiDependentsFailWhenOtherCompletesLast(Throwable executorFailure, boolean completeBeforeRegister) {
        if (completeBeforeRegister) {
            assertTrue(future.complete(value));
        }
        CompletableFuture<Object> other = new CompletableFuture<>();
        Executor failingExecutor = throwingExecutor(executorFailure);
        Map<String, CompletableFuture<?>> dependents = new LinkedHashMap<>();
        dependents.put("thenCombineAsync", future.thenCombineAsync(other, (a, b) -> a, failingExecutor));
        dependents.put("thenAcceptBothAsync", future.thenAcceptBothAsync(other, (a, b) -> { }, failingExecutor));
        dependents.put("runAfterBothAsync", future.runAfterBothAsync(other, () -> { }, failingExecutor));

        if (!completeBeforeRegister) {
            assertTrue(future.complete(value));
        }
        assertTrue(other.complete("otherValue"));

        assertDependentsFailed(dependents, executorFailure);
    }

    private void assertEitherDependentsFailWhenOtherCompletesFirst(Throwable executorFailure) {
        CompletableFuture<Object> other = new CompletableFuture<>();
        Executor failingExecutor = throwingExecutor(executorFailure);
        Map<String, CompletableFuture<?>> dependents = new LinkedHashMap<>();
        dependents.put("applyToEitherAsync", future.applyToEitherAsync(other, v -> v, failingExecutor));
        dependents.put("acceptEitherAsync", future.acceptEitherAsync(other, v -> { }, failingExecutor));
        dependents.put("runAfterEitherAsync", future.runAfterEitherAsync(other, () -> { }, failingExecutor));

        assertTrue(other.complete("otherValue"));

        assertDependentsFailed(dependents, executorFailure);
    }

    private void assertDependentsFailed(Map<String, CompletableFuture<?>> dependents, Throwable executorFailure) {
        for (Map.Entry<String, CompletableFuture<?>> entry : dependents.entrySet()) {
            assertTrue(entry.getKey(), entry.getValue().isDone());
            ExecutionException ex = Assert.assertThrows(entry.getKey(), ExecutionException.class,
                    entry.getValue()::get);
            if (executorFailure instanceof RejectedExecutionException) {
                assertTrue(entry.getKey() + " cause was " + ex.getCause(),
                        ex.getCause() instanceof HazelcastInstanceNotActiveException);
            } else {
                assertSame(entry.getKey(), executorFailure, ex.getCause());
            }
        }
    }

    private Map<String, CompletableFuture<?>> registerDependents(Executor failingExecutor) {
        CompletableFuture<Object> neverCompletes = new CompletableFuture<>();
        Map<String, CompletableFuture<?>> dependents = new LinkedHashMap<>();
        dependents.put("handleAsync", future.handleAsync((v, t) -> v, failingExecutor));
        dependents.put("thenApplyAsync", future.thenApplyAsync(v -> v, failingExecutor));
        dependents.put("whenCompleteAsync", future.whenCompleteAsync((v, t) -> { }, failingExecutor));
        dependents.put("thenAcceptAsync", future.thenAcceptAsync(v -> { }, failingExecutor));
        dependents.put("thenRunAsync", future.thenRunAsync(() -> { }, failingExecutor));
        dependents.put("thenComposeAsync", future.thenComposeAsync(v -> completedFuture(v), failingExecutor));
        dependents.put("thenCombineAsync", future.thenCombineAsync(completedFuture(null), (a, b) -> a, failingExecutor));
        dependents.put("thenAcceptBothAsync", future.thenAcceptBothAsync(completedFuture(null), (a, b) -> { }, failingExecutor));
        dependents.put("runAfterBothAsync", future.runAfterBothAsync(completedFuture(null), () -> { }, failingExecutor));
        dependents.put("applyToEitherAsync", future.applyToEitherAsync(neverCompletes, v -> v, failingExecutor));
        dependents.put("acceptEitherAsync", future.acceptEitherAsync(neverCompletes, v -> { }, failingExecutor));
        dependents.put("runAfterEitherAsync", future.runAfterEitherAsync(neverCompletes, () -> { }, failingExecutor));
        return dependents;
    }

    private static Executor throwingExecutor(Throwable executorFailure) {
        return command -> {
            if (executorFailure instanceof Error error) {
                throw error;
            }
            throw (RuntimeException) executorFailure;
        };
    }

    private void assertEarlierWaiterIsWoken(Throwable executorFailure) throws Exception {
        Future<Object> waiter = spawn(() -> future.get());
        // the parked thread is the only waiter, so it is stored as the state itself
        assertTrueEventually(() -> assertTrue(future.state instanceof Thread thread
                && thread.getState() == Thread.State.WAITING));
        future.handleAsync((v, t) -> v, throwingExecutor(executorFailure));

        Throwable thrown = assertThrows(Throwable.class, () -> future.complete(value));
        assertSame(executorFailure, thrown);

        assertCompletesEventually(waiter, 10);
        assertEquals(value, waiter.get());
    }
}
