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

import com.hazelcast.nio.serialization.HazelcastSerializationException;
import com.hazelcast.test.HazelcastParallelClassRunner;
import com.hazelcast.test.annotation.ParallelJVMTest;
import com.hazelcast.test.annotation.QuickTest;
import org.junit.Before;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;

import static java.util.concurrent.CompletableFuture.completedFuture;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/**
 * A completion value that fails to resolve, for example a response that fails to
 * deserialise, must reach each dependent as its failure instead of escaping.
 */
@RunWith(HazelcastParallelClassRunner.class)
@Category({QuickTest.class, ParallelJVMTest.class})
public class AbstractInvocationFuture_ThrowingResolveTest extends AbstractInvocationFuture_AbstractTest {

    private final Object unresolvable = new Object();
    private final HazelcastSerializationException failure = new HazelcastSerializationException("readData failed");

    @Before
    public void setupThrowingResolve() {
        future = new TestFuture() {
            @Override
            protected Object resolve(Object value) {
                if (value == unresolvable) {
                    throw failure;
                }
                return super.resolve(value);
            }
        };
    }

    @Test
    public void whenResolveThrows_thenDependentsRegisteredBeforeCompletionReceiveFailure() throws Exception {
        Future<Object> waiter = spawn(() -> future.get());
        // the parked thread is the only waiter, so it is stored as the state itself
        assertTrueEventually(() -> assertTrue(future.state instanceof Thread thread
                && thread.getState() == Thread.State.WAITING));
        Map<String, CompletableFuture<?>> dependents = registerDependents();

        assertTrue(future.complete(unresolvable));

        assertDependentsReceiveFailure(dependents);
        ExecutionException waiterFailure = assertThrows(ExecutionException.class, () -> waiter.get(10, SECONDS));
        assertSame(failure, waiterFailure.getCause());
    }

    @Test
    public void whenResolveThrows_thenDependentsRegisteredAfterCompletionReceiveFailure() throws Exception {
        assertTrue(future.complete(unresolvable));

        assertDependentsReceiveFailure(registerDependents());
    }

    // one dependent per registration path; handle and exceptionally return the failure they receive
    private Map<String, CompletableFuture<?>> registerDependents() {
        CompletableFuture<Object> neverCompletes = new CompletableFuture<>();
        Map<String, CompletableFuture<?>> dependents = new LinkedHashMap<>();
        dependents.put("thenApply", future.thenApplyAsync(v -> v));
        dependents.put("thenAccept", future.thenAcceptAsync(v -> { }));
        dependents.put("thenRun", future.thenRunAsync(() -> { }));
        dependents.put("handle", future.handleAsync((v, t) -> t));
        dependents.put("whenComplete", future.whenCompleteAsync((v, t) -> { }));
        dependents.put("exceptionally", future.exceptionally(t -> t));
        dependents.put("thenCompose", future.thenComposeAsync(v -> completedFuture(v)));
        dependents.put("thenCombine", future.thenCombineAsync(completedFuture(null), (a, b) -> a));
        dependents.put("thenAcceptBoth", future.thenAcceptBothAsync(completedFuture(null), (a, b) -> { }));
        dependents.put("runAfterBoth", future.runAfterBothAsync(completedFuture(null), () -> { }));
        dependents.put("applyToEither", future.applyToEitherAsync(neverCompletes, v -> v));
        dependents.put("acceptEither", future.acceptEitherAsync(neverCompletes, v -> { }));
        dependents.put("runAfterEither", future.runAfterEitherAsync(neverCompletes, () -> { }));
        return dependents;
    }

    private void assertDependentsReceiveFailure(Map<String, CompletableFuture<?>> dependents) throws Exception {
        for (Map.Entry<String, CompletableFuture<?>> dependent : dependents.entrySet()) {
            Object outcome;
            try {
                outcome = dependent.getValue().get(10, SECONDS);
            } catch (ExecutionException e) {
                outcome = e.getCause();
            }
            assertSame(dependent.getKey(), failure, outcome);
        }
    }
}
