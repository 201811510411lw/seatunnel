/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.seatunnel.connectors.seatunnel.paimon.sink;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.options.Options;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class PaimonRecoveryCommitWaitTest {
    private static final String COMMIT_USER = "restored-user";

    @Test
    void configuredBudgetAllowsOrderedRecoveryBeyondThirtySeconds() throws Exception {
        AtomicLong clock = new AtomicLong();
        AtomicInteger reads = new AtomicInteger();
        PaimonSinkWriter.awaitRecoveredGlobalCommit(
                COMMIT_USER,
                55,
                120_000,
                () -> Optional.of(snapshot(reads.incrementAndGet() < 3 ? 54 : 55)),
                clock::get,
                nanos -> clock.addAndGet(TimeUnit.SECONDS.toNanos(31)));
        // At 31s the latest confirmed boundary is still 54. The former 30s cap fails there.
        assertEquals(3, reads.get());
        assertEquals(TimeUnit.SECONDS.toNanos(62), clock.get());
    }

    @Test
    void absentPaimonTimeoutWaitsWithoutAnArtificialDeadline() throws Exception {
        long configured = new CoreOptions(new Options()).commitTimeout();
        assertEquals(Long.MAX_VALUE, configured);
        AtomicLong clock = new AtomicLong(Long.MAX_VALUE - 10);
        AtomicInteger reads = new AtomicInteger();
        PaimonSinkWriter.awaitRecoveredGlobalCommit(
                COMMIT_USER,
                55,
                configured,
                () -> Optional.of(snapshot(reads.incrementAndGet() < 3 ? 54 : 55)),
                clock::get,
                nanos -> clock.addAndGet(TimeUnit.DAYS.toNanos(1)));
        assertEquals(3, reads.get());
        assertTrue(clock.get() < 0, "The monotonic clock crossed its signed long boundary");
    }

    @Test
    void configuredBudgetStillExpiresWithoutAcceptingAnOlderSnapshot() {
        AtomicLong clock = new AtomicLong(Long.MAX_VALUE - 10);
        long start = clock.get();
        AtomicInteger reads = new AtomicInteger();
        IOException failure =
                assertThrows(
                        IOException.class,
                        () ->
                                PaimonSinkWriter.awaitRecoveredGlobalCommit(
                                        COMMIT_USER,
                                        55,
                                        100,
                                        () -> {
                                            reads.incrementAndGet();
                                            return Optional.of(snapshot(54));
                                        },
                                        clock::get,
                                        clock::addAndGet));
        assertEquals(3, reads.get());
        assertEquals(TimeUnit.MILLISECONDS.toNanos(100), clock.get() - start);
        assertTrue(failure.getMessage().contains("checkpoint 55"));
        assertTrue(failure.getMessage().contains("last confirmed checkpoint=54"));
    }

    @ParameterizedTest
    @ValueSource(longs = {0, -1, Long.MIN_VALUE})
    void nonpositiveBudgetChecksOnceAndRefusesUnconfirmedRecovery(long timeout) {
        AtomicInteger reads = new AtomicInteger();
        assertThrows(
                IOException.class,
                () ->
                        PaimonSinkWriter.awaitRecoveredGlobalCommit(
                                COMMIT_USER,
                                55,
                                timeout,
                                () -> {
                                    reads.incrementAndGet();
                                    return Optional.of(snapshot(54));
                                },
                                () -> 0,
                                nanos -> {
                                    throw new AssertionError("An expired budget must not sleep");
                                }));
        assertEquals(1, reads.get());
    }

    @Test
    void zeroBudgetCanUseAnAlreadyConfirmedBoundary() throws Exception {
        PaimonSinkWriter.awaitRecoveredGlobalCommit(
                COMMIT_USER,
                55,
                0,
                () -> Optional.of(snapshot(55)),
                () -> 0,
                nanos -> {
                    throw new AssertionError("Confirmed recovery must not sleep");
                });
    }

    @Test
    void missingSnapshotAndOtherCommitUserNeverConfirmRecovery() {
        Snapshot other = snapshot(100);
        when(other.commitUser()).thenReturn("another-user");
        for (Optional<Snapshot> observed :
                java.util.Arrays.asList(Optional.<Snapshot>empty(), Optional.of(other))) {
            assertThrows(
                    IOException.class,
                    () ->
                            PaimonSinkWriter.awaitRecoveredGlobalCommit(
                                    COMMIT_USER, 55, 0, () -> observed, () -> 0, nanos -> {}));
        }
    }

    @Test
    void cancellationInterruptsUnboundedRecoveryAndPreservesInterruptStatus() {
        assertFalse(Thread.currentThread().isInterrupted());
        try {
            IOException failure =
                    assertThrows(
                            IOException.class,
                            () ->
                                    PaimonSinkWriter.awaitRecoveredGlobalCommit(
                                            COMMIT_USER,
                                            55,
                                            Long.MAX_VALUE,
                                            Optional::empty,
                                            () -> 0,
                                            nanos -> {
                                                throw new InterruptedException("cancelled");
                                            }));
            assertInstanceOf(InterruptedException.class, failure.getCause());
            assertTrue(Thread.currentThread().isInterrupted());
        } finally {
            Thread.interrupted();
        }
    }

    @Test
    void alreadyCancelledRecoveryDoesNotStartStorageLookup() {
        try {
            Thread.currentThread().interrupt();
            IOException failure =
                    assertThrows(
                            IOException.class,
                            () ->
                                    PaimonSinkWriter.awaitRecoveredGlobalCommit(
                                            COMMIT_USER,
                                            55,
                                            Long.MAX_VALUE,
                                            () -> {
                                                throw new AssertionError("Cancelled storage read");
                                            },
                                            () -> 0,
                                            nanos -> {}));
            assertInstanceOf(InterruptedException.class, failure.getCause());
            assertTrue(Thread.currentThread().isInterrupted());
        } finally {
            Thread.interrupted();
        }
    }

    @Test
    void cancellationDuringLookupCannotReopenTheWriterEvenWithAConfirmedSnapshot() {
        try {
            IOException failure =
                    assertThrows(
                            IOException.class,
                            () ->
                                    PaimonSinkWriter.awaitRecoveredGlobalCommit(
                                            COMMIT_USER,
                                            55,
                                            Long.MAX_VALUE,
                                            () -> {
                                                Thread.currentThread().interrupt();
                                                return Optional.of(snapshot(55));
                                            },
                                            () -> 0,
                                            nanos -> {}));
            assertInstanceOf(InterruptedException.class, failure.getCause());
            assertTrue(Thread.currentThread().isInterrupted());
        } finally {
            Thread.interrupted();
        }
    }

    @Test
    void storageInterruptionPreservesCancellationAndOtherFailuresFailClosed() {
        try {
            IOException failure =
                    assertThrows(
                            IOException.class,
                            () ->
                                    PaimonSinkWriter.awaitRecoveredGlobalCommit(
                                            COMMIT_USER,
                                            55,
                                            Long.MAX_VALUE,
                                            () -> {
                                                throw new InterruptedException("cancelled");
                                            },
                                            () -> 0,
                                            nanos -> {}));
            assertInstanceOf(InterruptedException.class, failure.getCause());
            assertTrue(Thread.currentThread().isInterrupted());
        } finally {
            Thread.interrupted();
        }
        IOException failure =
                assertThrows(
                        IOException.class,
                        () ->
                                PaimonSinkWriter.awaitRecoveredGlobalCommit(
                                        COMMIT_USER,
                                        55,
                                        Long.MAX_VALUE,
                                        () -> {
                                            throw new IOException("storage unavailable");
                                        },
                                        () -> 0,
                                        nanos -> {}));
        assertEquals("storage unavailable", failure.getCause().getMessage());
    }

    private static Snapshot snapshot(long identifier) {
        Snapshot snapshot = mock(Snapshot.class);
        when(snapshot.commitUser()).thenReturn(COMMIT_USER);
        when(snapshot.commitIdentifier()).thenReturn(identifier);
        return snapshot;
    }
}
