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

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;

import org.apache.seatunnel.api.common.metrics.TableMetrics;

import org.apache.paimon.Snapshot;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
import java.util.Optional;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class PaimonCommitMetricsTest {
    private final TableMetrics metrics =
            new TableMetrics("sink", Collections.singletonList("db.a"));
    private final AtomicReference<Snapshot> proof = new AtomicReference<>();
    private final AtomicBoolean fail = new AtomicBoolean();
    private final ExecutorService executor = mock(ExecutorService.class);
    private final PaimonCommitMetrics tracker =
            new PaimonCommitMetrics(
                    metrics,
                    "db.a",
                    "user",
                    () -> {
                        if (fail.get()) throw new IOException("unavailable");
                        return Optional.ofNullable(proof.get());
                    },
                    executor);

    @AfterEach
    void closeTracker() {
        tracker.close();
    }

    @Test
    void onlySuccessfulPreparedBoundariesAreConfirmedAndRepeatedProofIsIdempotent()
            throws Exception {
        assertEquals(0, table().get("committedRows").asLong());
        metrics.record("db.a", 10);
        assertEquals("UNAVAILABLE", table().get("commitStatus").asText());
        tracker.prepared(2);
        metrics.record("db.a", 20);
        tracker.prepared(3);
        proof.set(snapshot("user", 2));
        observe();
        assertEquals(1, table().get("committedRows").asLong());
        assertEquals(10, table().get("committedBytes").asLong());
        observe();
        assertEquals(1, table().get("committedRows").asLong());
        proof.set(snapshot("user", 3));
        observe();
        tracker.prepared(3); // same identifier + same absolute count does not double count
        observe();
        assertEquals(2, table().get("committedRows").asLong());
        assertEquals(30, table().get("committedBytes").asLong());
        metrics.record("db.a", 30); // not prepared: even a later snapshot cannot confirm it
        proof.set(snapshot("user", 9));
        observe();
        assertEquals(2, table().get("committedRows").asLong());
    }

    @Test
    void unknownBytesNeverInventCommittedBytesAndProofFailureRecovers() throws Exception {
        metrics.record("db.a", null);
        tracker.prepared(1);
        proof.set(snapshot("user", 1));
        observe();
        assertEquals(1, table().get("committedRows").asLong());
        assertTrue(table().get("committedBytes").isNull());
        fail.set(true);
        observe();
        assertTrue(table().get("committedRows").isNull());
        assertEquals(1, table().get("rows").asLong());
        fail.set(false);
        observe();
        assertEquals(1, table().get("committedRows").asLong());
    }

    @Test
    void unsupportedUncommittedRowAlsoHidesEarlierKnownCommittedBytes() throws Exception {
        metrics.record("db.a", 10);
        tracker.prepared(1);
        proof.set(snapshot("user", 1));
        observe();
        assertEquals(10, table().get("committedBytes").asLong());
        metrics.record("db.a", null);
        assertTrue(table().get("bytes").isNull());
        assertTrue(table().get("committedBytes").isNull());
        assertEquals(1, table().get("committedRows").asLong());
    }

    @Test
    void missingWrongUserRegressedAndExpiredProofsNeverBecomeFreshCounts() throws Exception {
        metrics.record("db.a", 3);
        tracker.prepared(2);
        observe();
        assertUnavailable();
        proof.set(snapshot("other", 99));
        observe();
        assertUnavailable();
        proof.set(snapshot("user", 2));
        observe();
        assertEquals(1, table().get("committedRows").asLong());
        proof.set(snapshot("user", 1));
        observe();
        assertUnavailable();
        proof.set(snapshot("user", 2));
        observe();
        tracker.observe(System.nanoTime() - TimeUnit.SECONDS.toNanos(6));
        assertUnavailable();
        metrics.confirmCommit("db.a", 1, 3L, System.currentTimeMillis() - 31_000);
        assertUnavailable();
    }

    @Test
    void restoresStartAtZeroAndNeverAttributeOldPendingCommitsToNewAttempt() throws Exception {
        tracker.restoredBoundary(50);
        proof.set(snapshot("user", 50));
        observe();
        assertEquals(0, table().get("committedRows").asLong());
        metrics.record("db.a", 11);
        tracker.prepared(51);
        observe();
        assertUnavailable();
        proof.set(snapshot("user", 51));
        observe();
        assertEquals(1, table().get("committedRows").asLong());
        assertEquals(11, table().get("committedBytes").asLong());
    }

    @Test
    void inconsistentIdentifierRetryAndBoundedBacklogFailOnlyCommitDomain() throws Exception {
        metrics.record("db.a", 4);
        tracker.prepared(1);
        metrics.record("db.a", 5);
        tracker.prepared(1);
        proof.set(snapshot("user", 1));
        observe();
        assertUnavailable();
        assertEquals(2, table().get("rows").asLong());
        TableMetrics bounded = new TableMetrics("sink", Collections.singletonList("db.b"));
        PaimonCommitMetrics b =
                new PaimonCommitMetrics(bounded, "db.b", "user", Optional::empty, executor);
        bounded.record("db.b", 1);
        for (int i = 0; i <= PaimonCommitMetrics.MAX_BOUNDARIES; i++) {
            bounded.record("db.b", 1);
            b.prepared(i);
        }
        assertEquals("UNAVAILABLE", json(bounded).get("commitStatus").asText());
        assertEquals(PaimonCommitMetrics.MAX_BOUNDARIES + 2, json(bounded).get("rows").asLong());
    }

    @Test
    void emptyCheckpointsWithoutNewSnapshotsDoNotExhaustProofBacklog() throws Exception {
        metrics.record("db.a", 4);
        tracker.prepared(1);
        proof.set(snapshot("user", 1));
        observe();
        for (int i = 2; i <= PaimonCommitMetrics.MAX_BOUNDARIES + 5; i++) {
            tracker.prepared(i);
        }
        observe();
        assertEquals("AVAILABLE", table().get("commitStatus").asText());
        assertEquals(1, table().get("committedRows").asLong());
        metrics.record("db.a", 5);
        long next = PaimonCommitMetrics.MAX_BOUNDARIES + 6;
        tracker.prepared(next);
        proof.set(snapshot("user", next));
        observe();
        assertEquals(2, table().get("committedRows").asLong());
        assertEquals(9, table().get("committedBytes").asLong());
    }

    @Test
    void periodicRefreshConfirmsProofAfterFirstObservationHasAlreadyMissedIt() throws Exception {
        ExecutorService worker = Executors.newSingleThreadExecutor();
        CountDownLatch firstRead = new CountDownLatch(1);
        AtomicInteger reads = new AtomicInteger();
        AtomicReference<Snapshot> delayedProof = new AtomicReference<>();
        TableMetrics isolated = new TableMetrics("sink", Collections.singletonList("db.delayed"));
        try (PaimonCommitMetrics observer =
                new PaimonCommitMetrics(
                        isolated,
                        "db.delayed",
                        "user",
                        () -> {
                            if (reads.incrementAndGet() == 1) {
                                firstRead.countDown();
                                return Optional.empty();
                            }
                            return Optional.ofNullable(delayedProof.get());
                        },
                        worker)) {
            isolated.record("db.delayed", 4);
            observer.prepared(1);
            assertTrue(firstRead.await(5, TimeUnit.SECONDS));
            delayedProof.set(snapshot("user", 1));
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(12);
            while (System.nanoTime() < deadline
                    && isolated.snapshot("db.delayed").getCommittedRows() == null) {
                Thread.sleep(20);
            }
            assertTrue(reads.get() >= 2);
            assertEquals(Long.valueOf(1), isolated.snapshot("db.delayed").getCommittedRows());
        } finally {
            worker.shutdownNow();
        }
    }

    @Test
    void closingQueuedObserverReleasesBoundedReaderCapacityForNextAttempt() throws Exception {
        ThreadPoolExecutor worker =
                new ThreadPoolExecutor(1, 1, 0, TimeUnit.SECONDS, new ArrayBlockingQueue<>(1));
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        worker.execute(
                () -> {
                    entered.countDown();
                    try {
                        release.await();
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                    }
                });
        TableMetrics oldMetrics = new TableMetrics("sink", Collections.singletonList("db.queued"));
        TableMetrics newMetrics = new TableMetrics("sink", Collections.singletonList("db.queued"));
        try (PaimonCommitMetrics oldObserver =
                        new PaimonCommitMetrics(
                                oldMetrics, "db.queued", "user", Optional::empty, worker);
                PaimonCommitMetrics newObserver =
                        new PaimonCommitMetrics(
                                newMetrics, "db.queued", "user", Optional::empty, worker)) {
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            oldMetrics.record("db.queued", 4);
            oldObserver.prepared(1);
            assertEquals(1, worker.getQueue().size());
            oldObserver.close();
            assertEquals(0, worker.getQueue().size());
            newMetrics.record("db.queued", 4);
            newObserver.prepared(1);
            assertEquals(1, worker.getQueue().size());
        } finally {
            release.countDown();
            worker.shutdownNow();
        }
    }

    @Test
    void saturationAndClosedObserverDoNotAffectProcessingOrLeakOldProof() throws Exception {
        when(executor.submit(any(Runnable.class))).thenThrow(new RejectedExecutionException());
        metrics.record("db.a", 7);
        tracker.prepared(1);
        assertUnavailable();
        tracker.close();
        proof.set(snapshot("user", 1));
        observe();
        assertUnavailable();
        assertEquals(1, table().get("rows").asLong());
    }

    @Test
    void blockedSnapshotIoNeverBlocksPrepareCounterOrGauge() throws Exception {
        ExecutorService worker = Executors.newSingleThreadExecutor();
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        TableMetrics isolated = new TableMetrics("sink", Collections.singletonList("db.blocked"));
        PaimonCommitMetrics blocked =
                new PaimonCommitMetrics(
                        isolated,
                        "db.blocked",
                        "user",
                        () -> {
                            entered.countDown();
                            release.await();
                            return Optional.empty();
                        },
                        worker);
        try {
            isolated.record("db.blocked", 1);
            assertTimeoutPreemptively(Duration.ofSeconds(1), () -> blocked.prepared(1));
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            assertTimeoutPreemptively(
                    Duration.ofSeconds(1),
                    () -> {
                        isolated.record("db.blocked", 2);
                        blocked.prepared(2);
                        assertEquals(2, json(isolated).get("rows").asLong());
                        assertTrue(json(isolated).get("committedRows").isNull());
                    });
        } finally {
            blocked.close();
            release.countDown();
            worker.shutdownNow();
        }
    }

    @Test
    void writerReplicaAggregationRequiresEveryCommitProofAndKeepsTablesSeparate() throws Exception {
        TableMetrics other = new TableMetrics("sink", Arrays.asList("db.a", "db.b"));
        other.enableCommitMetrics("db.a");
        other.enableCommitMetrics("db.b");
        metrics.record("db.a", 7);
        tracker.prepared(1);
        proof.set(snapshot("user", 1));
        observe();
        other.record("db.a", 9);
        other.record("db.b", 17);
        JsonNode aggregate =
                new ObjectMapper().readTree(TableMetrics.toJson(Arrays.asList(metrics, other)));
        assertTrue(aggregate.get("tables").get(0).get("committedRows").isNull());
        other.confirmCommit("db.a", 1, 9L, System.currentTimeMillis());
        other.confirmCommit("db.b", 1, 17L, System.currentTimeMillis());
        aggregate = new ObjectMapper().readTree(TableMetrics.toJson(Arrays.asList(metrics, other)));
        assertEquals(2, aggregate.get("tables").get(0).get("committedRows").asLong());
        assertEquals(16, aggregate.get("tables").get(0).get("committedBytes").asLong());
        assertEquals(1, aggregate.get("tables").get(1).get("committedRows").asLong());
        assertEquals(17, aggregate.get("tables").get(1).get("committedBytes").asLong());
    }

    private void observe() {
        tracker.observe(System.nanoTime());
    }

    private void assertUnavailable() throws Exception {
        assertTrue(table().get("committedRows").isNull());
        assertTrue(table().get("commitObservedAt").isNull());
        assertEquals("UNAVAILABLE", table().get("commitStatus").asText());
    }

    private JsonNode table() throws Exception {
        return json(metrics);
    }

    private static JsonNode json(TableMetrics metrics) throws Exception {
        return new ObjectMapper().readTree(metrics.toJson()).get("tables").get(0);
    }

    private static Snapshot snapshot(String user, long identifier) {
        Snapshot snapshot = mock(Snapshot.class);
        when(snapshot.commitUser()).thenReturn(user);
        when(snapshot.commitIdentifier()).thenReturn(identifier);
        return snapshot;
    }
}
