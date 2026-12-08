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

import org.apache.seatunnel.api.common.metrics.TableMetrics;

import org.apache.paimon.Snapshot;

import java.util.Arrays;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

/**
 * Volatile attempt-local evidence only. No checkpoint, serializer or commit behavior is changed.
 * Register cumulative successful writes only AFTER prepareCommit succeeds. A snapshot for this
 * table/branch and commit user confirms the registered Paimon identifiers up to its high watermark,
 * using the same ordering invariant as the routed writer's existing recovery barrier. Old restored
 * committables are never registered here. Absolute cumulative counts make repeated proof
 * idempotent.
 */
final class PaimonCommitMetrics implements AutoCloseable {
    static final int MAX_BOUNDARIES = 1024;
    private static final long MAX_READ_MILLIS = 5000;
    private static final ScheduledThreadPoolExecutor REFRESHER =
            new ScheduledThreadPoolExecutor(
                    1,
                    runnable -> {
                        Thread thread = new Thread(runnable, "paimon-commit-metric-refresh");
                        thread.setDaemon(true);
                        return thread;
                    });

    static {
        REFRESHER.setRemoveOnCancelPolicy(true);
    }
    // A blocked object-store request can occupy at most two workers and 64 queued observations.
    // There is no storage IO, waiting, or executor work in a metric gauge or checkpoint thread.
    private static final ThreadPoolExecutor READERS =
            new ThreadPoolExecutor(
                    2,
                    2,
                    30,
                    TimeUnit.SECONDS,
                    new ArrayBlockingQueue<>(64),
                    runnable -> {
                        Thread thread = new Thread(runnable, "paimon-commit-metric-reader");
                        thread.setDaemon(true);
                        return thread;
                    },
                    new ThreadPoolExecutor.AbortPolicy());

    private final TableMetrics metrics;
    private final String table;
    private final String commitUser;
    private final Callable<Optional<Snapshot>> snapshotReader;
    private final ExecutorService readers;
    private final TreeMap<Long, long[]> boundaries = new TreeMap<>();
    private long lastPrepared = Long.MIN_VALUE;
    private long lowerBound = Long.MIN_VALUE;
    private long[] lastPreparedCounts;
    private long lastProof = Long.MIN_VALUE;
    private long[] confirmed;
    private boolean invalid;
    private boolean closed;
    private Future<?> inFlight;
    private ScheduledFuture<?> periodicRefresh;

    PaimonCommitMetrics(
            TableMetrics metrics,
            String table,
            String commitUser,
            Callable<Optional<Snapshot>> snapshotReader) {
        this(metrics, table, commitUser, snapshotReader, READERS);
    }

    PaimonCommitMetrics(
            TableMetrics metrics,
            String table,
            String commitUser,
            Callable<Optional<Snapshot>> snapshotReader,
            ExecutorService readers) {
        this.metrics = metrics;
        this.table = table;
        this.commitUser = commitUser;
        this.snapshotReader = snapshotReader;
        this.readers = readers;
        metrics.enableCommitMetrics(table);
    }

    synchronized void restoredBoundary(long identifier) {
        lowerBound = Math.max(lowerBound, identifier);
    }

    synchronized void prepared(long identifier) {
        if (closed || invalid) return;
        long[] counts = metrics.processingCount(table);
        if (counts == null
                || identifier <= lowerBound
                || identifier < lastPrepared
                || (identifier == lastPrepared && !Arrays.equals(counts, lastPreparedCounts))) {
            invalidate();
            return;
        }
        // An attempt that has never processed a row has exactly zero committed input events,
        // including while old-attempt pending files are being recovered. No storage read is needed.
        if (counts[0] == 0) {
            lastPrepared = identifier;
            lastPreparedCounts = counts;
            return;
        }
        if (identifier != lastPrepared) {
            // Empty checkpoints may not produce a Paimon snapshot. Retaining a boundary with
            // unchanged cumulative counts would eventually exhaust the backlog while idle.
            if (!Arrays.equals(counts, lastPreparedCounts)) {
                if (boundaries.size() >= MAX_BOUNDARIES) {
                    invalidate();
                    return;
                }
                boundaries.put(identifier, counts);
            }
            lastPrepared = identifier;
            lastPreparedCounts = counts;
        }
        refreshAsync();
        if (periodicRefresh == null) {
            periodicRefresh =
                    REFRESHER.scheduleWithFixedDelay(this::refreshSafely, 5, 5, TimeUnit.SECONDS);
        }
    }

    private synchronized void refreshSafely() {
        if (closed || invalid) return;
        try {
            // The timer only submits bounded work; snapshot I/O stays on the reader pool.
            refreshAsync();
        } catch (RuntimeException unavailable) {
            // A failing observation must not permanently cancel future timer executions.
            metrics.commitUnavailable(table);
        }
    }

    private void refreshAsync() {
        if (inFlight != null && !inFlight.isDone()) return;
        final long submitted = System.nanoTime();
        try {
            inFlight = readers.submit(() -> observe(submitted));
        } catch (RuntimeException saturated) {
            metrics.commitUnavailable(table);
        }
    }

    // Package-visible synchronous seam for deterministic tests; production calls only from READERS.
    void observe(long submittedNanos) {
        Optional<Snapshot> snapshot;
        try {
            if (TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - submittedNanos) > MAX_READ_MILLIS)
                throw new IllegalStateException("Commit proof queue timeout");
            snapshot = snapshotReader.call();
            if (TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - submittedNanos) > MAX_READ_MILLIS)
                throw new IllegalStateException("Commit proof read timeout");
        } catch (Exception unavailable) {
            synchronized (this) {
                if (!closed) metrics.commitUnavailable(table);
            }
            return;
        }
        synchronized (this) {
            if (closed || invalid) return;
            if (!snapshot.isPresent()
                    || !commitUser.equals(snapshot.get().commitUser())
                    || snapshot.get().commitIdentifier() < lastProof) {
                long[] counts = metrics.processingCount(table);
                if (counts == null || counts[0] != 0) metrics.commitUnavailable(table);
                return;
            }
            long identifier = snapshot.get().commitIdentifier();
            lastProof = identifier;
            Map.Entry<Long, long[]> covered = boundaries.floorEntry(identifier);
            if (covered != null) {
                confirmed = covered.getValue();
                boundaries.headMap(covered.getKey(), true).clear();
            }
            if (confirmed != null) {
                metrics.confirmCommit(
                        table,
                        confirmed[0],
                        confirmed[2] == 0 ? confirmed[1] : null,
                        System.currentTimeMillis());
            } else {
                long[] counts = metrics.processingCount(table);
                if (counts == null || counts[0] != 0) metrics.commitUnavailable(table);
            }
        }
    }

    private void invalidate() {
        invalid = true;
        boundaries.clear();
        cancelRefresh();
        cancelObservation();
        metrics.commitUnavailable(table);
    }

    private void cancelRefresh() {
        if (periodicRefresh != null) {
            periodicRefresh.cancel(false);
            periodicRefresh = null;
        }
    }

    private void cancelObservation() {
        if (inFlight != null) {
            inFlight.cancel(true);
            // FutureTask.cancel alone leaves queued tasks occupying the bounded reader queue.
            if (readers instanceof ThreadPoolExecutor && inFlight instanceof Runnable) {
                ((ThreadPoolExecutor) readers).remove((Runnable) inFlight);
            }
            inFlight = null;
        }
    }

    @Override
    public synchronized void close() {
        closed = true;
        boundaries.clear();
        cancelRefresh();
        cancelObservation();
        metrics.commitUnavailable(table);
    }
}
