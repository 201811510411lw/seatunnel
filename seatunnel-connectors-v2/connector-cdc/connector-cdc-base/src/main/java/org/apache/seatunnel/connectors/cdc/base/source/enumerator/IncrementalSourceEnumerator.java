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

package org.apache.seatunnel.connectors.cdc.base.source.enumerator;

import org.apache.seatunnel.api.source.SourceEvent;
import org.apache.seatunnel.api.source.SourceSplitEnumerator;
import org.apache.seatunnel.connectors.cdc.base.source.enumerator.state.PendingSplitsState;
import org.apache.seatunnel.connectors.cdc.base.source.event.CdcProgressEvent;
import org.apache.seatunnel.connectors.cdc.base.source.event.CompletedSnapshotPhaseEvent;
import org.apache.seatunnel.connectors.cdc.base.source.event.CompletedSnapshotSplitsAckEvent;
import org.apache.seatunnel.connectors.cdc.base.source.event.CompletedSnapshotSplitsReportEvent;
import org.apache.seatunnel.connectors.cdc.base.source.event.IncrementalSplitReportEvent;
import org.apache.seatunnel.connectors.cdc.base.source.event.SnapshotSplitWatermark;
import org.apache.seatunnel.connectors.cdc.base.source.split.SourceSplitBase;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Iterator;
import java.util.List;
import java.util.Optional;
import java.util.TreeSet;
import java.util.stream.Collectors;

/**
 * Incremental source enumerator that enumerates receive the split request and assign the split to
 * source readers.
 */
public class IncrementalSourceEnumerator
        implements SourceSplitEnumerator<SourceSplitBase, PendingSplitsState> {
    private static final Logger LOG = LoggerFactory.getLogger(IncrementalSourceEnumerator.class);

    private final SourceSplitEnumerator.Context<SourceSplitBase> context;
    private final SplitAssigner splitAssigner;

    /** using TreeSet to prefer assigning incremental split to task-0 for easier debug */
    private final TreeSet<Integer> readersAwaitingSplit;

    private final TreeSet<Integer> readersWithSplitReport = new TreeSet<>();

    /** Attempt-local: Flink can retain registered readers after they have finished. */
    private final TreeSet<Integer> readersWithNoMoreSplits = new TreeSet<>();

    private volatile boolean running;

    public IncrementalSourceEnumerator(
            SourceSplitEnumerator.Context<SourceSplitBase> context, SplitAssigner splitAssigner) {
        this.context = context;
        this.splitAssigner = splitAssigner;
        this.readersAwaitingSplit = new TreeSet<>();
        this.running = false;
    }

    @Override
    public void open() {
        splitAssigner.open();
        publishCdcProgress();
    }

    @Override
    public synchronized void run() throws Exception {
        this.running = true;
        assignSplits();
    }

    @Override
    public synchronized void handleSplitRequest(int subtaskId) {
        if (!context.registeredReaders().contains(subtaskId)
                || readersWithNoMoreSplits.contains(subtaskId)) {
            // Ignore requests from a failed or already closed attempt.
            return;
        }

        readersAwaitingSplit.add(subtaskId);
        if (running) {
            assignSplits();
        }
    }

    @Override
    public void addSplitsBack(List<SourceSplitBase> splits, int subtaskId) {
        LOG.debug("Incremental Source Enumerator adds splits back: {}", splits);
        readersWithSplitReport.remove(subtaskId);
        splitAssigner.addSplits(splits);
        publishCdcProgress();
    }

    @Override
    public int currentUnassignedSplitSize() {
        return 0;
    }

    @Override
    public void registerReader(int subtaskId) {
        readersWithNoMoreSplits.remove(subtaskId);
        publishCdcProgress();
    }

    @Override
    public void handleSourceEvent(int subtaskId, SourceEvent sourceEvent) {
        if (sourceEvent instanceof IncrementalSplitReportEvent) {
            IncrementalSplitReportEvent report = (IncrementalSplitReportEvent) sourceEvent;
            if (splitAssigner instanceof HybridSplitAssigner) {
                ((HybridSplitAssigner) splitAssigner)
                        .getIncrementalSplitAssigner()
                        .registerAssignedSplits(report.getSplits());
            } else if (splitAssigner instanceof IncrementalSplitAssigner) {
                ((IncrementalSplitAssigner) splitAssigner)
                        .registerAssignedSplits(report.getSplits());
            }
            readersWithSplitReport.add(subtaskId);
            if (running) {
                assignSplits();
            }
        } else if (sourceEvent instanceof CompletedSnapshotSplitsReportEvent) {
            LOG.debug(
                    "The enumerator receives completed split watermarks(log offset) {} from subtask {}.",
                    sourceEvent,
                    subtaskId);
            CompletedSnapshotSplitsReportEvent reportEvent =
                    (CompletedSnapshotSplitsReportEvent) sourceEvent;
            List<SnapshotSplitWatermark> completedSplitWatermarks =
                    reportEvent.getCompletedSnapshotSplitWatermarks();
            synchronized (context) {
                splitAssigner.onCompletedSplits(completedSplitWatermarks);
            }

            // send acknowledge event
            CompletedSnapshotSplitsAckEvent ackEvent =
                    new CompletedSnapshotSplitsAckEvent(
                            completedSplitWatermarks.stream()
                                    .map(SnapshotSplitWatermark::getSplitId)
                                    .collect(Collectors.toList()));
            context.sendEventToSourceReader(subtaskId, ackEvent);
            publishCdcProgress();
        } else if (sourceEvent instanceof CompletedSnapshotPhaseEvent) {
            LOG.debug(
                    "The enumerator receives completed snapshot phase event {} from subtask {}.",
                    sourceEvent,
                    subtaskId);
            CompletedSnapshotPhaseEvent event = (CompletedSnapshotPhaseEvent) sourceEvent;
            if (splitAssigner instanceof HybridSplitAssigner) {
                ((HybridSplitAssigner) splitAssigner).completedSnapshotPhase(event.getTableIds());
                LOG.info(
                        "Clean the SnapshotSplitAssigner#assignedSplits/splitCompletedOffsets to empty.");
                publishCdcProgress();
            }
        }
    }

    @Override
    public PendingSplitsState snapshotState(long checkpointId) {
        PendingSplitsState state = splitAssigner.snapshotState(checkpointId);
        publishCdcProgress();
        return state;
    }

    @Override
    public synchronized void notifyCheckpointComplete(long checkpointId) {
        splitAssigner.notifyCheckpointComplete(checkpointId);
        publishCdcProgress();
        // incremental split may be available after checkpoint complete
        assignSplits();
    }

    @Override
    public void close() {
        LOG.info("Closing enumerator...");
        splitAssigner.close();
    }

    // ------------------------------------------------------------------------------------------

    private void assignSplits() {
        if (readersWithSplitReport.size() < context.currentParallelism()) {
            return;
        }
        final Iterator<Integer> awaitingReader = readersAwaitingSplit.iterator();

        while (awaitingReader.hasNext()) {
            int nextAwaiting = awaitingReader.next();
            // if the reader that requested another split has failed in the meantime, remove
            // it from the list of waiting readers
            if (!context.registeredReaders().contains(nextAwaiting)) {
                awaitingReader.remove();
                continue;
            }

            Optional<SourceSplitBase> split;
            synchronized (context) {
                split = splitAssigner.getNext();
            }
            if (split.isPresent()) {
                final SourceSplitBase sourceSplit = split.get();
                context.assignSplit(nextAwaiting, sourceSplit);
                publishCdcProgress();
                awaitingReader.remove();
                LOG.debug("Assign split {} to subtask {}", sourceSplit, nextAwaiting);
            } else {
                if (splitAssigner.waitingForCompletedSplits()) {
                    // there is no available splits by now, skip assigning
                    break;
                } else {
                    LOG.info(
                            "No more splits available, signal no more splits to subtask {}",
                            nextAwaiting);
                    // No further coordinator events may target this attempt: it can finish as
                    // soon as this signal is delivered and can no longer acknowledge them.
                    readersWithNoMoreSplits.add(nextAwaiting);
                    context.signalNoMoreSplits(nextAwaiting);
                    awaitingReader.remove();
                }
            }
        }
    }

    private void publishCdcProgress() {
        CdcProgressEvent progress = splitAssigner.getCdcProgress();
        for (Integer subtaskId : context.registeredReaders()) {
            if (readersWithNoMoreSplits.contains(subtaskId)) {
                continue;
            }
            // Every reader needs the phase, including readers without a snapshot or binlog split.
            // Preserve the full progress evidence on reader zero only.
            context.sendEventToSourceReader(
                    subtaskId,
                    subtaskId == 0 ? progress : new CdcProgressEvent(progress.getPhase()));
        }
    }
}
